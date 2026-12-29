//! Preview administrators, opaque tokens and signed media paths. Only the
//! shared store writes persistent state. Token secrets leave once, on creation.
use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier, password_hash::SaltString};
use ca_registry::{Owner, Registry};
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    net::IpAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tokio::sync::{Semaphore, watch};

use crate::{Code, Command, Login, Output, TokenInfo};

#[derive(Clone)]
pub(crate) struct Principal {
    pub actor: Owner,
    pub token: Option<String>,
}
impl Principal {
    pub fn local() -> Self {
        Self {
            actor: Owner::Local,
            token: None,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Token {
    info: TokenInfo,
    digest: [u8; 32],
}
type Tokens = BTreeMap<String, Token>;
type Result<T> = std::result::Result<T, Code>;

fn random<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes).map_err(|_| Code::InternalError)?;
    Ok(bytes)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn tokens(registry: &Registry) -> Result<Tokens> {
    registry
        .store()
        .and_then(|s| s.secrets().get("api_tokens"))
        .map(|value| serde_json::from_value(value.clone()).map_err(|_| Code::InternalError))
        .unwrap_or_else(|| Ok(Tokens::new()))
}

// Validate before creating a server ID or signing key. Only accept the
// Argon2id profile written by setup, including its bounded work factors.
pub fn accounts(users: Option<&serde_json::Value>) -> Result<bool> {
    let Some(value) = users.filter(|v| !v.is_null()) else {
        return Ok(false);
    };
    let users = value.as_object().ok_or(Code::InternalError)?;
    let profile = PasswordHash::new(DUMMY_HASH).map_err(|_| Code::InternalError)?;
    for (name, value) in users {
        let encoded = value.as_str().ok_or(Code::InternalError)?;
        let hash = PasswordHash::new(encoded).map_err(|_| Code::InternalError)?;
        let mut salt = [0; 16];
        if name.trim().is_empty()
            || name.len() > 128
            || hash.algorithm != profile.algorithm
            || hash.version != profile.version
            || hash.params != profile.params
            || !hash
                .salt
                .is_some_and(|s| s.decode_b64(&mut salt).is_ok_and(|b| b.len() == 16))
            || !hash.hash.is_some_and(|h| h.len() == 32)
        {
            return Err(Code::InternalError);
        }
    }
    Ok(!users.is_empty())
}

impl Auth {
    pub fn configured(&self) -> bool {
        self.configured.load(Ordering::Acquire)
    }

    pub fn setup(&self, registry: &mut Registry, username: &str, password: &str) -> Result<()> {
        if self.configured() {
            return Err(Code::Conflict);
        }
        let store = registry.writable_store().ok_or(Code::ReadOnly)?;
        if username.trim().is_empty()
            || username.len() > 128
            || !(12..=1024).contains(&password.len())
        {
            return Err(Code::InvalidRequest);
        }
        let salt = SaltString::encode_b64(&random::<16>()?).map_err(|_| Code::InternalError)?;
        let hash = Argon2::default()
            .hash_password(password.as_bytes(), &salt)
            .map_err(|_| Code::InternalError)?
            .to_string();
        let mut settings = store.config()["settings"]
            .as_object()
            .ok_or(Code::InternalError)?
            .clone();
        settings.insert("users".into(), serde_json::json!({(username):hash}));
        let saved = store.save_settings(settings);
        // A failed directory sync can still leave the new document installed.
        self.configured.store(
            accounts(store.config()["settings"].get("users"))?,
            Ordering::Release,
        );
        saved.map_err(|_| Code::InternalError)?;
        tracing::info!("first administrator created");
        Ok(())
    }
}

// Keep unknown-user checks on the same Argon2id path as wrong passwords.
// The test below pins this placeholder to the current setup parameters.
const DUMMY_HASH: &str = "$argon2id$v=19$m=19456,t=2,p=1$cGxhY2Vob2xkZXItc2FsdA$1GezT1Gdc/Ec9Qf1kkh53Jvl6erR9252L2KSyL2yMwU";

pub fn login(
    registry: std::sync::MutexGuard<'_, Registry>,
    login: Login,
    ingress: bool,
) -> Result<Principal> {
    match login {
        Login::Ingress {} if ingress => Ok(Principal::local()),
        Login::Ingress {} => Err(Code::Unauthorized),
        Login::Password { username, password } => {
            let stored = registry
                .store()
                .and_then(|s| s.config()["settings"].get("users"))
                .and_then(|users| users.get(&username))
                .and_then(|v| v.as_str())
                .map(str::to_owned);
            drop(registry);
            let hash = PasswordHash::new(stored.as_deref().unwrap_or(DUMMY_HASH))
                .map_err(|_| Code::Unauthorized)?;
            if password.len() > 1024 || hash.algorithm.as_str() != "argon2id" {
                return Err(Code::Unauthorized);
            }
            Argon2::default()
                .verify_password(password.as_bytes(), &hash)
                .map_err(|_| Code::Unauthorized)?;
            stored.map(|_| Principal::local()).ok_or(Code::Unauthorized)
        }
        Login::Token { token } => {
            let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
            for (id, entry) in tokens(&registry)? {
                if bool::from(entry.digest.ct_eq(&digest)) {
                    return Ok(Principal {
                        actor: if entry.info.home_assistant {
                            Owner::HomeAssistant
                        } else {
                            Owner::Local
                        },
                        token: Some(id),
                    });
                }
            }
            Err(Code::Unauthorized)
        }
    }
}

/// A rolling window shared across sockets. Only admitted attempts consume
/// space, so rotating source addresses cannot grow this beyond 30 entries.
#[derive(Default)]
struct Attempts(Vec<(Instant, IpAddr)>);

impl Attempts {
    fn admit(&mut self, now: Instant, peer: IpAddr, ingress: Option<IpAddr>) -> bool {
        let peer = peer.to_canonical();
        let limit = if ingress == Some(peer) { 15 } else { 5 };
        self.0
            .retain(|(at, _)| now.saturating_duration_since(*at) < Duration::from_secs(60));
        if self.0.len() >= 30 || self.0.iter().filter(|(_, ip)| *ip == peer).count() >= limit {
            return false;
        }
        self.0.push((now, peer));
        true
    }
}

pub struct Auth {
    configured: AtomicBool,
    attempts: Mutex<Attempts>,
    pub ingress: Option<std::net::IpAddr>,
    pub passwords: Arc<Semaphore>,
    pub active: watch::Sender<Vec<String>>,
    pub nonce: String,
    pub media: Option<MediaKey>,
}

impl Auth {
    pub fn admit_password(&self, peer: IpAddr) -> bool {
        use ca_core::clock::{Clock, SystemClock};
        self.attempts
            .lock()
            .is_ok_and(|mut attempts| attempts.admit(SystemClock.now(), peer, self.ingress))
    }

    pub fn load(registry: &mut Registry, ingress: Option<std::net::IpAddr>) -> Result<Self> {
        let configured = accounts(
            registry
                .store()
                .and_then(|s| s.config()["settings"].get("users")),
        )?;
        let key = match registry.store().and_then(|s| s.secrets().get("media_key")) {
            Some(key) => {
                Some(serde_json::from_value(key.clone()).map_err(|_| Code::InternalError)?)
            }
            None => {
                if let Some(store) = registry.writable_store() {
                    let key = random::<32>()?;
                    let mut secrets = store.secrets().clone();
                    secrets.insert("media_key".into(), serde_json::json!(key));
                    store
                        .save_secrets(secrets)
                        .map_err(|_| Code::InternalError)?;
                    Some(key)
                } else {
                    None
                }
            }
        };
        Ok(Self {
            ingress: ingress.map(|ip| ip.to_canonical()),
            configured: AtomicBool::new(configured),
            attempts: Mutex::default(),
            passwords: Arc::new(Semaphore::new(1)),
            active: watch::channel(tokens(registry)?.into_keys().collect()).0,
            nonce: hex(&random::<32>()?),
            media: key.map(MediaKey),
        })
    }

    pub fn manage(&self, registry: &mut Registry, command: Command) -> Result<Output> {
        let mut entries = tokens(registry)?;
        let result = match command {
            Command::ListTokens {} => {
                return Ok(Output::Tokens(
                    entries.into_values().map(|t| t.info).collect(),
                ));
            }
            Command::CreateToken {
                name,
                home_assistant,
            } => {
                if name.trim().is_empty() || name.len() > 128 || entries.len() >= 128 {
                    return Err(Code::InvalidRequest);
                }
                let id = hex(&random::<16>()?);
                let token = hex(&random::<32>()?);
                let digest = Sha256::digest(token.as_bytes()).into();
                entries.insert(
                    id.clone(),
                    Token {
                        info: TokenInfo {
                            id: id.clone(),
                            name,
                            home_assistant,
                        },
                        digest,
                    },
                );
                Output::Token { id, token }
            }
            Command::RevokeToken { id } => {
                entries.remove(&id).ok_or(Code::NotFound)?;
                Output::Done {}
            }
            _ => return Err(Code::InvalidRequest),
        };
        let store = registry.writable_store().ok_or(Code::ReadOnly)?;
        let mut secrets = store.secrets().clone();
        secrets.insert(
            "api_tokens".into(),
            serde_json::to_value(entries).map_err(|_| Code::InternalError)?,
        );
        let saved = store.save_secrets(secrets);
        // A directory sync error may follow a successful rename.
        self.active
            .send_replace(tokens(registry)?.into_keys().collect());
        saved.map_err(|_| Code::InternalError)?;
        tracing::info!("API token set changed");
        Ok(result)
    }
}

/// RFC 2104 HMAC-SHA256 over the exact encoded media path and Unix expiry.
pub struct MediaKey([u8; 32]);
impl MediaKey {
    fn signature(&self, path: &str, expires: u64) -> Option<String> {
        if !path.starts_with("/media/") || path.contains(['?', '#', '\n', '\r']) {
            return None;
        }
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.0).ok()?;
        mac.update(path.as_bytes());
        mac.update(&expires.to_be_bytes());
        Some(hex(&mac.finalize().into_bytes()))
    }

    /// Issue a playback URL valid for one minute.
    pub fn link(&self, path: &str, now: u64) -> Option<String> {
        let expires = now.checked_add(60)?;
        let signature = self.signature(path, expires)?;
        Some(format!("{path}?expires={expires}&signature={signature}"))
    }

    pub fn verify(&self, path: &str, query: &str, now: u64) -> bool {
        let Some((expiry, sig)) = query
            .strip_prefix("expires=")
            .and_then(|q| q.split_once("&signature="))
        else {
            return false;
        };
        let Ok(expires) = expiry.parse::<u64>() else {
            return false;
        };
        expires > now
            && expires <= now.saturating_add(60)
            && expires.to_string() == expiry
            && self
                .signature(path, expires)
                .is_some_and(|expected| bool::from(expected.as_bytes().ct_eq(sig.as_bytes())))
    }
}

#[test]
fn dummy_password_uses_the_same_parameters_as_setup() {
    let salt = SaltString::encode_b64(b"placeholder-salt").unwrap();
    let expected = Argon2::default()
        .hash_password(b"not-an-account", &salt)
        .unwrap();
    assert_eq!(expected.to_string(), DUMMY_HASH);
}

#[test]
fn rolling_limits_count_only_admitted_attempts_and_expire_individually() {
    use ca_core::clock::{Clock, SystemClock};
    let start = SystemClock.now();
    let later = start + Duration::from_secs(10);
    let shared = IpAddr::from([192, 0, 2, 1]);
    let ingress = Some(shared);
    let peer = IpAddr::from([192, 0, 2, 2]);
    let mut attempts = Attempts::default();
    assert!(attempts.admit(start, peer, ingress));
    for _ in 1..5 {
        assert!(attempts.admit(later, peer, ingress));
    }
    assert!(!attempts.admit(later, "::ffff:192.0.2.2".parse().unwrap(), ingress));
    for _ in 0..15 {
        assert!(attempts.admit(later, shared, ingress));
    }
    assert!(!attempts.admit(later, shared, ingress));
    for n in 3..13 {
        assert!(attempts.admit(later, IpAddr::from([192, 0, 2, n]), ingress));
    }
    let other = IpAddr::from([192, 0, 2, 13]);
    assert!(!attempts.admit(start + Duration::from_millis(59999), other, ingress));
    let minute = start + Duration::from_secs(60);
    assert!(attempts.admit(minute, peer, ingress));
    assert!(!attempts.admit(minute, other, ingress));
    assert!(attempts.admit(later + Duration::from_secs(60), other, ingress));
}

#[test]
fn account_validation_requires_the_setup_profile_and_complete_hashes() {
    use serde_json::json;
    assert!(matches!(
        accounts(Some(&json!({"admin": DUMMY_HASH}))),
        Ok(true)
    ));
    for bad in [
        DUMMY_HASH.replace("argon2id", "argon2i"),
        DUMMY_HASH.replace("v=19", "v=16"),
        DUMMY_HASH.replace("m=19456", "m=65536"),
        DUMMY_HASH.replace("cGxhY2Vob2xkZXItc2FsdA", "c2FsdA"),
        DUMMY_HASH.rsplit_once('$').unwrap().0.to_owned(),
    ] {
        assert!(accounts(Some(&json!({"admin":DUMMY_HASH, "other":bad}))).is_err());
    }
    assert!(accounts(Some(&json!({" ":DUMMY_HASH}))).is_err());
}
