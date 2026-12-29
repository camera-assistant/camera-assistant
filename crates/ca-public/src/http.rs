//! HTTP access checks use the transport peer. Only Supervisor may assert
//! X-Remote-User-Id (home-assistant/supervisor, supervisor/api/ingress.py).
use super::*;
use axum::{
    Extension,
    body::Bytes,
    http::{HeaderMap, Uri, header},
    response::{Html, IntoResponse, Response},
};
use ca_core::clock::{Clock, SystemClock};
use std::net::IpAddr;

/// Exact serialized HTTP(S) origin sent by the Home Assistant browser.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
#[serde(try_from = "String")]
pub struct IngressOrigin(String);

impl TryFrom<String> for IngressOrigin {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if let Ok(url) = url::Url::parse(&value)
            && matches!(url.scheme(), "http" | "https")
            && url.origin().ascii_serialization() == value
        {
            return Ok(Self(value));
        }
        Err("expected an exact HTTP or HTTPS origin without a path")
    }
}

impl std::str::FromStr for IngressOrigin {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::try_from(value.to_owned())
    }
}

impl std::fmt::Display for IngressOrigin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

// RFC 6455 §10.2. Only an exact, single Origin enables cookie-backed
// ingress login. Explicit credentials remain usable on the same socket.
pub fn websocket_ingress(s: &Services, peer: IpAddr, headers: &HeaderMap) -> bool {
    let Some(expected) = &s.ingress_origin else {
        return false;
    };
    let mut origins = headers.get_all(header::ORIGIN).iter();
    ingress(s, peer, headers)
        && origins
            .next()
            .is_some_and(|origin| origin.as_bytes() == expected.0.as_bytes())
        && origins.next().is_none()
}

pub fn ingress(s: &Services, peer: IpAddr, headers: &HeaderMap) -> bool {
    let mut ids = headers.get_all("x-remote-user-id").iter();
    s.auth.ingress == Some(peer.to_canonical())
        && ids
            .next()
            .and_then(|id| id.to_str().ok())
            .is_some_and(|id| !id.trim().is_empty())
        && ids.next().is_none()
}

fn setup_peer(s: &Services, peer: IpAddr, headers: &HeaderMap) -> bool {
    if ingress(s, peer, headers) {
        return true;
    }
    peer.to_canonical().is_loopback()
        && s.auth.ingress != Some(peer.to_canonical())
        && ![
            "forwarded",
            "x-forwarded-for",
            "x-remote-user-id",
            "x-real-ip",
            "x-forwarded-host",
        ]
        .iter()
        .any(|h| headers.contains_key(*h))
        && headers
            .get(header::HOST)
            .and_then(|h| h.to_str().ok())
            .and_then(|h| h.parse::<axum::http::uri::Authority>().ok())
            .is_some_and(|h| {
                let host = h.host();
                host == "localhost"
                    || host
                        .trim_matches(['[', ']'])
                        .parse::<IpAddr>()
                        .is_ok_and(|ip| ip.is_loopback())
            })
}

fn error(code: Code) -> Response {
    match code {
        Code::ReadOnly => (
            StatusCode::FORBIDDEN,
            "Setup requires a service-owned data directory and files.",
        )
            .into_response(),
        Code::Conflict => StatusCode::NOT_FOUND.into_response(),
        Code::InvalidRequest => (
            StatusCode::BAD_REQUEST,
            "Provide a username and a password of 12 to 1024 bytes.",
        )
            .into_response(),
        _ => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

pub async fn page(
    State(s): State<Services>,
    Extension(peer): Extension<IpAddr>,
    headers: HeaderMap,
) -> Response {
    if !setup_peer(&s, peer, &headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let auth = s.auth.clone();
    let available = spawn_blocking_named("auth.setup_check", move || {
        let mut registry = s.registry.lock().map_err(|_| Code::InternalError)?;
        if auth.configured() {
            return Err(Code::Conflict);
        }
        registry.writable_store().ok_or(Code::ReadOnly)?;
        Ok(())
    })
    .await
    .unwrap_or(Err(Code::InternalError));
    if let Err(code) = available {
        return error(code);
    }
    (
        [
            (header::CACHE_CONTROL, "no-store"),
            (
                header::CONTENT_SECURITY_POLICY,
                "default-src 'none'; form-action 'self'; base-uri 'none'; frame-ancestors 'self'",
            ),
        ],
        Html(include_str!("setup.html").replace("{{nonce}}", &s.auth.nonce)),
    )
        .into_response()
}

pub async fn create(
    State(s): State<Services>,
    Extension(peer): Extension<IpAddr>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !setup_peer(&s, peer, &headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let fields = url::form_urlencoded::parse(&body).collect::<std::collections::HashMap<_, _>>();
    if fields.get("nonce").map(|v| v.as_ref()) != Some(&s.auth.nonce) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let (Some(name), Some(password)) = (fields.get("username"), fields.get("password")) else {
        return error(Code::InvalidRequest);
    };
    let (name, password) = (name.to_string(), password.to_string());
    let Ok(permit) = s.auth.passwords.clone().try_acquire_owned() else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    let auth = s.auth.clone();
    let result = spawn_blocking_named("auth.setup", move || {
        let _permit = permit;
        let mut registry = s.registry.lock().map_err(|_| Code::InternalError)?;
        auth.setup(&mut registry, &name, &password)
    })
    .await
    .unwrap_or(Err(Code::InternalError));
    match result {
        Ok(()) => (
            StatusCode::CREATED,
            "Administrator created. Sign in to continue.",
        )
            .into_response(),
        Err(Code::InternalError) if s.auth.configured() => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Administrator active, but storage is unconfirmed. Check sign-in again after restart.",
        )
            .into_response(),
        Err(code) => error(code),
    }
}

pub async fn protected(
    State(s): State<Services>,
    Extension(peer): Extension<IpAddr>,
    headers: HeaderMap,
    uri: Uri,
    method: axum::http::Method,
) -> Response {
    // Content handlers land with playback and the web interface.
    if ingress(&s, peer, &headers) {
        return StatusCode::NOT_FOUND.into_response();
    }
    if method == axum::http::Method::GET
        && let Some(key) = &s.auth.media
        && let Some(query) = uri.query()
        && let Ok(now) = SystemClock.wall_now().duration_since(std::time::UNIX_EPOCH)
        && key.verify(uri.path(), query, now.as_secs())
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    if bearer(s, &headers).await {
        return StatusCode::NOT_FOUND.into_response();
    }
    challenge()
}

// The scrape endpoint never trusts browser ingress or a signed media URL.
pub async fn metrics(State(s): State<Services>, headers: HeaderMap) -> Response {
    if !bearer(s.clone(), &headers).await {
        return challenge();
    }
    let Some(body) = s.health.0.borrow().metrics.clone() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    (
        [
            (
                header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            ),
            (header::CACHE_CONTROL, "no-store"),
        ],
        body,
    )
        .into_response()
}

async fn bearer(s: Services, headers: &HeaderMap) -> bool {
    let mut credentials = headers.get_all(header::AUTHORIZATION).iter();
    if let Some(token) = credentials
        .next()
        .filter(|_| credentials.next().is_none())
        .and_then(|v| v.to_str().ok())
        // RFC 9110 §11.1 and RFC 6750 §2.1. Only the scheme folds case.
        .and_then(|v| v.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("Bearer"))
        .map(|(_, token)| token.trim_start_matches(' '))
        .filter(|token| !token.is_empty())
    {
        let token = token.to_owned();
        if spawn_blocking_named("auth.bearer", move || {
            s.registry
                .lock()
                .is_ok_and(|r| auth::login(r, Login::Token { token }, false).is_ok())
        })
        .await
        .unwrap_or(false)
        {
            return true;
        }
    }
    false
}

fn challenge() -> Response {
    // RFC 9110 §15.5.2
    (
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, "Bearer")],
    )
        .into_response()
}
