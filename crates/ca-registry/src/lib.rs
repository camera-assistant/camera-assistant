//! Camera records, ownership and recording demand for core services. No
//! dependency on the control API, worker processes or detection modules.
//! RTSP userinfo follows RFC 3986 §3.2.1. Only sanitized records leave the
//! registry except through the private supervisor demand callback.

use std::collections::{BTreeMap, BTreeSet};

use ca_core::SourceUrl;
use ca_store::{Store, Writer};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::broadcast;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid camera configuration")]
    Invalid,
    #[error("conflicting camera credentials")]
    Conflict,
    #[error("supply credentials explicitly for a new camera endpoint")]
    NewEndpoint,
    #[error("camera belongs to another client")]
    Owner,
    #[error("camera not found")]
    Missing,
    #[error(
        "camera registry is read-only until the service account owns the data directory and its files"
    )]
    ReadOnly,
    #[error("camera identifier generation failed")]
    Entropy,
    #[error(transparent)]
    Store(#[from] ca_store::Error),
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Owner {
    Local,
    HomeAssistant,
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Off,
    Events,
    Continuous,
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stream {
    Main,
    Sub,
}

#[derive(schemars::JsonSchema, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Recording {
    pub mode: Mode,
    pub streams: Vec<Stream>,
    #[schemars(range(max = u32::MAX / 1000))]
    pub pre_roll: u32,
}

#[derive(schemars::JsonSchema, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "source",
    content = "streams",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Source<Id = u64> {
    Rtsp {
        main: String,
        sub: Option<String>,
    },
    Matter {
        /// Nonzero unsigned 64-bit identifier, at most 18446744073709551615.
        // Some validators match '$' before a final newline. Reject any
        // non-digit separately without requiring regex lookaround support.
        #[schemars(regex(pattern = node_id_pattern()))]
        #[schemars(extend("not" = {"type": "string", "pattern": "[^0-9]"}))]
        node_id: Id,
    },
}

/// Decimal IDs shorter than u64::MAX always fit. At full width, match
/// the maximum itself or a first smaller digit after an equal prefix.
fn node_id_pattern() -> String {
    let max = u64::MAX.to_string();
    let mut choices = vec![format!("[1-9][0-9]{{0,{}}}", max.len() - 2), max.clone()];
    for (i, byte) in max.bytes().enumerate().skip(1) {
        if byte != b'0' {
            let last = char::from(byte - 1);
            let prefix = &max[..i];
            let remaining = max.len() - i - 1;
            choices.push(format!("{prefix}[0-{last}][0-9]{{{remaining}}}"));
        }
    }
    format!("^({})$", choices.join("|"))
}

/// Only public frames encode Matter IDs as decimal text. Stored records
/// continue to use the default numeric source representation.
fn public_source<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Source, D::Error> {
    match Source::<String>::deserialize(deserializer)? {
        Source::Rtsp { main, sub } => Ok(Source::Rtsp { main, sub }),
        Source::Matter { node_id } => {
            let id = node_id
                .parse::<u64>()
                .ok()
                .filter(|id| *id != 0 && id.to_string() == node_id)
                .ok_or_else(|| serde::de::Error::custom("invalid Matter node ID"))?;
            Ok(Source::Matter { node_id: id })
        }
    }
}

/// Input is deliberately neither printable nor serializable.
#[derive(Deserialize, schemars::JsonSchema)]
pub struct Input {
    pub name: String,
    #[serde(flatten, deserialize_with = "public_source")]
    #[schemars(with = "Source<String>")]
    pub source: Source,
    pub recording: Recording,
    pub enabled: bool,
    pub external_ids: BTreeMap<String, String>,
}

/// A validated public record. Only the registry constructs one.
#[derive(schemars::JsonSchema, Clone, Serialize)]
pub struct Camera {
    id: String,
    owner: Owner,
    name: String,
    #[serde(flatten)]
    source: Source<String>,
    recording: Recording,
    enabled: bool,
    external_ids: BTreeMap<String, String>,
}

impl Camera {
    pub fn id(&self) -> &str {
        &self.id
    }
}

#[derive(schemars::JsonSchema, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Credentials {
    username: String,
    password: String,
}

impl Credentials {
    pub fn new(username: String, password: String) -> Self {
        Self { username, password }
    }
}

/// Generation also names the secret. Never overwrite an old generation
/// before the new configuration is committed.
#[derive(Clone, Serialize, Deserialize)]
struct Record {
    revision: String,
    authenticated: bool,
    name: String,
    owner: Owner,
    #[serde(flatten)]
    source: Source,
    recording: Recording,
    enabled: bool,
    external_ids: BTreeMap<String, String>,
}

impl Record {
    fn public(&self, id: &str) -> Camera {
        Camera {
            id: id.into(),
            name: self.name.clone(),
            owner: self.owner,
            source: match &self.source {
                Source::Rtsp { main, sub } => {
                    let redact =
                        |raw: &String| parse(raw).map(|url| url.to_string()).unwrap_or_default();
                    Source::Rtsp {
                        main: redact(main),
                        sub: sub.as_ref().map(redact),
                    }
                }
                Source::Matter { node_id } => Source::Matter {
                    node_id: node_id.to_string(),
                },
            },
            recording: self.recording.clone(),
            enabled: self.enabled,
            external_ids: self.external_ids.clone(),
        }
    }
}

#[derive(Clone, Serialize)]
#[serde(tag = "type", content = "id", rename_all = "snake_case")]
pub enum Event {
    CameraAdded(String),
    CameraUpdated(String),
    CameraRemoved(String),
}

/// Private handoff to the supervisor. Never serialize or log this as an answer.
pub struct Demand {
    pub stream_id: String,
    pub worker_group: String,
    pub address: String,
    pub recording: bool,
    pub prerecord_ms: u32,
}

#[derive(Clone, Copy)]
pub struct Limits {
    pub streams: u32,
    pub prerecord_ms: u32,
    pub url_chars: usize,
}

fn identifier() -> Result<String, Error> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(|_| Error::Entropy)?;
    let random = u128::from_be_bytes(bytes);
    Ok(format!("{random:032x}"))
}

fn valid_id(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|c| c.is_ascii_hexdigit())
}

fn parse(address: &str) -> Result<SourceUrl, Error> {
    let url = SourceUrl::parse(address).map_err(|_| Error::Invalid)?;
    if !matches!(url.scheme(), "rtsp" | "rtsps")
        || url.port() == Some(0)
        || address.chars().any(char::is_control)
    {
        return Err(Error::Invalid);
    }
    if url.scheme() == "rtsps" {
        ca_tls::TlsTarget::new(url.host(), ca_tls::Trust::Roots).map_err(|_| Error::Invalid)?;
    }
    Ok(url)
}

fn strip(address: &mut String, credentials: &mut Option<Credentials>) -> Result<(), Error> {
    let url = parse(address)?;
    if let Some(pair) = url.credentials() {
        let found = Credentials::new(
            pair.username().into(),
            pair.password()
                .map(|p| p.expose_secret().clone())
                .unwrap_or_default(),
        );
        if credentials.as_ref().is_some_and(|old| old != &found) {
            return Err(Error::Conflict);
        }
        *credentials = Some(found);
    }
    *address = url.expose_url().to_string();
    Ok(())
}

/// A retained password may only be sent to an endpoint already trusted
/// with it. In particular, changing RTSPS to RTSP requires an explicit pair.
fn endpoint(address: &str) -> Result<(String, String, Option<u16>), Error> {
    let url = parse(address)?;
    Ok((url.scheme().into(), url.host().into(), url.port()))
}

fn authenticated(address: &str, secret: Option<&Credentials>) -> Result<String, Error> {
    let source = parse(address)?;
    if source.credentials().is_some() {
        return Err(Error::Invalid);
    }
    let mut url = source.expose_url().clone();
    if let Some(pair) = secret {
        if pair.username.is_empty() {
            return Err(Error::Invalid);
        }
        let encode = |s: &str| utf8_percent_encode(s, NON_ALPHANUMERIC).to_string();
        url.set_username(&encode(&pair.username))
            .map_err(|_| Error::Invalid)?;
        url.set_password(Some(&encode(&pair.password)))
            .map_err(|_| Error::Invalid)?;
    }
    Ok(url.into())
}

/// Names a camera's stream towards the supervisor.
fn stream_id(camera_id: &str, label: &str) -> String {
    format!("{camera_id}.{label}")
}

type Records = BTreeMap<String, Record>;
type Secrets = BTreeMap<String, Credentials>;

fn snapshot(records: &Records, secrets: &Secrets, limits: Limits) -> Result<Vec<Demand>, Error> {
    let mut result = Vec::new();
    let mut addresses = BTreeSet::new();
    let mut revisions = BTreeSet::new();
    for (id, record) in records {
        let recording = &record.recording;
        let ms = recording.pre_roll.checked_mul(1000).ok_or(Error::Invalid)?;
        if !valid_id(id)
            || !valid_id(&record.revision)
            || !revisions.insert(&record.revision)
            || record.name.trim().is_empty()
            || ms > limits.prerecord_ms
            || !matches!(
                recording.streams.as_slice(),
                [Stream::Main] | [Stream::Main, Stream::Sub]
            )
        {
            return Err(Error::Invalid);
        }
        let secret = secrets.get(&record.revision);
        if record.authenticated != secret.is_some() {
            return Err(Error::Invalid);
        }
        let Source::Rtsp { main, sub } = &record.source else {
            if matches!(record.source, Source::Matter { node_id: 0 })
                || secret.is_some()
                || recording.streams.len() != 1
            {
                return Err(Error::Invalid);
            }
            continue;
        };
        if sub.is_none() && recording.streams.contains(&Stream::Sub) {
            return Err(Error::Invalid);
        }
        for (kind, label, raw) in [
            (Stream::Main, "main", Some(main)),
            (Stream::Sub, "sub", sub.as_ref()),
        ] {
            let Some(raw) = raw else { continue };
            let address = authenticated(raw, secret)?;
            if address.chars().count() > limits.url_chars
                || !addresses.insert(parse(raw)?.expose_url().to_string())
            {
                return Err(Error::Invalid);
            }
            if record.enabled {
                let claimed = recording.mode != Mode::Off && recording.streams.contains(&kind);
                result.push(Demand {
                    stream_id: stream_id(id, label),
                    worker_group: format!("{id}.{}", record.revision),
                    address,
                    recording: claimed,
                    prerecord_ms: if claimed { ms } else { 0 },
                });
            }
        }
    }
    if result.len() > limits.streams as usize {
        return Err(Error::Invalid);
    }
    Ok(result)
}

pub struct Registry {
    store: Option<Store>,
    read_only: bool,
    limits: Limits,
    records: Records,
    secrets: Secrets,
    events: broadcast::Sender<Event>,
    publish: Box<dyn Fn(Vec<Demand>) + Send + Sync>,
}

fn load<T: serde::de::DeserializeOwned + Default>(value: Option<&Value>) -> Result<T, Error> {
    match value {
        Some(v) => serde_json::from_value(v.clone()).map_err(|_| Error::Invalid),
        None => Ok(T::default()),
    }
}

impl Registry {
    /// No store means an ephemeral registry. Publish only after full validation.
    pub fn open(
        mut store: Option<Store>,
        read_only: bool,
        limits: Limits,
        publish: impl Fn(Vec<Demand>) + Send + Sync + 'static,
    ) -> Result<Self, Error> {
        let view = store.as_ref();
        let records: Records = load(view.and_then(|s| s.config()["settings"].get("cameras")))?;
        let mut secrets: Secrets = load(view.and_then(|s| s.secrets().get("cameras")))?;
        let demand = snapshot(&records, &secrets, limits)?;
        if !read_only {
            let mut writer = store.as_mut().map(Store::writer).transpose()?;
            cleanup(&records, &mut secrets, writer.as_mut(), true);
        }
        if read_only {
            tracing::warn!("camera registry is read-only because the data directory is root-owned");
        }
        if store.is_some() {
            publish(demand);
        }
        Ok(Self {
            store,
            read_only,
            limits,
            records,
            secrets,
            events: broadcast::channel(64).0,
            publish: Box::new(publish),
        })
    }

    /// Core services share a single pair of snapshots so an auth edit
    /// cannot overwrite a newer camera record or credential generation.
    pub fn store(&self) -> Option<&Store> {
        self.store.as_ref()
    }

    pub fn writable_store(&mut self) -> Option<&mut Store> {
        if self.read_only {
            None
        } else {
            self.store.as_mut()
        }
    }

    pub fn cameras(&self) -> impl Iterator<Item = Camera> + '_ {
        self.records.iter().map(|(id, r)| r.public(id))
    }

    /// The `stream_id` of the [`Demand`] that live view plays for a camera.
    /// `None` when the camera is disabled or is not an RTSP camera.
    pub fn live_stream(&self, id: &str) -> Result<Option<String>, Error> {
        let record = self.records.get(id).ok_or(Error::Missing)?;
        let playable = record.enabled && matches!(record.source, Source::Rtsp { .. });
        Ok(playable.then(|| stream_id(id, "main")))
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.events.subscribe()
    }

    pub fn add(
        &mut self,
        actor: Owner,
        input: Input,
        credentials: Option<Credentials>,
    ) -> Result<Camera, Error> {
        let id = identifier()?;
        self.put(actor, &id, input, credentials, true)
    }

    /// Replace a camera. Existing credentials carry over on unchanged endpoints.
    pub fn update(
        &mut self,
        actor: Owner,
        id: &str,
        input: Input,
        credentials: Option<Credentials>,
    ) -> Result<Camera, Error> {
        let current = self.records.get(id).ok_or(Error::Missing)?;
        if current.owner != actor {
            return Err(Error::Owner);
        }
        self.put(actor, id, input, credentials, false)
    }

    fn put(
        &mut self,
        actor: Owner,
        id: &str,
        mut input: Input,
        mut credentials: Option<Credentials>,
        new: bool,
    ) -> Result<Camera, Error> {
        if let Source::Rtsp { main, sub } = &mut input.source {
            strip(main, &mut credentials)?;
            if let Some(sub) = sub {
                strip(sub, &mut credentials)?;
            }
            if !new && credentials.is_none() {
                let previous = &self.records[id];
                credentials = self.secrets.get(&previous.revision).cloned();
                if credentials.is_some()
                    && let Source::Rtsp {
                        main: old,
                        sub: other,
                    } = &previous.source
                {
                    let trusted = [
                        Some(endpoint(old)?),
                        other.as_deref().map(endpoint).transpose()?,
                    ];
                    for url in [Some(&*main), sub.as_ref()].into_iter().flatten() {
                        if !trusted.contains(&Some(endpoint(url)?)) {
                            return Err(Error::NewEndpoint);
                        }
                    }
                }
            }
        }
        let revision = match self.records.get(id) {
            Some(old)
                if old.source == input.source
                    && old.enabled == input.enabled
                    && old.name == input.name
                    && old.external_ids == input.external_ids
                    && self.secrets.get(&old.revision) == credentials.as_ref() =>
            {
                old.revision.clone()
            }
            _ => identifier()?,
        };
        let record = Record {
            revision,
            authenticated: credentials.is_some(),
            name: input.name,
            owner: actor,
            source: input.source,
            recording: input.recording,
            enabled: input.enabled,
            external_ids: input.external_ids,
        };
        let camera = record.public(id);
        let event = if new {
            Event::CameraAdded(id.into())
        } else {
            Event::CameraUpdated(id.into())
        };
        self.commit(id, Some(record), credentials, event)?;
        Ok(camera)
    }

    /// Both clients may change Home Assistant recording preferences.
    pub fn set_recording(
        &mut self,
        actor: Owner,
        id: &str,
        recording: Recording,
    ) -> Result<(), Error> {
        let mut record = self.records.get(id).ok_or(Error::Missing)?.clone();
        if actor != record.owner && record.owner != Owner::HomeAssistant {
            return Err(Error::Owner);
        }
        let credentials = self.secrets.get(&record.revision).cloned();
        // Recording demand and pre-roll change in place. Rotating the worker
        // group here would also disconnect independent viewers.
        record.recording = recording;
        self.commit(
            id,
            Some(record),
            credentials,
            Event::CameraUpdated(id.into()),
        )
    }

    pub fn clear_credentials(&mut self, actor: Owner, id: &str) -> Result<(), Error> {
        let mut record = self.records.get(id).ok_or(Error::Missing)?.clone();
        if record.owner != actor {
            return Err(Error::Owner);
        }
        record.authenticated = false;
        record.revision = identifier()?;
        self.commit(id, Some(record), None, Event::CameraUpdated(id.into()))
    }

    pub fn remove(&mut self, actor: Owner, id: &str) -> Result<(), Error> {
        if self.records.get(id).ok_or(Error::Missing)?.owner != actor {
            return Err(Error::Owner);
        }
        self.commit(id, None, None, Event::CameraRemoved(id.into()))
    }

    fn commit(
        &mut self,
        id: &str,
        record: Option<Record>,
        credentials: Option<Credentials>,
        event: Event,
    ) -> Result<(), Error> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        let mut records = self.records.clone();
        records.remove(id);
        let mut secrets = self.secrets.clone();
        if let Some(record) = record {
            if let Some(pair) = credentials {
                secrets.insert(record.revision.clone(), pair);
            }
            records.insert(id.into(), record);
        }
        let demand = snapshot(&records, &secrets, self.limits)?;
        // Keep both generations until the configuration rename is durable.
        let mut durability = None;
        let mut writer = self.store.as_mut().map(Store::writer).transpose()?;
        if let Some(store) = writer.as_mut() {
            if secrets != self.secrets {
                write_secrets(store, &secrets)?;
            }
            let mut settings = store.config()["settings"]
                .as_object()
                .ok_or(Error::Invalid)?
                .clone();
            settings.insert(
                "cameras".into(),
                serde_json::to_value(&records).map_err(|_| Error::Invalid)?,
            );
            if let Err(err) = store.save_settings(settings.clone()) {
                if store.config()["settings"].as_object() != Some(&settings) {
                    return Err(err.into());
                }
                durability = Some(err);
            }
        }
        cleanup(
            &records,
            &mut secrets,
            writer.as_mut(),
            durability.is_none(),
        );
        drop(writer);
        self.records = records;
        self.secrets = secrets;
        (self.publish)(demand);
        let _ = self.events.send(event);
        tracing::info!(camera_id = id, "camera registry changed");
        durability.map_or(Ok(()), |err| Err(err.into()))
    }
}

/// Only a durable configuration authorizes retiring older generations.
/// Keep them in memory on failure so a later credential edit stages them too.
fn cleanup(
    records: &Records,
    secrets: &mut Secrets,
    store: Option<&mut Writer<'_>>,
    durable: bool,
) {
    if !durable {
        return;
    }
    let referenced: BTreeSet<_> = records.values().map(|r| &r.revision).collect();
    if secrets.keys().all(|key| referenced.contains(key)) {
        return;
    }
    let mut retained = secrets.clone();
    retained.retain(|key, _| referenced.contains(key));
    // On reopening, the previous process may have exited after rename but
    // before directory sync. Confirm it before replacing the secrets file.
    if let Some(store) = store
        && store
            .sync_directory()
            .map_err(Error::from)
            .and_then(|()| write_secrets(store, &retained))
            .is_err()
    {
        tracing::warn!("obsolete camera credentials pending cleanup");
        return;
    }
    *secrets = retained;
}

fn write_secrets(store: &mut Writer<'_>, secrets: &Secrets) -> Result<(), Error> {
    let mut doc = store.secrets().clone();
    doc.insert(
        "cameras".into(),
        serde_json::to_value(secrets).map_err(|_| Error::Invalid)?,
    );
    store.save_secrets(doc)?;
    Ok(())
}

#[cfg(test)]
mod tests;
