//! The four kinds of JSON text frames exchanged on /ws.
use ca_registry::{Camera, Credentials, Input, Recording};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::logs::Line;

/// Schema entry points. Each frame carries one of these types.
#[derive(JsonSchema)]
pub struct Bundle {
    pub hello: ServerInfo,
    pub request: Request,
    pub reply: Reply,
    pub event: Event,
}

#[derive(JsonSchema, Serialize, Clone)]
pub struct ServerInfo {
    pub server_id: String,
    pub server_version: String,
    #[schemars(range(max = u32::MAX))]
    pub schema_version: u32,
    #[schemars(range(max = u32::MAX))]
    pub min_supported_schema_version: u32,
}

#[derive(JsonSchema, Deserialize)]
pub struct Request {
    #[schemars(length(min = 1, max = 128))]
    pub message_id: String,
    #[serde(flatten)]
    pub command: Command,
}

#[derive(JsonSchema, Deserialize)]
#[serde(tag = "command", content = "args", deny_unknown_fields)]
pub enum Command {
    #[serde(rename = "auth/login")]
    Login(Login),
    #[serde(rename = "auth/token_create")]
    CreateToken {
        name: String,
        #[serde(default)]
        home_assistant: bool,
    },
    #[serde(rename = "auth/tokens_list")]
    ListTokens {},
    #[serde(rename = "auth/token_revoke")]
    RevokeToken { id: String },
    #[serde(rename = "health/get")]
    Health {},
    #[serde(rename = "server/info")]
    Info {},
    #[serde(rename = "subscribe_events")]
    Subscribe {},
    #[serde(rename = "cameras/list")]
    List {},
    #[serde(rename = "cameras/get")]
    Get { id: String },
    #[serde(rename = "cameras/add")]
    Add {
        camera: Input,
        credentials: Option<Credentials>,
    },
    #[serde(rename = "cameras/update")]
    Update(Edit),
    #[serde(rename = "cameras/remove")]
    Remove { id: String },
    #[serde(rename = "live/offer")]
    LiveOffer {
        camera_id: String,
        /// The browser's SDP offer, with a video section to receive.
        sdp: String,
        /// For this session only.
        ice_servers: Option<Vec<IceServer>>,
    },
    #[serde(rename = "live/candidate")]
    LiveCandidate {
        session_id: String,
        /// As in the browser's `RTCIceCandidateInit`. Empty after the last one.
        candidate: String,
        sdp_mid: Option<String>,
        sdp_mline_index: Option<u32>,
    },
    #[serde(rename = "live/close")]
    LiveClose { session_id: String },
    #[serde(rename = "logs/set_level")]
    SetLevel {
        level: LogLevel,
        #[serde(default)]
        overrides: LogOverrides,
    },
    #[serde(rename = "logs/get")]
    Logs {},
}

#[derive(JsonSchema, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum Edit {
    Replace {
        id: String,
        camera: Input,
        credentials: Option<Credentials>,
    },
    Recording {
        id: String,
        recording: Recording,
    },
    Clear {
        id: String,
        clear_credentials: Confirm,
    },
}

/// A server for ICE, as in the browser's `RTCIceServer`. Its credential is
/// never printable or serializable.
#[derive(JsonSchema, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IceServer {
    /// `stun:`, `turn:` or `turns:` URLs.
    pub urls: Vec<String>,
    pub username: Option<String>,
    pub credential: Option<String>,
}

#[derive(JsonSchema, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Confirm {
    Yes,
}

#[derive(Debug, JsonSchema, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Code {
    InvalidRequest,
    Unauthorized,
    Forbidden,
    NotFound,
    Conflict,
    ReadOnly,
    /// The camera has no stream to play now. Trying again later can help.
    StreamUnavailable,
    /// Too many live sessions, or too many candidates for one.
    LimitReached,
    InternalError,
}

/// Why a live session ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LiveEnd {
    /// The viewer closed its peer connection.
    PeerClosed,
    /// The server closed the session.
    SessionClosed,
    /// The camera was removed or disabled.
    StreamDeleted,
    /// The camera has another address or codec. A new offer can play it.
    StreamChanged,
    /// The part of the server that plays the camera stopped and restarts.
    WorkerCrashed,
    SourceUnreachable,
    SourceAuthFailed,
    SourceTimeout,
    SourceProtocolError,
    SourceEnded,
    SourceNotLive,
    /// No network path between the viewer and the server.
    IceFailed,
    InvalidSdp,
    NoVideoTrack,
    /// The offer lists no codec that the camera sends.
    VideoCodecUnsupported,
    ShuttingDown,
    InternalError,
}

#[derive(JsonSchema, Serialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum Reply {
    Success {
        message_id: String,
        result: Output,
    },
    Failure {
        message_id: String,
        error_code: Code,
        details: String,
    },
}

#[derive(JsonSchema, Serialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum Output {
    Token { id: String, token: String },
    Tokens(Vec<TokenInfo>),
    Info(ServerInfo),
    List(Vec<Camera>),
    Camera(Camera),
    Logs(Vec<Line>),
    Health(Vec<HealthItem>),
    LiveSession { session_id: String },
    Done {},
}

#[derive(Clone, JsonSchema, Serialize)]
#[serde(tag = "event", content = "data", rename_all = "snake_case")]
pub enum Event {
    HealthChanged {},
    CameraAdded {
        id: String,
    },
    CameraUpdated {
        id: String,
    },
    CameraRemoved {
        id: String,
    },
    LiveAnswer {
        session_id: String,
        sdp: String,
    },
    LiveCandidate {
        session_id: String,
        /// Empty after the last candidate.
        candidate: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sdp_mid: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sdp_mline_index: Option<u32>,
    },
    /// The last event of a session, unless the client closed it.
    LiveClosed {
        session_id: String,
        code: LiveEnd,
        details: String,
    },
}

impl From<ca_registry::Event> for Event {
    fn from(value: ca_registry::Event) -> Self {
        use ca_registry::Event as E;
        match value {
            E::CameraAdded(id) => Self::CameraAdded { id },
            E::CameraUpdated(id) => Self::CameraUpdated { id },
            E::CameraRemoved(id) => Self::CameraRemoved { id },
        }
    }
}

/// Credentials are never printable or serializable.
#[derive(Deserialize, JsonSchema)]
#[serde(untagged, deny_unknown_fields)]
pub enum Login {
    Password { username: String, password: String },
    Token { token: String },
    Ingress {},
}

#[derive(Clone, Serialize, Deserialize, JsonSchema)]
pub struct TokenInfo {
    pub id: String,
    pub name: String,
    pub home_assistant: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum HealthState {
    Ok,
    Warning,
    Error,
}

#[derive(Clone, Debug, PartialEq, JsonSchema, Serialize)]
pub struct HealthItem {
    pub key: String,
    pub state: HealthState,
    pub message: String,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub numbers: std::collections::BTreeMap<String, f64>,
}

/// Fixed vocabulary keeps arbitrary filter expressions out of the service.
#[derive(Clone, Copy, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Off,
    Error,
    Warn,
    Info,
    Debug,
    Trace,
}

#[derive(Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LogOverrides {
    pub core: Option<LogLevel>,
    pub supervisor: Option<LogLevel>,
    pub worker: Option<LogLevel>,
}

impl LogOverrides {
    /// A single byte replaces the complete policy atomically. Zero means
    /// the startup filter, and three base-six digits encode the overrides.
    pub fn encode(self, default: LogLevel) -> u8 {
        1 + self.core.unwrap_or(default) as u8
            + 6 * self.supervisor.unwrap_or(default) as u8
            + 36 * self.worker.unwrap_or(default) as u8
    }
}
