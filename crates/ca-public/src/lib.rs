//! Public JSON API in core services. Depends on the registry, never worker
//! processes or the supervisor protocol. HTTP/1.1 and WebSocket framing
//! (RFC 9112 and RFC 6455) are handled by hyper and axum.
mod auth;
mod http;
mod live;
mod logs;
pub use auth::MediaKey;
use auth::{Auth, Principal};
pub use http::IngressOrigin;
use live::Viewer;
pub use live::{Live, LiveRequest};
mod protocol;
pub use logs::Logs;
pub use protocol::*;

use axum::{
    Router,
    extract::{
        State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::StatusCode,
    routing::get,
};
use ca_core::task::{spawn_blocking_named, spawn_named};
use ca_registry::{Error, Owner, Registry};
use futures_util::SinkExt as _;
use hyper_util::{rt::TokioIo, service::TowerToHyperService};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{Semaphore, broadcast},
    time::timeout,
};

#[derive(Debug, thiserror::Error)]
pub enum StartupError {
    #[error("cannot generate server identifier")]
    Entropy,
    #[error("invalid stored API tokens")]
    Tokens,
    #[error("invalid stored administrator accounts")]
    Accounts,
    #[error("invalid stored server identifier")]
    Invalid,
    #[error(transparent)]
    Store(#[from] ca_store::Error),
}

impl ServerInfo {
    pub fn load(store: Option<&mut ca_store::Store>) -> Result<Self, StartupError> {
        let mut settings = store
            .as_ref()
            .and_then(|s| s.config()["settings"].as_object())
            .cloned()
            .unwrap_or_default();
        auth::accounts(settings.get("users")).map_err(|_| StartupError::Accounts)?;
        auth::restored_tokens(store.as_deref()).map_err(|_| StartupError::Tokens)?;
        let server_id = if let Some(value) = settings.get("server_id") {
            value
                .as_str()
                .filter(|id| id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()))
                .ok_or(StartupError::Invalid)?
                .to_owned()
        } else {
            let mut bytes = [0; 16];
            getrandom::fill(&mut bytes).map_err(|_| StartupError::Entropy)?;
            let id = format!("{:032x}", u128::from_be_bytes(bytes));
            if let Some(store) = store {
                settings.insert("server_id".into(), id.clone().into());
                store.save_settings(settings)?;
            }
            id
        };
        Ok(Self {
            server_id,
            server_version: env!("CARGO_PKG_VERSION").into(),
            schema_version: 1,
            min_supported_schema_version: 1,
        })
    }
}

#[derive(Clone)]
struct Services {
    info: ServerInfo,
    registry: Arc<Mutex<Registry>>,
    auth: Arc<Auth>,
    identity: Option<Principal>,
    health: Health,
    live: Live,
    ingress: bool,
    ingress_origin: Option<IngressOrigin>,
}

impl Services {
    // Serialize local read admission with token revocation. The watch guard
    // is dropped before the caller awaits any socket write.
    fn authorized_read<T>(&self, read: impl FnOnce() -> T) -> Option<T> {
        let principal = self.identity.as_ref()?;
        let active = self.auth.active.borrow();
        if principal
            .token
            .as_ref()
            .is_some_and(|id| !active.contains(id))
        {
            return None;
        }
        Some(read())
    }

    fn admit_event(&self, event: ca_registry::Event) -> Option<Event> {
        self.authorized_read(|| Event::from(event))
    }
}

/// The proxy that may sign its users in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ingress {
    /// Its address. `None` trusts no proxy.
    pub peer: Option<std::net::IpAddr>,
    /// The exact browser origin for WebSocket login through the proxy.
    pub origin: Option<IngressOrigin>,
}

/// Register the bound socket on the core runtime before signaling readiness.
pub fn prepare(
    listener: std::net::TcpListener,
    info: ServerInfo,
    mut registry: Registry,
    health: Health,
    live: Live,
    ingress: Ingress,
) -> std::io::Result<impl Future<Output = ()>> {
    let listener = tokio::net::TcpListener::from_std(listener)?;
    let auth = Arc::new(
        Auth::load(&mut registry, ingress.peer)
            .map_err(|_| std::io::Error::other("cannot initialize authentication storage"))?,
    );
    tracing::info!(address=%listener.local_addr()?,"public API listening");
    Ok(accept(
        listener,
        Services {
            info,
            registry: Arc::new(Mutex::new(registry)),
            identity: None,
            auth,
            health,
            live,
            ingress: false,
            ingress_origin: ingress.origin,
        },
    ))
}

// Keep OS diagnostics in the operator log. The public buffer retains
// only the static message, never the formatted error.
fn warn_accept_error(error: &std::io::Error) {
    tracing::warn!(%error, "public API accept failed, retrying");
}

async fn accept(listener: tokio::net::TcpListener, services: Services) {
    // Upgraded sockets can live indefinitely. Only HTTP requests and
    // pending handshakes count against the short-lived HTTP budget.
    let http = Arc::new(Semaphore::new(64));
    let sessions = Arc::new(Semaphore::new(64));
    let app = Router::new()
        .route("/v0/metrics", get(http::metrics))
        .route("/health", get(|| async { StatusCode::OK }))
        .route(
            "/ws",
            get(
                move |ws: WebSocketUpgrade,
                      State(mut s): State<Services>,
                      axum::Extension(peer): axum::Extension<std::net::IpAddr>,
                      headers: axum::http::HeaderMap| {
                    s.ingress = http::websocket_ingress(&s, peer, &headers);
                    let permit = sessions.clone().try_acquire_owned();
                    async move {
                        let permit = permit.map_err(|_| StatusCode::TOO_MANY_REQUESTS)?;
                        Ok::<_, StatusCode>(
                            ws.max_frame_size(65536).max_message_size(65536).on_upgrade(
                                move |socket| async move {
                                    let _permit = permit;
                                    session(socket, s, peer).await;
                                },
                            ),
                        )
                    }
                },
            ),
        )
        .route(
            "/setup",
            get(http::page)
                .post(http::create)
                .layer(axum::extract::DefaultBodyLimit::max(8192)),
        )
        .route("/media/{*path}", get(http::protected))
        .fallback(http::protected)
        .with_state(services);
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(pair) => pair,
            Err(error) => {
                warn_accept_error(&error);
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            }
        };
        let Ok(permit) = http.clone().try_acquire_owned() else {
            continue;
        };
        let app = app.clone().layer(axum::Extension(peer.ip()));
        spawn_named("public.http", async move {
            let _http_permit = permit;
            let connection = hyper::server::conn::http1::Builder::new()
                .keep_alive(false)
                .max_buf_size(16384)
                .max_headers(64)
                .serve_connection(TokioIo::new(stream), TowerToHyperService::new(app))
                .with_upgrades();
            let _ = timeout(Duration::from_secs(10), connection).await;
        });
    }
}

const LOGIN_TIMEOUT: Duration = Duration::from_secs(15);
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);

async fn send(socket: &mut WebSocket, value: &impl serde::Serialize) -> bool {
    let Ok(text) = serde_json::to_string(value) else {
        return false;
    };
    matches!(
        timeout(WRITE_TIMEOUT, socket.send(Message::Text(text.into()))).await,
        Ok(Ok(()))
    )
}

type Subscription = broadcast::Receiver<ca_registry::Event>;

async fn session(mut socket: WebSocket, mut s: Services, peer: std::net::IpAddr) {
    if !send(&mut socket, &s.info).await {
        return;
    }
    let mut events: Option<Subscription> = None;
    let mut viewer = Viewer::new(s.live.clone());
    // One deadline covers the first command and password queue, even if
    // the client keeps sending control frames.
    let deadline = tokio::time::sleep(LOGIN_TIMEOUT);
    tokio::pin!(deadline);
    let mut changes = s.health.0.subscribe();
    let mut active = s.auth.active.subscribe();
    loop {
        if s.identity
            .as_ref()
            .and_then(|p| p.token.as_ref())
            .is_some_and(|id| !active.borrow_and_update().contains(id))
        {
            let _ = timeout(WRITE_TIMEOUT, socket.send(Message::Close(None))).await;
            break;
        }
        let (event, health_ready) = tokio::select! {
            biased;
            _ = &mut deadline, if s.identity.is_none() => {
                let _ = timeout(WRITE_TIMEOUT, socket.send(Message::Close(None))).await;
                break;
            }
            _ = active.changed() => continue,
            // Ahead of the client's frames, which could otherwise hold these
            // back. Each session has only a limited number of events.
            event = viewer.next() => {
                // A client that missed an event must connect and offer again.
                let Some(event) = event else { break };
                if let Some(event) = s.authorized_read(|| event)
                    && !send(&mut socket, &event).await
                {
                    break;
                }
                continue;
            }
            frame = socket.recv() => {
                match frame {
                    Some(Ok(Message::Text(text))) => {
                        if events.is_none() { changes.borrow_and_update(); }
                        let pending_login = s.identity.is_none();
                        let reply = tokio::select! {
                            biased;
                            _ = &mut deadline, if pending_login => {
                                let _ = timeout(WRITE_TIMEOUT, socket.send(Message::Close(None))).await;
                                break;
                            }
                            reply = dispatch(&mut s, &text, &mut events, &mut viewer, peer) => reply,
                        };
                        if !send(&mut socket, &reply).await {
                            break;
                        }
                        if s.identity.is_none() {
                            let _ = timeout(WRITE_TIMEOUT, socket.send(Message::Close(None))).await;
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) => {
                        // RFC 6455 §5.5.1. Tungstenite queued the reply on read.
                        // Flush it before dropping the socket and its permit.
                        let _ = timeout(WRITE_TIMEOUT, socket.flush()).await;
                        break;
                    }
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                    _ => break,
                }
                // A continuously readable socket must not starve the bounded
                // subscription. Admit one queued event after each frame.
                let Some(rx) = &mut events else { continue };
                match rx.try_recv() {
                    Ok(event) => (Some(event), false),
                    Err(broadcast::error::TryRecvError::Empty) => (None, false),
                    Err(_) => break,
                }
            },
            event = async {
                match &mut events {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                // A lagged subscriber must reconnect and refresh its snapshot.
                let Ok(event) = event else { break };
                (Some(event), false)
            }
            _ = changes.changed(), if events.is_some() => (None, true),
        };
        if let Some(event) = event.and_then(|event| s.admit_event(event))
            && !send(&mut socket, &event).await
        {
            break;
        }
        // One turn each for a command, a queued camera event and the latest
        // health change, even when each write takes longer than a sample.
        if health_ready || changes.has_changed().unwrap_or(false) {
            changes.borrow_and_update();
            if s.authorized_read(|| ()).is_none() {
                continue;
            }
            if !send(&mut socket, &Event::HealthChanged {}).await {
                break;
            }
        }
    }
}

async fn dispatch(
    s: &mut Services,
    text: &str,
    events: &mut Option<Subscription>,
    viewer: &mut Viewer,
    peer: std::net::IpAddr,
) -> Reply {
    #[derive(serde::Deserialize)]
    struct Envelope {
        message_id: String,
    }
    let id = serde_json::from_str::<Envelope>(text)
        .ok()
        .map(|e| e.message_id)
        .filter(|id| !id.is_empty() && id.chars().count() <= 128);
    let invalid = || Reply::Failure {
        message_id: id.clone().unwrap_or_default(),
        error_code: Code::InvalidRequest,
        details: "Invalid command or arguments".into(),
    };
    let Ok(request) = serde_json::from_str::<Request>(text) else {
        return invalid();
    };
    if id.is_none() {
        return invalid();
    }
    let message_id = request.message_id;
    let success = |result| Reply::Success {
        message_id: message_id.clone(),
        result,
    };
    let failure = |error_code| Reply::Failure {
        message_id: message_id.clone(),
        details: match error_code {
            Code::ReadOnly => "A service-owned data directory and files are required",
            Code::Unauthorized => "Authentication required",
            Code::NotFound => "Token not found",
            Code::InvalidRequest => "Invalid command or arguments",
            _ => "Authentication service unavailable",
        }
        .into(),
        error_code,
    };
    if s.identity.is_none() {
        let Command::Login(login) = request.command else {
            return failure(Code::Unauthorized);
        };
        let registry = s.registry.clone();
        let ingress = s.ingress;
        let permit = if matches!(login, Login::Password { .. }) {
            if !s.auth.configured() || !s.auth.admit_password(peer) {
                return failure(Code::Unauthorized);
            }
            let Ok(permit) = s.auth.passwords.clone().acquire_owned().await else {
                return failure(Code::InternalError);
            };
            Some(permit)
        } else {
            None
        };
        let result = spawn_blocking_named("auth.login", move || {
            let _permit = permit;
            let registry = registry.lock().map_err(|_| Code::InternalError)?;
            auth::login(registry, login, ingress)
        })
        .await
        .unwrap_or(Err(Code::InternalError));
        return match result {
            Ok(identity) => {
                s.identity = Some(identity);
                success(Output::Done {})
            }
            Err(code) => failure(code),
        };
    }
    let Some(principal) = s.identity.as_ref() else {
        return failure(Code::Unauthorized);
    };
    if matches!(request.command, Command::Login(_)) {
        return failure(Code::InvalidRequest);
    }
    if matches!(
        request.command,
        Command::CreateToken { .. } | Command::ListTokens {} | Command::RevokeToken { .. }
    ) {
        let editing = !matches!(request.command, Command::ListTokens {});
        let registry = s.registry.clone();
        let auth = s.auth.clone();
        let token = principal.token.clone();
        let result = spawn_blocking_named("auth.manage", move || {
            let mut registry = registry.lock().map_err(|_| Code::InternalError)?;
            if token.is_some_and(|id| !auth.active.borrow().contains(&id)) {
                return Err(Code::Unauthorized);
            }
            auth.manage(&mut registry, request.command)
        })
        .await
        .unwrap_or(Err(Code::InternalError));
        if editing && matches!(result, Err(Code::InternalError)) {
            return Reply::Failure {
                message_id,
                error_code: Code::InternalError,
                details: "Token change unconfirmed. Check auth/tokens_list before retrying.".into(),
            };
        }
        return result.map_or_else(failure, success);
    }
    let actor = principal.actor;
    if matches!(request.command, Command::Info {}) {
        return success(Output::Info(s.info.clone()));
    }
    if matches!(request.command, Command::Health {}) {
        return s
            .authorized_read(|| s.health.0.borrow().items.clone())
            .map_or_else(
                || failure(Code::Unauthorized),
                |items| success(Output::Health(items)),
            );
    }
    if let Command::SetLevel { level, overrides } = request.command {
        return match s.authorized_read(|| Logs::set_level(overrides.encode(level))) {
            None => failure(Code::Unauthorized),
            Some(false) => failure(Code::InternalError),
            Some(true) => success(Output::Done {}),
        };
    }
    if matches!(request.command, Command::Logs {}) {
        return s.authorized_read(Logs::recent).map_or_else(
            || failure(Code::Unauthorized),
            |lines| success(Output::Logs(lines)),
        );
    }
    if matches!(
        request.command,
        Command::LiveOffer { .. } | Command::LiveCandidate { .. } | Command::LiveClose { .. }
    ) {
        return match live(s, viewer, request.command).await {
            Ok(result) => success(result),
            Err((error_code, details)) => Reply::Failure {
                message_id,
                error_code,
                details: details.into(),
            },
        };
    }
    let registry = s.registry.clone();
    let token = principal.token.clone();
    let auth = s.auth.clone();
    let response = spawn_blocking_named("public.registry", move || {
        let mut registry = registry.lock().ok()?;
        if token.is_some_and(|id| !auth.active.borrow().contains(&id)) {
            return Some((Err(Error::Owner), None));
        }
        if matches!(request.command, Command::Subscribe {}) {
            return Some((Ok(Output::Done {}), Some(registry.subscribe())));
        }
        Some((camera(&mut registry, actor, request.command), None))
    })
    .await;
    match response {
        Ok(Some((Ok(value), subscription))) => {
            if events.is_none() {
                *events = subscription;
            }
            success(value)
        }
        Ok(Some((Err(error), _))) => {
            let error_code = match error {
                Error::Owner => Code::Forbidden,
                Error::Missing => Code::NotFound,
                Error::Conflict => Code::Conflict,
                Error::Invalid | Error::NewEndpoint => Code::InvalidRequest,
                Error::ReadOnly => Code::ReadOnly,
                Error::Entropy | Error::Store(_) => Code::InternalError,
            };
            let details = if matches!(error_code, Code::InternalError) {
                "Cannot commit camera settings".into()
            } else {
                error.to_string()
            };
            Reply::Failure {
                message_id,
                error_code,
                details,
            }
        }
        _ => Reply::Failure {
            message_id,
            error_code: Code::InternalError,
            details: "Registry unavailable".into(),
        },
    }
}

async fn live(
    s: &Services,
    viewer: &mut Viewer,
    command: Command,
) -> Result<Output, (Code, &'static str)> {
    let refused = |code| {
        let details = match code {
            Code::NotFound => "This connection has no live session with this ID",
            Code::InvalidRequest => "Invalid offer, candidate or ICE servers",
            Code::LimitReached => "Too many live sessions or candidates",
            Code::StreamUnavailable => "The camera has no live stream now",
            _ => "Live view failed",
        };
        (code, details)
    };
    s.authorized_read(|| ())
        .ok_or((Code::Unauthorized, "Authentication required"))?;
    match command {
        Command::LiveOffer {
            camera_id,
            sdp,
            ice_servers,
        } => {
            let registry = s.registry.clone();
            let auth = s.auth.clone();
            let token = s.identity.as_ref().and_then(|p| p.token.clone());
            // The registry stays locked while it writes to disk.
            let stream = spawn_blocking_named("public.live", move || {
                let registry = registry.lock().ok()?;
                // A revocation holds this lock, so none is under way here.
                let revoked = token.is_some_and(|id| !auth.active.borrow().contains(&id));
                Some((!revoked).then(|| registry.live_stream(&camera_id)))
            })
            .await
            .ok()
            .flatten()
            .ok_or_else(|| refused(Code::InternalError))?
            .ok_or((Code::Unauthorized, "Authentication required"))?
            .map_err(|_| (Code::NotFound, "Camera not found"))?
            .ok_or_else(|| refused(Code::StreamUnavailable))?;
            let session_id = viewer
                .offer(stream, sdp, ice_servers)
                .await
                .map_err(refused)?;
            return Ok(Output::LiveSession { session_id });
        }
        Command::LiveCandidate {
            session_id,
            candidate,
            sdp_mid,
            sdp_mline_index,
        } => {
            viewer
                .candidate(session_id, candidate, sdp_mid, sdp_mline_index)
                .await
        }
        Command::LiveClose { session_id } => viewer.close(session_id),
        _ => Err(Code::InvalidRequest),
    }
    .map_err(refused)?;
    Ok(Output::Done {})
}

fn camera(registry: &mut Registry, actor: Owner, command: Command) -> Result<Output, Error> {
    match command {
        Command::List {} => return Ok(Output::List(registry.cameras().collect())),
        Command::Get { id } => {
            return registry
                .cameras()
                .find(|c| c.id() == id)
                .map(Output::Camera)
                .ok_or(Error::Missing);
        }
        Command::Add {
            camera,
            credentials,
        } => return registry.add(actor, camera, credentials).map(Output::Camera),
        Command::Update(Edit::Replace {
            id,
            camera,
            credentials,
        }) => {
            return registry
                .update(actor, &id, camera, credentials)
                .map(Output::Camera);
        }
        Command::Update(Edit::Recording { id, recording }) => {
            registry.set_recording(actor, &id, recording)?
        }
        Command::Update(Edit::Clear { id, .. }) => registry.clear_credentials(actor, &id)?,
        Command::Remove { id } => registry.remove(actor, &id)?,
        _ => return Err(Error::Invalid),
    }
    Ok(Output::Done {})
}

#[derive(Default)]
struct Snapshot {
    items: Vec<HealthItem>,
    metrics: Option<axum::body::Bytes>,
}

/// One bounded latest snapshot. Slow subscribers coalesce changes.
#[derive(Clone)]
pub struct Health(tokio::sync::watch::Sender<Snapshot>);

impl Default for Health {
    fn default() -> Self {
        Self(tokio::sync::watch::channel(Snapshot::default()).0)
    }
}

impl Health {
    pub fn publish(&self, mut items: Vec<HealthItem>, metrics: Option<String>) {
        items.sort_by(|a, b| a.key.cmp(&b.key));
        self.0.send_if_modified(|current| {
            current.metrics = metrics.map(Into::into);
            if current.items == items {
                return false;
            }
            current.items = items;
            true
        });
    }
}

#[cfg(test)]
mod tests;
