//! Public JSON API in core services. Depends on the registry, never worker
//! processes or the supervisor protocol. HTTP/1.1 and WebSocket framing
//! (RFC 9112 and RFC 6455) are handled by hyper and axum.
mod logs;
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
    // Only the authentication service may supply an identity. Until step 6
    // production connections always start and stay anonymous.
    identity: Option<Owner>,
}

/// Register the bound socket on the core runtime before signaling readiness.
pub fn prepare(
    listener: std::net::TcpListener,
    info: ServerInfo,
    registry: Registry,
) -> std::io::Result<impl Future<Output = ()>> {
    let listener = tokio::net::TcpListener::from_std(listener)?;
    tracing::info!(address=%listener.local_addr()?,"public API listening");
    Ok(accept(
        listener,
        Services {
            info,
            registry: Arc::new(Mutex::new(registry)),
            identity: None,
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
        .route("/health", get(|| async { StatusCode::OK }))
        .route(
            "/ws",
            get(move |ws: WebSocketUpgrade, State(s): State<Services>| {
                let permit = sessions.clone().try_acquire_owned();
                async move {
                    let permit = permit.map_err(|_| StatusCode::TOO_MANY_REQUESTS)?;
                    Ok::<_, StatusCode>(
                        ws.max_frame_size(65536).max_message_size(65536).on_upgrade(
                            move |socket| async move {
                                let _permit = permit;
                                session(socket, s).await;
                            },
                        ),
                    )
                }
            }),
        )
        .route("/media/{*path}", get(protected))
        .fallback(protected)
        .with_state(services);
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(error) => {
                warn_accept_error(&error);
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            }
        };
        let Ok(permit) = http.clone().try_acquire_owned() else {
            continue;
        };
        let app = app.clone();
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

async fn protected(State(s): State<Services>) -> StatusCode {
    if s.identity.is_none() {
        StatusCode::UNAUTHORIZED
    } else {
        StatusCode::NOT_FOUND
    }
}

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

async fn session(mut socket: WebSocket, s: Services) {
    if !send(&mut socket, &s.info).await {
        return;
    }
    let mut events: Option<Subscription> = None;
    loop {
        tokio::select! {
            frame = socket.recv() => match frame {
                Some(Ok(Message::Text(text))) => {
                    let reply = dispatch(&s, &text, &mut events).await;
                    if !send(&mut socket, &reply).await {
                        break;
                    }
                }
                Some(Ok(Message::Close(_))) => {
                    // RFC 6455 §5.5.1. Tungstenite queued the reply on read.
                    // Flush it before dropping the socket and its permit.
                    let _ = timeout(WRITE_TIMEOUT, socket.flush()).await;
                    break;
                }
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                _ => break,
            },
            event = async {
                match &mut events {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                // A lagged subscriber must reconnect and refresh its snapshot.
                let Ok(event) = event else { break };
                if !send(&mut socket, &Event::from(event)).await {
                    break;
                }
            }
        }
    }
}

async fn dispatch(s: &Services, text: &str, events: &mut Option<Subscription>) -> Reply {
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
    if matches!(request.command, Command::Info {}) {
        return success(Output::Info(s.info.clone()));
    }
    let Some(actor) = s.identity else {
        return Reply::Failure {
            message_id,
            error_code: Code::Unauthorized,
            details: "Authentication required".into(),
        };
    };
    if matches!(request.command, Command::Logs {}) {
        return success(Output::Logs(Logs::recent()));
    }
    let registry = s.registry.clone();
    let response = spawn_blocking_named("public.registry", move || {
        let mut registry = registry.lock().ok()?;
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

#[cfg(test)]
mod tests;
