//! Live sessions of the public API, played by the supervisor. All of them
//! share one control connection, since the control API accepts only a few
//! connections and the demand replay needs one of its own.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use ca_api_types::error::ErrorCode;
use ca_api_types::limits::MAX_MESSAGE_BYTES;
use ca_api_types::session::{IceServer, SessionEvent};
use ca_core::clock::{Clock as _, SystemClock};
use ca_public::{Code, Event, LiveEnd, LiveRequest};
use serde_json::{Value, json};
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::ctl::Client;
use crate::demand;

/// The longest wait for the control socket, which every viewer shares.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Room for the command ID that the client adds to a frame.
const ID_BYTES: usize = 32;

/// Runs the sessions of every public socket until the last one is gone. The
/// control connection opens with the first offer.
pub(crate) async fn run(socket: PathBuf, mut requests: mpsc::UnboundedReceiver<LiveRequest>) {
    let mut link = None;
    loop {
        let connected = tokio::select! {
            request = requests.recv() => {
                let Some(request) = request else { return };
                if link.is_none() && matches!(request, LiveRequest::Offer { .. }) {
                    link = Link::open(&socket).await;
                }
                match &mut link {
                    Some(link) => link.forward(request).await,
                    // Dropping the request answers it.
                    None => true,
                }
            }
            frame = next(&mut link) => frame.is_some(),
        };
        if !connected && let Some(link) = link.take() {
            link.lost();
        }
    }
}

/// Handles the next control frame. `None` once the connection is gone.
async fn next(link: &mut Option<Link>) -> Option<()> {
    let Some(link) = link else {
        return std::future::pending().await;
    };
    let frame = link.client.next().await.ok()??;
    link.receive(&frame);
    Some(())
}

/// The reply that a socket waits for.
type Reply = oneshot::Sender<Result<(), Code>>;

/// An open session, or one whose offer has no result yet.
struct Session {
    /// The public session ID, which is also the one of the control API.
    id: String,
    /// The socket that owns it.
    events: broadcast::Sender<Event>,
}

/// One control connection and what depends on it.
struct Link {
    /// The connection.
    client: Client,
    /// Commands without a result, by command ID.
    calls: BTreeMap<u64, Reply>,
    /// Sessions by the command ID of their offer, which names their events.
    sessions: BTreeMap<u64, Session>,
}

impl Link {
    /// Connects to the control API.
    async fn open(socket: &Path) -> Option<Self> {
        let client = tokio::select! {
            client = demand::connect(socket) => client,
            () = SystemClock.sleep(CONNECT_TIMEOUT) => None,
        };
        if client.is_none() {
            tracing::warn!("no control connection for live view");
        }
        Some(Self {
            client: client?,
            calls: BTreeMap::new(),
            sessions: BTreeMap::new(),
        })
    }

    /// Sends a request on. `false` once the connection is gone.
    async fn forward(&mut self, request: LiveRequest) -> bool {
        let (command, reply, session) = match request {
            LiveRequest::Offer {
                session_id,
                stream_id,
                sdp,
                ice_servers,
                events,
                reply,
            } => {
                let ice_servers: Option<Vec<IceServer>> = ice_servers.map(|servers| {
                    servers
                        .into_iter()
                        .map(|server| IceServer {
                            urls: server.urls,
                            username: server.username,
                            credential: server.credential,
                        })
                        .collect()
                });
                let command = json!({"type":"webrtc/offer","session_id":session_id,
                    "stream_id":stream_id,"sdp":sdp,"ice_servers":ice_servers});
                let session = Session {
                    id: session_id,
                    events,
                };
                (command, Some(reply), Some(session))
            }
            LiveRequest::Candidate {
                session_id,
                candidate,
                sdp_mid,
                sdp_mline_index,
                reply,
            } => {
                let command = json!({"type":"webrtc/candidate","session_id":session_id,
                    "candidate":candidate,"sdp_mid":sdp_mid,"sdp_mline_index":sdp_mline_index});
                (command, Some(reply), None)
            }
            LiveRequest::Close { session_id } => {
                self.sessions.retain(|_, session| session.id != session_id);
                let command = json!({"type":"session/close","session_id":session_id});
                (command, None, None)
            }
        };
        // The control API drops a connection that sends a longer frame, and
        // with it every other session.
        if command.to_string().len().saturating_add(ID_BYTES) > MAX_MESSAGE_BYTES {
            if let Some(reply) = reply {
                let _gone = reply.send(Err(Code::InvalidRequest));
            }
            return true;
        }
        let Ok(id) = self.client.send(command).await else {
            return false;
        };
        if let Some(reply) = reply {
            self.calls.insert(id, reply);
        }
        if let Some(session) = session {
            self.sessions.insert(id, session);
        }
        true
    }

    /// Hands a result or an event to the socket it is for.
    fn receive(&mut self, frame: &Value) {
        let Some(id) = frame.get("id").and_then(Value::as_u64) else {
            return;
        };
        match frame.get("type").and_then(Value::as_str) {
            Some("result") => {
                let result = match frame.get("error") {
                    None => Ok(()),
                    Some(error) => {
                        self.sessions.remove(&id);
                        Err(refusal(error))
                    }
                };
                if let Some(reply) = self.calls.remove(&id) {
                    let _gone = reply.send(result);
                }
            }
            Some("event") => {
                let Some(session) = self.sessions.get(&id) else {
                    return;
                };
                let event = frame.get("event").cloned().unwrap_or_default();
                let Some(event) = public(&session.id, event) else {
                    return;
                };
                let ended = matches!(event, Event::LiveClosed { .. });
                let _gone = session.events.send(event);
                if ended {
                    self.sessions.remove(&id);
                }
            }
            _ => {}
        }
    }

    /// Ends every session. Dropping the calls answers them.
    fn lost(self) {
        let sessions = self.sessions.len();
        tracing::warn!(sessions, "control connection for live view lost");
        for session in self.sessions.into_values() {
            let _gone = session.events.send(Event::LiveClosed {
                session_id: session.id,
                code: LiveEnd::WorkerCrashed,
                details: "the media service restarts".into(),
            });
        }
    }
}

/// The public code for a refused control command.
fn refusal(error: &Value) -> Code {
    let code = error.get("code").and_then(Value::as_str);
    match code.and_then(ErrorCode::parse) {
        Some(ErrorCode::InvalidRequest) => Code::InvalidRequest,
        Some(ErrorCode::LimitReached) => Code::LimitReached,
        Some(ErrorCode::SessionNotFound) => Code::NotFound,
        // The stream is not defined, or the supervisor is stopping or away.
        _ => Code::StreamUnavailable,
    }
}

/// The public form of a session event. `None` for one that a client needs no
/// news of, such as the connection states that its own peer connection has.
fn public(session_id: &str, event: Value) -> Option<Event> {
    let session_id = session_id.to_owned();
    match serde_json::from_value(event).ok()? {
        SessionEvent::Answer { sdp } => Some(Event::LiveAnswer { session_id, sdp }),
        SessionEvent::Candidate {
            candidate,
            sdp_mid,
            sdp_mline_index,
        } => Some(Event::LiveCandidate {
            session_id,
            candidate,
            sdp_mid,
            sdp_mline_index,
        }),
        SessionEvent::Closed { code, message } => Some(Event::LiveClosed {
            session_id,
            // Both APIs use the same names.
            code: serde_json::from_value(json!(code)).unwrap_or(LiveEnd::InternalError),
            details: message,
        }),
        SessionEvent::Warning { code, .. } => {
            tracing::info!(session.id = session_id, %code, "live session warning");
            None
        }
        SessionEvent::Session { .. } | SessionEvent::State { .. } => None,
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::arithmetic_side_effects,
        clippy::missing_docs_in_private_items,
        reason = "test code"
    )]

    use futures_util::{SinkExt as _, StreamExt as _};
    use tokio::net::{UnixListener, UnixStream};
    use tokio_tungstenite::{WebSocketStream, tungstenite::Message};

    use super::*;

    type Control = WebSocketStream<UnixStream>;
    type Requests = mpsc::UnboundedSender<LiveRequest>;

    /// Runs `test` as the public API and the supervisor next to the service.
    async fn against(name: &str, test: impl AsyncFnOnce(Requests, UnixListener)) {
        let socket = std::env::temp_dir().join(format!("ca-{name}-{}.sock", std::process::id()));
        let listener = UnixListener::bind(&socket).unwrap();
        let (requests, service) = mpsc::unbounded_channel();
        tokio::select! {
            ((), ()) = async { tokio::join!(run(socket.clone(), service), test(requests, listener)) } => {}
            () = SystemClock.sleep(Duration::from_secs(10)) => panic!("{name} stalled"),
        }
        std::fs::remove_file(socket).unwrap();
    }

    async fn accept(listener: &UnixListener) -> Control {
        let mut ws = tokio_tungstenite::accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        send(
            &mut ws,
            json!({"type":"hello","api":ca_api_types::API_VERSION}),
        )
        .await;
        ws
    }

    async fn send(ws: &mut Control, frame: Value) {
        ws.send(Message::text(frame.to_string())).await.unwrap();
    }

    async fn read(ws: &mut Control) -> Value {
        let frame = ws.next().await.unwrap().unwrap();
        serde_json::from_str(frame.to_text().unwrap()).unwrap()
    }

    type Answer = oneshot::Receiver<Result<(), Code>>;

    fn offer(requests: &Requests, id: &str, sdp: &str) -> (Answer, broadcast::Receiver<Event>) {
        let (reply, answer) = oneshot::channel();
        let (events, received) = broadcast::channel(8);
        let request = LiveRequest::Offer {
            session_id: id.into(),
            stream_id: "front.main".into(),
            sdp: sdp.into(),
            ice_servers: Some(vec![ca_public::IceServer {
                urls: vec!["turn:relay.example".into()],
                username: Some("user".into()),
                credential: Some("secret".into()),
            }]),
            events,
            reply,
        };
        assert!(requests.send(request).is_ok());
        (answer, received)
    }

    fn candidate(requests: &Requests, id: &str) -> Answer {
        let (reply, answer) = oneshot::channel();
        let request = LiveRequest::Candidate {
            session_id: id.into(),
            candidate: "candidate:1".into(),
            sdp_mid: Some("0".into()),
            sdp_mline_index: Some(0),
            reply,
        };
        assert!(requests.send(request).is_ok());
        answer
    }

    fn close(requests: &Requests, id: &str) {
        let session_id = id.into();
        assert!(requests.send(LiveRequest::Close { session_id }).is_ok());
    }

    async fn event(events: &mut broadcast::Receiver<Event>) -> Value {
        serde_json::to_value(events.recv().await.unwrap()).unwrap()
    }

    #[tokio::test]
    async fn sessions_share_one_connection_and_get_only_their_own_events() {
        against("live-share", async |requests, listener| {
            let (first, mut front) = offer(&requests, "one", "v=0 one");
            let (second, mut rear) = offer(&requests, "two", "v=0 two");
            let mut ws = accept(&listener).await;
            assert_eq!(
                read(&mut ws).await,
                json!({"type":"webrtc/offer","id":1,"session_id":"one","stream_id":"front.main","sdp":"v=0 one",
                    "ice_servers":[{"urls":["turn:relay.example"],"username":"user","credential":"secret"}]})
            );
            assert_eq!(read(&mut ws).await["session_id"], "two");
            for id in [2, 1] {
                send(&mut ws, json!({"type":"result","id":id,"success":true,"result":{}})).await;
            }
            assert!(first.await.unwrap().is_ok());
            assert!(second.await.unwrap().is_ok());
            for (id, sent) in [
                (1, json!({"type":"session","session_id":"one"})),
                (1, json!({"type":"state","ice":"checking","dtls":"new"})),
                (1, json!({"type":"warning","code":"turn_unsupported","message":""})),
                (1, json!({"type":"unknown"})),
                (9, json!({"type":"answer","sdp":"nobody"})),
                (1, json!({"type":"answer","sdp":"v=0 answer"})),
                (2, json!({"type":"candidate","candidate":"candidate:2","sdp_mid":"0","sdp_mline_index":0})),
                (1, json!({"type":"closed","code":"ice_failed","message":"no path"})),
                // Nothing follows the last event.
                (1, json!({"type":"answer","sdp":"late"})),
            ] {
                send(&mut ws, json!({"type":"event","id":id,"event":sent})).await;
            }
            assert_eq!(
                event(&mut front).await,
                json!({"event":"live_answer","data":{"session_id":"one","sdp":"v=0 answer"}})
            );
            assert_eq!(
                event(&mut front).await,
                json!({"event":"live_closed","data":{"session_id":"one","code":"ice_failed","details":"no path"}})
            );
            assert!(matches!(
                front.recv().await,
                Err(broadcast::error::RecvError::Closed)
            ));
            assert_eq!(
                event(&mut rear).await,
                json!({"event":"live_candidate","data":{"session_id":"two","candidate":"candidate:2","sdp_mid":"0","sdp_mline_index":0}})
            );

            let answer = candidate(&requests, "two");
            assert_eq!(
                read(&mut ws).await,
                json!({"type":"webrtc/candidate","id":3,"session_id":"two","candidate":"candidate:1","sdp_mid":"0","sdp_mline_index":0})
            );
            // Frames without a use must not end the connection.
            send(&mut ws, json!({"type":"shutdown"})).await;
            send(&mut ws, json!({"type":"pong","id":3})).await;
            send(&mut ws, json!({"type":"result","id":3,"success":true,"result":{}})).await;
            assert!(answer.await.unwrap().is_ok());

            close(&requests, "two");
            assert_eq!(
                read(&mut ws).await,
                json!({"type":"session/close","id":4,"session_id":"two"})
            );
            assert!(matches!(
                rear.recv().await,
                Err(broadcast::error::RecvError::Closed)
            ));
        })
        .await;
    }

    #[tokio::test]
    async fn refusals_become_public_codes_and_leave_no_session() {
        against("live-refuse", async |requests, listener| {
            let mut connection = None;
            for (id, code, expected) in [
                (1, "stream_not_found", "stream_unavailable"),
                (2, "internal_error", "stream_unavailable"),
                (3, "limit_reached", "limit_reached"),
                (4, "invalid_request", "invalid_request"),
                (5, "session_not_found", "not_found"),
            ] {
                let (answer, mut events) = offer(&requests, code, "v=0");
                let ws = match &mut connection {
                    Some(ws) => ws,
                    None => connection.insert(accept(&listener).await),
                };
                assert_eq!(read(ws).await["id"], id);
                let error = json!({"code":code,"message":"","details":{}});
                send(
                    ws,
                    json!({"type":"result","id":id,"success":false,"error":error}),
                )
                .await;
                let refused = answer.await.unwrap().unwrap_err();
                assert_eq!(json!(refused), expected);
                assert!(matches!(
                    events.recv().await,
                    Err(broadcast::error::RecvError::Closed)
                ));
            }
        })
        .await;
    }

    #[tokio::test]
    async fn an_offer_too_long_for_a_control_frame_is_refused() {
        against("live-long", async |requests, listener| {
            let (_answer, _events) = offer(&requests, "one", "");
            let mut ws = accept(&listener).await;
            let mut frame = read(&mut ws).await;
            frame.as_object_mut().unwrap().remove("id");
            let room = MAX_MESSAGE_BYTES - ID_BYTES - frame.to_string().len();
            let (refused, _events) = offer(&requests, "two", &"a".repeat(room + 1));
            assert!(matches!(refused.await, Ok(Err(Code::InvalidRequest))));
            let (_answer, _events) = offer(&requests, "two", &"a".repeat(room));
            assert_eq!(read(&mut ws).await["session_id"], "two");
        })
        .await;
    }

    #[tokio::test]
    async fn a_lost_connection_ends_every_session_and_the_next_offer_connects_again() {
        against("live-lost", async |requests, listener| {
            // Without a connection there is no session to signal for.
            assert!(candidate(&requests, "none").await.is_err());
            let (answer, mut events) = offer(&requests, "one", "v=0");
            let mut ws = accept(&listener).await;
            read(&mut ws).await;
            send(
                &mut ws,
                json!({"type":"result","id":1,"success":true,"result":{}}),
            )
            .await;
            assert!(answer.await.unwrap().is_ok());
            let waiting = candidate(&requests, "one");
            read(&mut ws).await;
            drop(ws);
            assert!(waiting.await.is_err());
            let ended = event(&mut events).await;
            assert_eq!(ended["event"], "live_closed");
            assert_eq!(ended["data"]["session_id"], "one");
            assert_eq!(ended["data"]["code"], "worker_crashed");

            let (answer, _events) = offer(&requests, "two", "v=0");
            let mut ws = accept(&listener).await;
            assert_eq!(read(&mut ws).await["session_id"], "two");
            send(
                &mut ws,
                json!({"type":"result","id":1,"success":true,"result":{}}),
            )
            .await;
            assert!(answer.await.unwrap().is_ok());
        })
        .await;
    }

    #[tokio::test]
    async fn an_offer_without_a_control_socket_is_answered() {
        against("live-absent", async |requests, listener| {
            drop(listener);
            assert!(offer(&requests, "one", "v=0").0.await.is_err());
        })
        .await;
    }

    #[tokio::test]
    async fn an_offer_does_not_wait_for_a_silent_control_socket() {
        against("live-silent", async |requests, _listener| {
            assert!(offer(&requests, "one", "v=0").0.await.is_err());
        })
        .await;
    }

    #[tokio::test]
    async fn a_request_notices_that_the_connection_is_gone() {
        let socket = std::env::temp_dir().join(format!("ca-live-gone-{}.sock", std::process::id()));
        let listener = UnixListener::bind(&socket).unwrap();
        let (link, ws) = tokio::join!(Link::open(&socket), accept(&listener));
        drop(ws);
        let session_id = "one".into();
        let request = LiveRequest::Close { session_id };
        assert!(!link.unwrap().forward(request).await);
        std::fs::remove_file(socket).unwrap();
    }

    #[test]
    fn every_reason_to_close_has_the_same_name_in_both_apis() {
        use ca_api_types::session::CloseCode as C;
        for code in [
            C::PeerClosed,
            C::SessionClosed,
            C::StreamDeleted,
            C::StreamChanged,
            C::WorkerCrashed,
            C::SourceUnreachable,
            C::SourceAuthFailed,
            C::SourceTimeout,
            C::SourceProtocolError,
            C::SourceEnded,
            C::SourceNotLive,
            C::IceFailed,
            C::InvalidSdp,
            C::NoVideoTrack,
            C::VideoCodecUnsupported,
            C::ShuttingDown,
            C::InternalError,
        ] {
            let closed = json!({"type":"closed","code":code,"message":""});
            let event = json!(public("one", closed).unwrap());
            assert_eq!(event["data"]["code"], code.as_str());
        }
    }
}
