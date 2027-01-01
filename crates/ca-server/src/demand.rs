//! Core services replay complete registry snapshots over the local
//! Unix control socket. Only an acknowledged replay replaces the last claims.

use std::path::{Path, PathBuf};
use std::time::Duration;

use ca_api_types::command::StreamPut;
use ca_core::backoff::CrashBackoff;
use ca_core::clock::{Clock as _, SystemClock};
use serde_json::json;
use tokio::sync::watch;

use crate::ctl::Client;

/// A registry that has not loaded yet must never release retained rings.
type Demand = watch::Receiver<Option<Vec<StreamPut>>>;

/// Keep the registry independent of the supervisor wire format.
pub(crate) fn registry(
    store: Option<ca_store::Store>,
    read_only: bool,
    limits: ca_supervisor::Limits,
    sender: watch::Sender<Option<Vec<StreamPut>>>,
) -> Result<ca_registry::Registry, ca_registry::Error> {
    let limits = ca_registry::Limits {
        streams: limits.max_streams,
        prerecord_ms: limits.recordings.max_prerecord_ms,
        url_chars: ca_api_types::limits::MAX_URL_CHARS,
    };
    ca_registry::Registry::open(store, read_only, limits, move |streams| {
        sender.send_replace(Some(streams.into_iter().map(definition).collect()));
    })
}

/// Only the private control channel receives the authenticated URL.
fn definition(stream: ca_registry::Demand) -> StreamPut {
    use ca_api_types::source::{RtspSource, RtspsSource, SourceSpec};
    let source = if stream.address.starts_with("rtsps:") {
        SourceSpec::Rtsps(RtspsSource {
            url: stream.address,
            backchannel: false,
            timeout_ms: 10_000,
            user_agent: None,
            tls: ca_api_types::source::TlsTrust::default(),
        })
    } else {
        SourceSpec::Rtsp(RtspSource {
            url: stream.address,
            backchannel: false,
            timeout_ms: 10_000,
            user_agent: None,
            transport: ca_api_types::source::Transport::default(),
        })
    };
    StreamPut {
        id: 1,
        stream_id: stream.stream_id,
        camera_id: Some(stream.worker_group),
        sources: vec![source],
        // Carried locally until replay splits claims from definitions.
        preload: stream.recording,
        audio: ca_api_types::stream::AudioMode::default(),
        orientation: ca_api_types::stream::Orientation::default(),
        prerecord_ms: stream.prerecord_ms,
    }
}

/// Wait for authoritative demand before consuming a control slot. A dropped
/// registry ends this task without publishing a spurious empty snapshot.
pub(crate) async fn follow(socket: PathBuf, mut demand: Demand) {
    let mut retry = CrashBackoff::new();
    loop {
        let snapshot = demand.borrow_and_update().clone();
        let Some(streams) = snapshot else {
            if demand.changed().await.is_err() {
                return;
            }
            continue;
        };
        let connected = tokio::select! {
            // Finish a submitted snapshot before reading the next registry
            // version. The supervisor fences late commits after a timeout.
            result = replay(&socket, &streams) => result,
            () = SystemClock.sleep(Duration::from_secs(10)) => None,
        };
        if let Some(mut client) = connected {
            tracing::info!(streams = streams.len(), "core demand reconciled");
            retry.reset();
            tokio::select! {
                changed = demand.changed() => {
                    if changed.is_err() { return; }
                    continue;
                }
                _ = client.next() => {}
            }
        }
        // Errors can include a frame supplied by the peer or a stream URL.
        let delay = retry.next_delay();
        tracing::warn!(
            ?delay,
            "core control connection lost or replay failed, retrying"
        );
        tokio::select! {
            changed = demand.changed() => if changed.is_err() { return; },
            () = SystemClock.sleep(delay) => {}
        }
    }
}

/// A control connection, only to a peer that runs as this service.
pub(crate) async fn connect(socket: &Path) -> Option<Client> {
    let stream = tokio::net::UnixStream::connect(socket).await.ok()?;
    if stream.peer_cred().ok()?.uid() != rustix::process::geteuid().as_raw() {
        return None;
    }
    Client::upgrade(stream).await.ok()
}

/// Keep every encoded request within the control frame limit, including the
/// command ID, escaping and array delimiters. Each retry uses a fresh socket.
async fn replay(socket: &Path, mut streams: &[StreamPut]) -> Option<Client> {
    let mut client = connect(socket).await?;
    let mut id = 1_u64;
    loop {
        // Even minimal definitions cannot fill more than a frame at a time.
        // Cap the first candidate to avoid serializing the entire registry.
        let mut count = streams.len().min(256);
        let command = loop {
            let part = streams.get(..count)?;
            let ids: Vec<_> = part
                .iter()
                .filter(|s| s.preload)
                .map(|stream| &stream.stream_id)
                .collect();
            let request = json!({"id":id,"type":"stream/reconcile","stream_ids":ids,
                "registry_snapshot":true,"definitions":part,"more":count < streams.len()});
            if request.to_string().len() <= ca_api_types::limits::MAX_MESSAGE_BYTES {
                break request;
            }
            if count <= 1 {
                tracing::error!("single stream definition exceeds the control frame limit");
                return None;
            }
            count /= 2;
        };
        if !client.call(command).await.ok()?.get("success")?.as_bool()? {
            return None;
        }
        streams = streams.get(count..)?;
        if streams.is_empty() {
            return Some(client);
        }
        id = id.checked_add(1)?;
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
    use serde_json::Value;
    use tokio::net::{UnixListener, UnixStream};
    use tokio_tungstenite::{WebSocketStream, tungstenite::Message};

    use super::*;

    #[test]
    fn registry_definitions_preserve_group_window_and_tls_without_printing_credentials() {
        for protocol in ["rtsp", "rtsps"] {
            let url = format!("{protocol}://reader:sentinel@cam/hidden");
            let put = definition(ca_registry::Demand {
                stream_id: "front.main".into(),
                worker_group: "front.one".into(),
                address: url.clone(),
                recording: true,
                prerecord_ms: 3000,
            });
            assert!(!format!("{put:?}").contains("sentinel"));
            let expected: StreamPut = serde_json::from_value(json!({
                "id":1,"stream_id":"front.main","camera_id":"front.one","preload":true,
                "sources":[{"protocol":protocol,"url":url}],"prerecord_ms":3000
            }))
            .unwrap();
            assert_eq!(put, expected);
        }
    }

    async fn accept(listener: &UnixListener) -> WebSocketStream<UnixStream> {
        let mut ws = tokio_tungstenite::accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        let hello = json!({"type":"hello","api":ca_api_types::API_VERSION});
        ws.send(Message::text(hello.to_string())).await.unwrap();
        ws
    }

    async fn request(ws: &mut WebSocketStream<UnixStream>, id: u64, success: bool) -> Value {
        let frame = ws.next().await.unwrap().unwrap();
        let command: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
        assert_eq!(command["id"], id);
        let result = json!({"type":"result","id":id,"success":success});
        ws.send(Message::text(result.to_string())).await.unwrap();
        command
    }

    #[tokio::test]
    async fn oversized_replay_uses_bounded_frames_and_one_final_commit() {
        let socket = std::env::temp_dir().join(format!("ca-chunks-{}.sock", std::process::id()));
        let listener = UnixListener::bind(&socket).unwrap();
        let streams: Vec<StreamPut> = (0..40)
            .map(|n| {
                serde_json::from_value(json!({
            "id":1,"stream_id":format!("s{n}"),"sources":[{"protocol":"rtsp",
            "url":format!("rtsp://cam/{n}/{}", "a".repeat(2000))}]}))
                .unwrap()
            })
            .collect();
        let server = async {
            let mut ws = accept(&listener).await;
            let mut received = Vec::new();
            for id in 1..=2 {
                let frame = request(&mut ws, id, true).await;
                assert!(frame.to_string().len() <= ca_api_types::limits::MAX_MESSAGE_BYTES);
                assert_eq!(frame["more"], id == 1);
                assert_eq!(frame["registry_snapshot"], true);
                assert_eq!(frame["stream_ids"], json!([]));
                received.extend(
                    serde_json::from_value::<Vec<StreamPut>>(frame["definitions"].clone()).unwrap(),
                );
            }
            assert_eq!(received, streams);
        };
        let (client, ()) = tokio::join!(replay(&socket, &streams), server);
        assert!(client.is_some());
        std::fs::remove_file(socket).unwrap();
    }

    #[tokio::test]
    async fn closing_an_unloaded_registry_does_not_publish_empty_demand() {
        let (registry, rx) = watch::channel(None);
        drop(registry);
        tokio::select! {
            biased;
            () = follow(PathBuf::new(), rx) => {}
            () = std::future::ready(()) => panic!("waited for a control socket without a registry"),
        }
    }

    #[tokio::test]
    async fn rejected_snapshot_never_commits_and_a_new_snapshot_replaces_the_previous_one() {
        let socket = std::env::temp_dir().join(format!("ca-demand-{}.sock", std::process::id()));
        let listener = UnixListener::bind(&socket).unwrap();
        let (registry, rx) = watch::channel(None);
        let source = |name: &str| {
            serde_json::from_value::<StreamPut>(json!({
                "id":100,"stream_id":name,"preload":true,
                "sources":[{"protocol":"rtsp","url":format!("rtsp://cam/{name}")}]
            }))
            .unwrap()
        };
        let test = async {
            registry.send_replace(Some(vec![source("front"), source("rear")]));
            let mut ws = accept(&listener).await;
            let first = request(&mut ws, 1, false).await;
            assert_eq!(first["type"], "stream/reconcile");
            assert_eq!(first["stream_ids"], json!(["front", "rear"]));
            assert_eq!(first["definitions"][1]["stream_id"], "rear");
            assert!(!matches!(ws.next().await, Some(Ok(Message::Text(_)))));
            registry.send_replace(Some(vec![source("rear")]));
            let mut ws = accept(&listener).await;
            let frame = ws.next().await.unwrap().unwrap();
            let second: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
            assert_eq!(second["stream_ids"], json!(["rear"]));
            assert_eq!(second["definitions"].as_array().unwrap().len(), 1);
            registry.send_replace(Some(vec![]));
            // The pending registry update cannot open a second socket until
            // the current snapshot has been acknowledged.
            tokio::select! {
                _ = listener.accept() => panic!("overlapping replay"),
                () = SystemClock.sleep(Duration::from_millis(50)) => {}
            }
            ws.send(Message::text(
                json!({"type":"result","id":1,"success":true}).to_string(),
            ))
            .await
            .unwrap();
            let mut ws = accept(&listener).await;
            assert_eq!(request(&mut ws, 1, true).await["stream_ids"], json!([]));
            drop(registry);
        };
        tokio::select! {
            _ = async { tokio::join!(follow(socket.clone(), rx), test) } => {}
            () = SystemClock.sleep(Duration::from_secs(10)) => panic!("demand replay stalled"),
        }
        std::fs::remove_file(socket).unwrap();
    }
}
