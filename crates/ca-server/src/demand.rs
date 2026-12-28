//! Core services replay complete registry snapshots over the supervisor's
//! Unix control socket. Only an acknowledged replay replaces the last claims.

use std::path::{Path, PathBuf};
use std::time::Duration;

use ca_api_types::command::{Command, StreamPut};
use ca_core::backoff::CrashBackoff;
use ca_core::clock::{Clock as _, SystemClock};
use serde_json::json;
use tokio::sync::watch;

use crate::ctl::Client;

/// A registry that has not loaded yet must never release retained rings.
type Demand = watch::Receiver<Option<Vec<StreamPut>>>;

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
            biased;
            changed = demand.changed() => {
                if changed.is_err() { return; }
                continue;
            }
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

/// Fresh command IDs belong to this socket. Suppress independent preloads
/// so a partial replay cannot activate a new stream before the commit.
async fn replay(socket: &Path, streams: &[StreamPut]) -> Option<Client> {
    let mut client = Client::connect(socket).await.ok()?;
    let mut ids = Vec::with_capacity(streams.len());
    for stream in streams {
        let mut put = stream.clone();
        put.preload = false;
        let mut command = serde_json::to_value(Command::StreamPut(put)).ok()?;
        command.as_object_mut()?.remove("id");
        if !client.call(command).await.ok()?.get("success")?.as_bool()? {
            return None;
        }
        ids.push(&stream.stream_id);
    }
    let commit = json!({"type":"stream/reconcile","stream_ids":ids});
    client
        .call(commit)
        .await
        .ok()?
        .get("success")?
        .as_bool()?
        .then_some(client)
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
    async fn rejected_put_never_commits_and_a_new_snapshot_replaces_the_previous_one() {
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
            let first = request(&mut ws, 1, true).await;
            assert_eq!(first["preload"], false);
            assert_eq!(first["stream_id"], "front");
            assert_eq!(request(&mut ws, 2, false).await["stream_id"], "rear");
            assert!(!matches!(ws.next().await, Some(Ok(Message::Text(_)))));
            registry.send_replace(Some(vec![source("rear")]));
            let mut ws = accept(&listener).await;
            assert_eq!(request(&mut ws, 1, true).await["stream_id"], "rear");
            assert_eq!(
                request(&mut ws, 2, true).await,
                json!({"id":2,"type":"stream/reconcile","stream_ids":["rear"]})
            );
            // A pong proves the client has consumed the commit response and
            // is listening on the established connection before the change.
            ws.send(Message::Ping(b"ready".to_vec().into()))
                .await
                .unwrap();
            assert_eq!(
                ws.next().await.unwrap().unwrap(),
                Message::Pong(b"ready".to_vec().into())
            );
            registry.send_replace(Some(vec![]));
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
