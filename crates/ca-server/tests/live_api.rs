//! Live view through the public API of a real server with the fake RTSP
//! camera: `live/offer` gets an answer and the picture arrives, the ICE
//! servers of the offer are asked, and no session outlives its connection
//! or its camera.
//! Needs the `source-rtsp` and `output-webrtc` features (the defaults).

#![cfg(all(feature = "source-rtsp", feature = "output-webrtc"))]
#![allow(
    clippy::missing_docs_in_private_items,
    clippy::arithmetic_side_effects,
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test code; the helpers outside #[test] functions panic on harness failures"
)]

mod common;

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use ca_core::clock::{Clock as _, SystemClock};
use ca_testing::load::control::Control;
use ca_testing::viewer::{Outgoing, Viewer};
use ca_testing::{CameraConfig, FakeCamera};
use common::{Daemon, SocketDir, json as parse, socket_dir};
use futures_util::{SinkExt as _, StreamExt as _};
use serde_json::{Value, json};
use tokio::net::{TcpStream, UdpSocket};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest as _};

type Client = WebSocketStream<TcpStream>;

/// How long one step of a test may take before it fails.
const STEP: Duration = Duration::from_secs(20);

async fn within<T>(limit: Duration, what: &str, future: impl Future<Output = T>) -> T {
    tokio::select! {
        out = future => out,
        () = SystemClock.sleep(limit) => panic!("{what}: nothing within {limit:?}"),
    }
}

/// A ready server, its public address and its control connection.
async fn server(test: &str) -> (Daemon, String, Control, SocketDir) {
    let dir = socket_dir(test);
    let socket = dir.join("control.sock");
    let mut daemon = Daemon::start(
        &[
            "--socket",
            socket.to_str().unwrap(),
            "--api-listen",
            "127.0.0.1:0",
            "--ingress-peer",
            "127.0.0.1",
            "--ingress-origin",
            "https://ha.example",
            "--webrtc-udp-listen",
            "127.0.0.1:0",
            "--webrtc-tcp-listen",
            "off",
        ],
        &[],
    );
    let address = parse(&daemon.first("public API listening"))["address"]
        .as_str()
        .unwrap()
        .to_owned();
    daemon.first("supervisor ready");
    let (control, _hello) = Control::connect(&socket).await.expect("the control socket");
    (daemon, address, control, dir)
}

async fn login(address: &str) -> Client {
    let mut upgrade = format!("ws://{address}/ws").into_client_request().unwrap();
    for (name, value) in [
        ("origin", "https://ha.example"),
        ("x-remote-user-id", "test-user"),
    ] {
        upgrade.headers_mut().insert(name, value.parse().unwrap());
    }
    let stream = TcpStream::connect(address).await.unwrap();
    let (mut ws, _) = tokio_tungstenite::client_async(upgrade, stream)
        .await
        .unwrap();
    read(&mut ws).await;
    assert_eq!(
        call(&mut ws, "auth/login", json!({})).await["result"],
        json!({})
    );
    ws
}

async fn read(ws: &mut Client) -> Value {
    let frame = within(STEP, "a frame", ws.next()).await.unwrap().unwrap();
    parse(frame.to_text().unwrap())
}

/// The reply to a command that no event may come before.
async fn call(ws: &mut Client, command: &str, args: Value) -> Value {
    send(ws, command, args).await;
    let reply = read(ws).await;
    assert_eq!(reply["message_id"], "1", "{reply}");
    reply
}

async fn send(ws: &mut Client, command: &str, args: Value) {
    let request = json!({"message_id":"1","command":command,"args":args});
    ws.send(Message::text(request.to_string())).await.unwrap();
}

/// Adds a camera that records nothing, so only viewers connect it.
async fn add(ws: &mut Client, url: &str) -> Value {
    let camera = json!({"name":"front","source":"rtsp","streams":{"main":url},
        "recording":{"mode":"off","streams":["main"],"pre_roll":0},"enabled":true,"external_ids":{}});
    let added = call(ws, "cameras/add", json!({"camera":camera})).await;
    added["result"]["id"].clone()
}

/// Opens a session. Retries while the new camera is on its way to the
/// supervisor.
async fn offer(ws: &mut Client, args: &Value) -> Value {
    within(STEP, "an accepted offer", async {
        loop {
            let reply = call(ws, "live/offer", args.clone()).await;
            if let Some(result) = reply.get("result") {
                return result["session_id"].clone();
            }
            assert_eq!(reply["error_code"], "stream_unavailable", "{reply}");
            SystemClock.sleep(Duration::from_millis(50)).await;
        }
    })
    .await
}

async fn sessions(control: &Control) -> Vec<Value> {
    let list = control.command(json!({"type":"session/list"})).await;
    list.expect("session/list").1["sessions"]
        .as_array()
        .unwrap()
        .clone()
}

/// Waits well below the 10 s that an orphaned session may live on.
async fn no_sessions(control: &Control) {
    within(Duration::from_secs(4), "the end of every session", async {
        while !sessions(control).await.is_empty() {
            SystemClock.sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
}

async fn camera() -> FakeCamera {
    FakeCamera::start(CameraConfig::default(), Arc::new(SystemClock))
        .await
        .expect("camera binds")
}

async fn send_all(socket: &UdpSocket, out: &mut Vec<Outgoing>) {
    for datagram in out.drain(..) {
        socket
            .send_to(&datagram.payload, datagram.destination)
            .await
            .expect("viewer send");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rfc8838_a_viewer_plays_a_camera_until_its_connection_closes() {
    let (daemon, address, control, _dir) = server("live-api-play").await;
    let camera = camera().await;
    let mut ws = login(&address).await;
    let id = add(&mut ws, &camera.url()).await;

    ca_webrtc::install_crypto_provider();
    let stun = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let local = socket.local_addr().unwrap();
    let mut viewer = Viewer::new(local, SystemClock.now()).expect("a viewer");
    let servers = json!([{"urls":[format!("stun:{}", stun.local_addr().unwrap())]}]);
    let args = json!({"camera_id":id,"sdp":viewer.offer(),"ice_servers":servers});
    let session = offer(&mut ws, &args).await;
    let mut buf = vec![0_u8; 2000];
    within(
        STEP,
        "a question to the STUN server",
        stun.recv_from(&mut buf),
    )
    .await
    .unwrap();

    let candidate = format!(
        "candidate:1 1 udp 2130706431 {} {} typ host",
        local.ip(),
        local.port()
    );
    let args = json!({"session_id":session,"candidate":candidate,"sdp_mid":"0"});
    send(&mut ws, "live/candidate", args).await;
    let (mut out, mut accepted, mut answered) = (Vec::new(), false, false);
    within(STEP, "the picture", async {
        while !accepted || viewer.packets().len() < 40 || viewer.keyframe_starts() == 0 {
            let wait = viewer
                .next_timeout()
                .map_or(Duration::from_millis(20), |at| {
                    at.saturating_duration_since(SystemClock.now())
                });
            tokio::select! {
                frame = ws.next() => {
                    let frame = parse(frame.unwrap().unwrap().to_text().unwrap());
                    if frame.get("message_id").is_some() {
                        assert_eq!(frame["result"], json!({}), "{frame}");
                        accepted = true;
                        continue;
                    }
                    let data = &frame["data"];
                    assert_eq!(data["session_id"], session);
                    match frame["event"].as_str().unwrap() {
                        "live_answer" => {
                            viewer.accept_answer(data["sdp"].as_str().unwrap(), &mut out).unwrap();
                            answered = true;
                        }
                        "live_candidate" => {
                            assert!(answered, "a candidate before the answer");
                            viewer.add_remote_candidate(data["candidate"].as_str().unwrap(), &mut out);
                        }
                        other => panic!("{other}: {frame}"),
                    }
                }
                received = socket.recv_from(&mut buf) => {
                    let (len, source) = received.unwrap();
                    viewer.receive(SystemClock.now(), source, &buf[..len], &mut out);
                }
                () = SystemClock.sleep(wait) => viewer.timeout(SystemClock.now(), &mut out),
            }
            send_all(&socket, &mut out).await;
        }
    })
    .await;

    // Another connection cannot end it. Its own connection does by closing.
    let mut other = login(&address).await;
    let refused = call(&mut other, "live/close", json!({"session_id":session})).await;
    assert_eq!(refused["error_code"], "not_found");
    let open = sessions(&control).await;
    assert_eq!(open.len(), 1);
    assert_eq!(open[0]["session_id"], session);
    drop(ws);
    no_sessions(&control).await;
    assert_eq!(daemon.terminate().0, Some(0));
    camera.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_ends_with_its_close_command_its_camera_or_a_dead_source() {
    let (daemon, address, control, _dir) = server("live-api-end").await;
    let camera = camera().await;
    let mut ws = login(&address).await;
    let id = add(&mut ws, &camera.url()).await;
    ca_webrtc::install_crypto_provider();
    let viewer = Viewer::new("127.0.0.1:9".parse().unwrap(), SystemClock.now()).unwrap();
    let args = json!({"camera_id":id,"sdp":viewer.offer()});

    let session = offer(&mut ws, &args).await;
    while read(&mut ws).await["event"] != "live_answer" {}
    send(&mut ws, "live/close", json!({"session_id":session})).await;
    while read(&mut ws).await.get("message_id").is_none() {}
    no_sessions(&control).await;

    let session = offer(&mut ws, &args).await;
    while read(&mut ws).await["event"] != "live_answer" {}
    send(&mut ws, "cameras/remove", json!({"id":id})).await;
    let ended = loop {
        let frame = read(&mut ws).await;
        if frame["event"] == "live_closed" {
            break frame;
        }
    };
    assert_eq!(ended["data"]["session_id"], session);
    assert_eq!(ended["data"]["code"], "stream_deleted");

    // A port that nothing listens on.
    let unused = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!(
        "rtsp://reader:sentinel@{}/front",
        unused.local_addr().unwrap()
    );
    drop(unused);
    let id = add(&mut ws, &url).await;
    let session = offer(&mut ws, &json!({"camera_id":id,"sdp":viewer.offer()})).await;
    let ended = read(&mut ws).await;
    assert_eq!(ended["event"], "live_closed", "{ended}");
    assert_eq!(ended["data"]["session_id"], session);
    assert_eq!(ended["data"]["code"], "source_unreachable");
    assert!(!ended.to_string().contains("sentinel"));
    no_sessions(&control).await;
    drop(ws);
    assert_eq!(daemon.terminate().0, Some(0));
    camera.stop().await;
}
