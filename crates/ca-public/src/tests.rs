use super::*;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message as Frame};

type Client = WebSocketStream<TcpStream>;

fn services(identity: Option<Owner>) -> Services {
    let limits = ca_registry::Limits {
        streams: 16,
        prerecord_ms: 10000,
        url_chars: 2048,
    };
    Services {
        identity,
        info: ServerInfo::load(None).unwrap(),
        registry: Arc::new(Mutex::new(
            Registry::open(None, false, limits, |_| {}).unwrap(),
        )),
    }
}

async fn connect(s: Services) -> Client {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    spawn_named("test.public", accept(listener, s));
    upgrade(addr).await.unwrap()
}

async fn upgrade(
    addr: std::net::SocketAddr,
) -> Result<Client, tokio_tungstenite::tungstenite::Error> {
    let stream = TcpStream::connect(addr).await?;
    let (ws, _) = client_async(format!("ws://{addr}/ws"), stream).await?;
    Ok(ws)
}

#[tokio::test]
async fn upgraded_connections_hold_all_64_permits_until_disconnect() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    spawn_named("test.public", accept(listener, services(None)));
    let mut clients = Vec::new();
    for _ in 0..64 {
        let mut ws = upgrade(addr).await.unwrap();
        assert_eq!(read(&mut ws).await["schema_version"], 1);
        clients.push(ws);
    }

    // The app watchdog must still reach the core loop at WebSocket capacity.
    timeout(Duration::from_secs(3), async {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut probe = TcpStream::connect(addr).await.unwrap();
        probe
            .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut response = String::new();
        probe.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
    })
    .await
    .expect("health probe timed out");

    let refused = timeout(Duration::from_secs(3), upgrade(addr))
        .await
        .unwrap();
    assert!(
        matches!(refused, Err(tokio_tungstenite::tungstenite::Error::Http(response)) if response.status() == StatusCode::TOO_MANY_REQUESTS)
    );
    drop(clients.pop().unwrap());

    // The peer observes the disconnect asynchronously. Bound the wait for
    // admission without assuming a particular ordering of accept and EOF.
    let mut replacement = timeout(Duration::from_secs(3), async {
        loop {
            if let Ok(ws) = upgrade(addr).await {
                break ws;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("disconnect did not release a permit");
    assert_eq!(read(&mut replacement).await["schema_version"], 1);
    for client in &mut clients {
        assert_eq!(
            call(client, "server/info", json!({})).await["result"]["schema_version"],
            1
        );
    }
}

async fn read(ws: &mut Client) -> Value {
    let frame = timeout(Duration::from_secs(3), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = frame.into_text().unwrap();
    assert!(!text.contains("sentinel"));
    serde_json::from_str(&text).unwrap()
}

async fn call(ws: &mut Client, command: &str, args: Value) -> Value {
    let request = json!({"command":command,"message_id":"7","args":args});
    ws.send(Frame::text(request.to_string())).await.unwrap();
    let reply = read(ws).await;
    assert_eq!(reply["message_id"], "7", "{reply}");
    assert_ne!(
        reply.get("error_code").is_some(),
        reply.get("result").is_some()
    );
    reply
}

#[tokio::test]
async fn anonymous_clients_only_get_server_info() {
    let mut ws = connect(services(None)).await;
    let info = read(&mut ws).await;
    assert_eq!(info["server_id"].as_str().unwrap().len(), 32);
    assert_eq!(info["schema_version"], 1);
    assert_eq!(info["min_supported_schema_version"], 1);
    assert_eq!(info["server_version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(
        call(&mut ws, "server/info", json!({})).await["result"],
        info
    );
    for command in ["cameras/list", "subscribe_events", "logs/get"] {
        assert_eq!(
            call(&mut ws, command, json!({})).await["error_code"],
            "unauthorized"
        );
    }
    for command in ["sentinel", "stream/put"] {
        assert_eq!(
            call(&mut ws, command, json!({})).await["error_code"],
            "invalid_request"
        );
    }
    ws.send(Frame::text("{")).await.unwrap();
    assert_eq!(read(&mut ws).await["error_code"], "invalid_request");
}

#[tokio::test]
async fn commands_reply_once_then_publish_only_to_subscribers() {
    let s = services(Some(Owner::Local));
    let mut other = connect(Services {
        identity: Some(Owner::HomeAssistant),
        ..s.clone()
    })
    .await;
    let mut ws = connect(s).await;
    read(&mut ws).await;
    read(&mut other).await;
    assert_eq!(
        call(&mut ws, "subscribe_events", json!({})).await["result"],
        json!({})
    );
    let recording = json!({"mode":"off","streams":["main"],"pre_roll":0});
    let mut camera = json!({"name":"front","source":"rtsp","streams":{"main":"rtsp://reader:sentinel@cam/front"},"recording":recording,"enabled":true,"external_ids":{}});
    let added = call(&mut ws, "cameras/add", json!({"camera":camera})).await;
    let record = &added["result"];
    assert_eq!(record["name"], "front", "{added}");
    assert_eq!(record["owner"], "local");
    let id = &record["id"];
    assert_eq!(
        read(&mut ws).await,
        json!({"event":"camera_added","data":{"id":id}})
    );
    assert_eq!(
        call(&mut other, "cameras/list", json!({})).await["result"],
        json!([record])
    );
    assert_eq!(
        &call(&mut other, "cameras/get", json!({"id":id})).await["result"],
        record
    );
    assert_eq!(
        call(&mut other, "cameras/remove", json!({"id":id})).await["error_code"],
        "forbidden"
    );
    camera["name"] = json!("door");
    assert_eq!(
        call(&mut ws, "cameras/update", json!({"id":id,"camera":camera})).await["result"]["name"],
        "door"
    );
    assert_eq!(read(&mut ws).await["event"], "camera_updated");
    for args in [
        json!({"id":id,"recording":recording}),
        json!({"id":id,"clear_credentials":"yes"}),
    ] {
        assert_eq!(
            call(&mut ws, "cameras/update", args).await["result"],
            json!({})
        );
        assert_eq!(read(&mut ws).await["event"], "camera_updated");
    }
    assert_eq!(
        call(&mut ws, "cameras/remove", json!({"id":id})).await["result"],
        json!({})
    );
    assert_eq!(
        read(&mut ws).await,
        json!({"event":"camera_removed","data":{"id":id}})
    );
    assert_eq!(
        call(&mut ws, "cameras/get", json!({"id":id})).await["error_code"],
        "not_found"
    );
    assert!(call(&mut ws, "logs/get", json!({})).await["result"].is_array());
}

#[test]
fn log_buffer_limits_and_redacts_dynamic_text_and_fields() {
    use tracing_subscriber::layer::SubscriberExt;
    Logs::enable();
    let (mut reader, writer) = std::os::unix::net::UnixStream::pair().unwrap();
    let operator = tracing_subscriber::fmt::layer()
        .json()
        .with_writer(Arc::new(writer));
    tracing::subscriber::with_default(tracing_subscriber::registry().with(Logs), || {
        for _ in 0..300 {
            tracing::info!(password = "sentinel", "rtsp://reader:sentinel@cam/");
        }
        tracing::warn!(
            camera_id = "0123456789abcdef0123456789abcdef",
            "camera registry changed"
        );
    });
    tracing::subscriber::with_default(
        tracing_subscriber::registry().with(Logs).with(operator),
        || {
            warn_accept_error(&std::io::Error::other("sentinel"));
        },
    );
    let entry: Value = serde_json::from_reader(&mut reader).unwrap();
    assert_eq!(entry["fields"]["error"], "sentinel");
    let lines = Logs::recent();
    assert_eq!(lines.len(), 256);
    assert!(!serde_json::to_string(&lines).unwrap().contains("sentinel"));
    assert_eq!(lines[254].message, "camera registry changed");
    assert!(lines[254].camera_id.is_some());
    assert_eq!(lines[255].message, "public API accept failed, retrying");
}

#[tokio::test]
async fn matter_node_ids_round_trip_as_decimal_strings_only() {
    let mut ws = connect(services(Some(Owner::Local))).await;
    read(&mut ws).await;
    let mut camera = json!({"name":"entry","source":"matter","streams":{},
        "recording":{"mode":"off","streams":["main"],"pre_roll":0},"enabled":true,"external_ids":{}});
    for invalid in [
        json!(9007199254740993_u64),
        json!("18446744073709551616"),
        json!("1\n"),
        json!("18446744073709551615\n"),
        json!("+1"),
        json!("01"),
        json!("0"),
        json!(""),
    ] {
        camera["streams"]["node_id"] = invalid;
        assert_eq!(
            call(&mut ws, "cameras/add", json!({"camera":camera})).await["error_code"],
            "invalid_request"
        );
    }
    for node in ["1", "9007199254740993", "18446744073709551615"] {
        camera["streams"]["node_id"] = json!(node);
        let added = call(&mut ws, "cameras/add", json!({"camera":camera})).await;
        assert_eq!(added["result"]["streams"]["node_id"], node, "{added}");
        let id = &added["result"]["id"];
        let fetched = call(&mut ws, "cameras/get", json!({"id":id})).await;
        camera["streams"] = fetched["result"]["streams"].clone();
        let updated = call(&mut ws, "cameras/update", json!({"id":id,"camera":camera})).await;
        assert_eq!(updated["result"]["streams"]["node_id"], node);
    }
}

#[tokio::test]
async fn rfc6455_5_5_1_client_close_receives_the_close_response() {
    use tokio_tungstenite::tungstenite::protocol::{CloseFrame, frame::coding::CloseCode};

    for close in [
        None,
        Some(CloseFrame {
            code: CloseCode::Normal,
            reason: "finished".into(),
        }),
    ] {
        let mut ws = connect(services(None)).await;
        read(&mut ws).await;
        ws.send(Frame::Close(close.clone())).await.unwrap();
        let response = timeout(Duration::from_secs(3), ws.next())
            .await
            .expect("close response timed out")
            .expect("closed without a response")
            .expect("close handshake failed");
        assert_eq!(response, Frame::Close(close));
    }
}
