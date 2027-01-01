use super::*;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message as Frame};

type Client = WebSocketStream<TcpStream>;

fn services(identity: Option<Owner>) -> Services {
    let mut s = stored(None, false, None);
    s.identity = identity.map(|actor| Principal { actor, token: None });
    s
}

fn stored(
    store: Option<ca_store::Store>,
    read_only: bool,
    ingress: Option<std::net::IpAddr>,
) -> Services {
    let limits = ca_registry::Limits {
        streams: 16,
        prerecord_ms: 10000,
        url_chars: 2048,
    };
    let mut registry = Registry::open(store, read_only, limits, |_| {}).unwrap();
    let auth = Auth::load(&mut registry, ingress).ok().unwrap();
    Services {
        identity: None,
        auth: Arc::new(auth),
        health: Health::default(),
        live: Live::channel().0,
        ingress: false,
        ingress_origin: None,
        info: ServerInfo::load(None).unwrap(),
        registry: Arc::new(Mutex::new(registry)),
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
            call(client, "server/info", json!({})).await["error_code"],
            "unauthorized"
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
    for command in [
        "server/info",
        "cameras/list",
        "subscribe_events",
        "health/get",
        "logs/get",
        "logs/set_level",
        "live/offer",
        "live/candidate",
        "live/close",
        "auth/tokens_list",
        "auth/login",
    ] {
        let mut client = connect(services(None)).await;
        read(&mut client).await;
        assert_eq!(
            call(
                &mut client,
                command,
                match command {
                    "logs/set_level" => json!({"level":"debug"}),
                    "live/offer" => json!({"camera_id":"front","sdp":"v=0"}),
                    "live/candidate" => json!({"session_id":"front","candidate":""}),
                    "live/close" => json!({"session_id":"front"}),
                    _ => json!({}),
                }
            )
            .await["error_code"],
            "unauthorized"
        );
    }
    for command in ["sentinel", "stream/put"] {
        let mut client = connect(services(None)).await;
        read(&mut client).await;
        assert_eq!(
            call(&mut client, command, json!({})).await["error_code"],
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
        identity: Some(Principal {
            actor: Owner::HomeAssistant,
            token: None,
        }),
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
        let _camera = tracing::info_span!(
            "camera",
            camera_id = "0123456789abcdef0123456789abcdef",
            password = "sentinel"
        )
        .entered();
        tracing::warn!("camera registry changed");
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

async fn listen(s: Services) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    spawn_named("test.auth", accept(listener, s));
    addr
}

async fn request(addr: std::net::SocketAddr, path: &str, headers: &str, body: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let method = if body.is_empty() { "GET" } else { "POST" };
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n{headers}Content-Type: application/x-www-form-urlencoded\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    let mut response = String::new();
    timeout(Duration::from_secs(8), stream.read_to_string(&mut response))
        .await
        .unwrap()
        .unwrap();
    response
}

async fn signed_in(s: Services, credentials: Value) -> Client {
    let mut ws = connect(s).await;
    read(&mut ws).await;
    assert_eq!(
        call(&mut ws, "auth/login", credentials).await["result"],
        json!({})
    );
    ws
}

#[tokio::test]
async fn setup_password_token_restart_and_revocation() {
    use std::os::unix::fs::DirBuilderExt;
    let dir = std::env::temp_dir().join(ServerInfo::load(None).unwrap().server_id);
    std::fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
    let open = |read_only| stored(Some(ca_store::Store::open(&dir).unwrap()), read_only, None);
    let s = open(false);
    let addr = listen(s.clone()).await;
    let page = request(addr, "/setup", "", "").await;
    assert!(page.starts_with("HTTP/1.1 200"));
    assert!(page.lines().any(|line| {
        line.to_ascii_lowercase()
            .starts_with("content-security-policy:")
            && line.contains("frame-ancestors 'self'")
    }));
    assert!(page.contains("12 to 1024 UTF-8 bytes"));
    assert!(!page.contains("minlength"));
    let nonce = page
        .split("name=\"nonce\" value=\"")
        .nth(1)
        .unwrap()
        .split('"')
        .next()
        .unwrap();
    assert!(
        request(addr, "/setup", "", "nonce=invalid")
            .await
            .starts_with("HTTP/1.1 403")
    );
    let short = format!("username=admin&password=短短短&nonce={nonce}");
    assert!(
        request(addr, "/setup", "", &short)
            .await
            .starts_with("HTTP/1.1 400")
    );
    let form = format!("username=admin&password=短短短短&nonce={nonce}");
    assert!(
        request(addr, "/setup", "", &form)
            .await
            .starts_with("HTTP/1.1 201")
    );
    assert!(
        request(addr, "/setup", "", &form)
            .await
            .starts_with("HTTP/1.1 404")
    );
    assert!(
        request(addr, "/setup", "", "")
            .await
            .starts_with("HTTP/1.1 404")
    );
    let mut wrong = connect(s.clone()).await;
    read(&mut wrong).await;
    assert_eq!(
        call(
            &mut wrong,
            "auth/login",
            json!({"username":"admin","password":"wrong"})
        )
        .await["error_code"],
        "unauthorized"
    );
    let login = json!({"username":"admin","password":"短短短短"});
    // A concurrent password check must wait for the sole Argon2 slot.
    let permit = s.auth.passwords.acquire().await.unwrap();
    let pending = signed_in(s.clone(), login.clone());
    tokio::pin!(pending);
    assert!(
        timeout(Duration::from_millis(100), &mut pending)
            .await
            .is_err()
    );
    drop(permit);
    let mut user = pending.await;
    let created = call(
        &mut user,
        "auth/token_create",
        json!({"name":"integration","home_assistant":true}),
    )
    .await;
    let token = created["result"]["token"].as_str().unwrap();
    let id = &created["result"]["id"];
    let list = call(&mut user, "auth/tokens_list", json!({})).await;
    assert_eq!(
        list["result"],
        json!([{"id":id,"name":"integration","home_assistant":true}])
    );
    let config = std::fs::read_to_string(dir.join("config.json")).unwrap();
    assert!(config.contains("$argon2id$"));
    for file in ["config.json", "secrets.json"] {
        let text = std::fs::read_to_string(dir.join(file)).unwrap();
        assert!(!text.contains("短短短短") && !text.contains(token));
    }
    let bearer = format!("Authorization: Bearer {token}\r\n");
    assert!(
        request(addr, "/v0/metrics", &bearer, "")
            .await
            .starts_with("HTTP/1.1 503")
    );
    s.health.publish(vec![], Some("example 1\n".into()));
    let scrape = request(addr, "/v0/metrics", &bearer, "").await;
    assert!(scrape.starts_with("HTTP/1.1 200") && scrape.ends_with("example 1\n"));
    assert!(scrape.contains("text/plain; version=0.0.4"));
    assert!(
        request(addr, "/", &bearer, "")
            .await
            .starts_with("HTTP/1.1 404")
    );
    for second in [&bearer[..], "Authorization: Bearer wrong\r\n"] {
        let duplicate = format!("{bearer}{second}");
        assert!(
            request(addr, "/", &duplicate, "")
                .await
                .starts_with("HTTP/1.1 401")
        );
    }
    let mixed = format!("Authorization: bEaReR   {token}\r\n");
    assert!(
        request(addr, "/", &mixed, "")
            .await
            .starts_with("HTTP/1.1 404")
    );
    for headers in [
        "",
        "Authorization: Basic abc\r\n",
        "Authorization: Bearer wrong\r\n",
    ] {
        let denied = request(addr, "/", headers, "").await;
        assert!(denied.starts_with("HTTP/1.1 401"));
        assert!(
            denied
                .to_ascii_lowercase()
                .contains("www-authenticate: bearer\r\n")
        );
    }
    let saved = open(true);
    let mut client = signed_in(saved.clone(), json!({"token":token})).await;
    assert_eq!(
        call(&mut client, "auth/token_create", json!({"name":"another"})).await["error_code"],
        "read_only"
    );
    let mut user = signed_in(saved, login.clone()).await;
    assert_eq!(
        call(&mut user, "auth/token_revoke", json!({"id":id})).await["error_code"],
        "read_only"
    );
    let live = open(false);
    let mut user = signed_in(live.clone(), login).await;
    // Successful password login above counts across sockets. Once the
    // remaining four slots are used, reject before waiting for Argon2.
    let local = "127.0.0.1".parse().unwrap();
    for _ in 0..4 {
        assert!(live.auth.admit_password(local));
    }
    let busy = live.auth.passwords.acquire().await.unwrap();
    let mut limited = connect(live.clone()).await;
    read(&mut limited).await;
    let args = json!({"username":"admin","password":"短短短短"});
    let denied = timeout(
        Duration::from_secs(2),
        call(&mut limited, "auth/login", args),
    )
    .await
    .unwrap();
    assert_eq!(denied["error_code"], "unauthorized");
    let mut client = signed_in(live.clone(), json!({"token":token})).await;
    drop(busy);
    // Preview tokens are administrators, including integration tokens.
    let other = call(&mut client, "auth/token_create", json!({"name":"other"})).await;
    let other_id = other["result"]["id"].as_str().unwrap();
    assert_eq!(
        call(&mut client, "auth/token_revoke", json!({"id":other_id})).await["result"],
        json!({})
    );
    let camera = json!({"name":"front","source":"rtsp","streams":{"main":"rtsp://reader:sentinel@cam/front"},"recording":{"mode":"off","streams":["main"],"pre_roll":0},"enabled":true,"external_ids":{}});
    assert_eq!(
        call(&mut client, "cameras/add", json!({"camera":camera})).await["result"]["owner"],
        "home_assistant"
    );
    assert_eq!(
        call(&mut user, "auth/token_revoke", json!({"id":id})).await["result"],
        json!({})
    );
    assert!(matches!(
        timeout(Duration::from_secs(2), client.next())
            .await
            .unwrap(),
        Some(Ok(Frame::Close(_)))
    ));
    let addr = listen(live).await;
    assert!(
        request(addr, "/v0/metrics", &bearer, "")
            .await
            .starts_with("HTTP/1.1 401")
    );
    assert!(
        request(addr, "/", &bearer, "")
            .await
            .starts_with("HTTP/1.1 401")
    );
    let mut expired = connect(open(false)).await;
    read(&mut expired).await;
    assert_eq!(
        call(&mut expired, "auth/login", json!({"token":token})).await["error_code"],
        "unauthorized"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn ingress_requires_the_actual_configured_peer_and_user() {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    for (peer, header, ok) in [
        (None, true, false),
        (Some("192.0.2.1"), true, false),
        (Some("127.0.0.1"), false, false),
        (Some("127.0.0.1"), true, true),
    ] {
        let mut s = stored(None, false, peer.map(|s| s.parse().unwrap()));
        s.ingress_origin =
            Some(IngressOrigin::try_from("https://ha.example:8123".to_owned()).unwrap());
        if ok {
            let local = "127.0.0.1".parse().unwrap();
            for _ in 0..15 {
                assert!(s.auth.admit_password(local));
            }
            assert!(!s.auth.admit_password(local));
        }
        let addr = listen(s).await;
        let mut upgrade = format!("ws://{addr}/ws").into_client_request().unwrap();
        upgrade
            .headers_mut()
            .insert("x-forwarded-for", "192.0.2.1".parse().unwrap());
        upgrade
            .headers_mut()
            .insert("origin", "https://ha.example:8123".parse().unwrap());
        if header {
            upgrade
                .headers_mut()
                .insert("x-remote-user-id", "test-user".parse().unwrap());
        }
        let (mut ws, _) = client_async(upgrade, TcpStream::connect(addr).await.unwrap())
            .await
            .unwrap();
        read(&mut ws).await;
        let reply = call(&mut ws, "auth/login", json!({})).await;
        assert_eq!(reply.get("result").is_some(), ok);
        if ok {
            assert_eq!(
                call(&mut ws, "auth/token_create", json!({"name":"new"})).await["error_code"],
                "read_only"
            );
        }
        let headers = if header {
            "X-Remote-User-Id: test-user\r\nX-Forwarded-For: 192.0.2.1\r\n"
        } else {
            ""
        };
        assert!(
            request(addr, "/v0/metrics", headers, "")
                .await
                .starts_with("HTTP/1.1 401")
        );
        let response = request(addr, "/", headers, "").await;
        assert!(response.starts_with(if ok { "HTTP/1.1 404" } else { "HTTP/1.1 401" }));
        assert!(
            request(addr, "/setup", headers, "")
                .await
                .starts_with("HTTP/1.1 403")
        );
    }
}

#[tokio::test]
async fn rfc2104_media_links_are_limited_to_the_exact_path_and_expiry() {
    use ca_core::clock::{Clock, SystemClock};
    use std::os::unix::fs::DirBuilderExt;
    let dir = std::env::temp_dir().join(ServerInfo::load(None).unwrap().server_id);
    std::fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
    let open = || stored(Some(ca_store::Store::open(&dir).unwrap()), false, None);
    let s = open();
    let key = s.auth.media.as_ref().unwrap();
    let now = SystemClock
        .wall_now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let url = key.link("/media/front", now).unwrap();
    let (path, query) = url.split_once('?').unwrap();
    assert!(key.verify(path, query, now + 59));
    assert!(!key.verify(path, query, now + 60));
    assert!(!key.verify("/media/back", query, now));
    assert!(!key.verify(
        path,
        &query.replace(&(now + 60).to_string(), &(now + 59).to_string()),
        now
    ));
    for invalid in [
        "/setup",
        "/media/../setup",
        "/media/%2e%2e/setup",
        "/media/front door",
        r"/media/front\door",
        "/media/front?x",
        "/media/front#part",
    ] {
        assert!(key.link(invalid, now).is_none(), "{invalid}");
    }
    assert!(key.link("/media/front%20door", now).is_some());
    assert!(key.link("/media/front", u64::MAX).is_none());
    assert!(!key.verify(path, query, now - 1));
    assert!(!key.verify(path, &format!("{query}&expires={now}"), now));
    let addr = listen(open()).await;
    assert!(
        request(addr, &url, "", "")
            .await
            .starts_with("HTTP/1.1 404")
    );
    for invalid in [
        path.to_string(),
        format!("{url}0"),
        key.link(path, now - 120).unwrap(),
        url.replace("front", "back"),
    ] {
        assert!(
            request(addr, &invalid, "", "")
                .await
                .starts_with("HTTP/1.1 401")
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn ping_does_not_extend_login_deadline_and_signed_in_sessions_survive() {
    let mut idle = connect(services(None)).await;
    read(&mut idle).await;
    let mut admin = connect(services(Some(Owner::Local))).await;
    read(&mut admin).await;
    tokio::time::pause();
    tokio::time::advance(LOGIN_TIMEOUT / 2).await;
    tokio::time::resume();
    idle.send(Frame::Ping(Default::default())).await.unwrap();
    assert!(matches!(idle.next().await, Some(Ok(Frame::Pong(_)))));
    tokio::time::pause();
    tokio::time::advance(LOGIN_TIMEOUT / 2 + Duration::from_secs(1)).await;
    tokio::time::resume();
    assert!(matches!(
        timeout(Duration::from_secs(2), idle.next()).await.unwrap(),
        Some(Ok(Frame::Close(_)))
    ));
    assert!(
        call(&mut admin, "server/info", json!({}))
            .await
            .get("result")
            .is_some()
    );
}

#[tokio::test]
async fn password_queue_is_bounded_by_the_same_login_deadline() {
    let s = configured_services();
    let _busy = s.auth.passwords.acquire().await.unwrap();
    let mut ws = connect(s.clone()).await;
    read(&mut ws).await;
    ws.send(Frame::text(
        json!({
            "message_id":"1","command":"auth/login",
            "args":{"username":"user","password":"test-only"}
        })
        .to_string(),
    ))
    .await
    .unwrap();
    assert!(
        timeout(Duration::from_millis(100), ws.next())
            .await
            .is_err()
    );
    tokio::time::pause();
    tokio::time::advance(LOGIN_TIMEOUT).await;
    tokio::time::resume();
    assert!(matches!(
        timeout(Duration::from_secs(2), ws.next()).await.unwrap(),
        Some(Ok(Frame::Close(_)))
    ));
}

#[test]
fn ingress_configuration_requires_a_serialized_http_origin() {
    for invalid in [
        "null",
        "*",
        "file:///tmp",
        "https://ha.example/",
        "https://ha.example/panel",
        "https://ha.example?x",
        "https://user@ha.example",
        "https://ha.example#panel",
    ] {
        assert!(IngressOrigin::try_from(invalid.to_owned()).is_err());
    }
    for valid in [
        "http://ha.example:8123",
        "https://ha.example",
        "https://[::1]:8123",
    ] {
        assert_eq!(
            serde_json::from_value::<IngressOrigin>(json!(valid))
                .unwrap()
                .to_string(),
            valid
        );
    }
}

#[tokio::test]
async fn rfc6455_10_2_ingress_requires_one_exact_browser_origin() {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let expected = "https://ha.example:8123";
    for (configured, origins) in [
        (false, vec![expected]),
        (true, vec![]),
        (true, vec!["null"]),
        (true, vec!["http://ha.example:8123"]),
        (true, vec!["https://ha.example"]),
        (true, vec!["https://ha.example.invalid:8123"]),
        (true, vec![expected, expected]),
        (true, vec![expected, "https://other.example"]),
    ] {
        let mut s = stored(None, false, Some("127.0.0.1".parse().unwrap()));
        s.ingress_origin =
            configured.then(|| IngressOrigin::try_from(expected.to_owned()).unwrap());
        let addr = listen(s).await;
        let mut upgrade = format!("ws://{addr}/ws").into_client_request().unwrap();
        upgrade
            .headers_mut()
            .insert("x-remote-user-id", "test-user".parse().unwrap());
        for origin in origins {
            upgrade
                .headers_mut()
                .append("origin", origin.parse().unwrap());
        }
        let (mut ws, _) = client_async(upgrade, TcpStream::connect(addr).await.unwrap())
            .await
            .unwrap();
        read(&mut ws).await;
        assert_eq!(
            call(&mut ws, "auth/login", json!({})).await["error_code"],
            "unauthorized"
        );
    }
}

#[tokio::test]
async fn even_the_dummy_password_never_authenticates_an_unknown_user() {
    let mut ws = connect(configured_services()).await;
    read(&mut ws).await;
    let args = json!({"username":"unknown","password":"not-an-account"});
    assert_eq!(
        call(&mut ws, "auth/login", args).await["error_code"],
        "unauthorized"
    );
}

fn account_store(users: Value) -> (std::path::PathBuf, ca_store::Store) {
    use std::os::unix::fs::DirBuilderExt;
    let dir = std::env::temp_dir().join(ServerInfo::load(None).unwrap().server_id);
    std::fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
    let mut store = ca_store::Store::open(&dir).unwrap();
    let mut settings = ca_store::Document::new();
    settings.insert("users".into(), users);
    store.save_settings(settings).unwrap();
    (dir, store)
}

fn configured_services() -> Services {
    let (dir, store) = account_store(json!({}));
    let s = stored(Some(store), false, None);
    s.auth
        .setup(&mut s.registry.lock().unwrap(), "admin", "test-password")
        .ok()
        .unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    s
}

#[tokio::test]
async fn reference_session_matches_the_public_socket() {
    let mut frames: [Value; 8] =
        serde_json::from_str(include_str!("../tests/session.json")).unwrap();
    let s = configured_services();
    frames[0]["server_id"] = s.info.server_id.clone().into();
    assert_eq!(frames[1]["args"]["password"], "<your password>");
    frames[1]["args"]["password"] = "test-password".into();
    let mut ws = connect(s.clone()).await;
    assert_eq!(read(&mut ws).await, frames[0]);
    for [request, reply] in frames[1..7].as_chunks::<2>().0 {
        ws.send(Frame::text(request.to_string())).await.unwrap();
        assert_eq!(&read(&mut ws).await, reply);
    }
    s.health.publish(
        vec![HealthItem {
            key: "server.version".into(),
            state: HealthState::Ok,
            message: s.info.server_version,
            numbers: Default::default(),
        }],
        None,
    );
    assert_eq!(read(&mut ws).await, frames[7]);
}

#[tokio::test]
async fn empty_accounts_allow_setup_and_skip_the_password_queue() {
    for users in [Value::Null, json!({})] {
        let (dir, store) = account_store(users);
        let s = stored(Some(store), false, None);
        let addr = listen(s.clone()).await;
        assert!(
            request(addr, "/setup", "", "")
                .await
                .starts_with("HTTP/1.1 200")
        );
        let busy = s.auth.passwords.acquire().await.unwrap();
        let mut ws = upgrade(addr).await.unwrap();
        read(&mut ws).await;
        let args = json!({"username":"admin","password":"test-password"});
        let denied = timeout(
            Duration::from_secs(2),
            call(&mut ws, "auth/login", args.clone()),
        )
        .await
        .unwrap();
        assert_eq!(denied["error_code"], "unauthorized");
        drop(busy);
        let form = format!(
            "username=admin&password=test-password&nonce={}",
            s.auth.nonce
        );
        assert!(
            request(addr, "/setup", "", &form)
                .await
                .starts_with("HTTP/1.1 201")
        );
        signed_in(s, args).await;
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn invalid_accounts_refuse_startup_before_any_server_id_or_key_write() {
    for users in [
        json!([]),
        json!({"admin":null}),
        json!({"admin":"do-not-log"}),
        json!({"admin":"$argon2id$v=19$m=19456,t=2,p=1"}),
    ] {
        let (dir, mut store) = account_store(users);
        let config = std::fs::read(dir.join("config.json")).unwrap();
        let secrets = std::fs::read(dir.join("secrets.json")).unwrap();
        assert!(matches!(
            ServerInfo::load(Some(&mut store)),
            Err(StartupError::Accounts)
        ));
        let limits = ca_registry::Limits {
            streams: 16,
            prerecord_ms: 10000,
            url_chars: 2048,
        };
        let mut registry = Registry::open(Some(store), false, limits, |_| {}).unwrap();
        assert!(Auth::load(&mut registry, None).is_err());
        assert_eq!(std::fs::read(dir.join("config.json")).unwrap(), config);
        assert_eq!(std::fs::read(dir.join("secrets.json")).unwrap(), secrets);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn revocation_after_poll_blocks_log_reads_and_queued_events() {
    let mut s = services(Some(Owner::Local));
    s.identity.as_mut().unwrap().token = Some("session".into());
    s.auth.active.send_replace(vec!["session".into()]);
    let mut active = s.auth.active.subscribe();
    let queued = ca_registry::Event::CameraAdded("front".into());
    assert!(
        s.admit_event(ca_registry::Event::CameraRemoved("rear".into()))
            .is_some()
    );
    assert!(!active.has_changed().unwrap());
    s.auth.active.send_replace(vec![]);
    assert!(s.admit_event(queued).is_none());
    assert!(s.authorized_read(|| panic!("revoked read")).is_none());
    let mut viewer = Viewer::new(s.live.clone());
    let command = r#"{"message_id":"1","command":"logs/get","args":{}}"#;
    let reply = dispatch(
        &mut s,
        command,
        &mut None,
        &mut viewer,
        "127.0.0.1".parse().unwrap(),
    )
    .await;
    assert!(matches!(
        reply,
        Reply::Failure {
            error_code: Code::Unauthorized,
            ..
        }
    ));
    active.changed().await.unwrap();
}

#[tokio::test]
async fn pipelined_commands_give_queued_events_a_turn_after_the_reply() {
    let mut ws = connect(services(Some(Owner::Local))).await;
    read(&mut ws).await;
    call(&mut ws, "subscribe_events", json!({})).await;
    let camera = json!({"name":"front","source":"rtsp","streams":{"main":"rtsp://cam/front"},"recording":{"mode":"off","streams":["main"],"pre_roll":0},"enabled":true,"external_ids":{}});
    for message in [
        json!({"message_id":"1","command":"cameras/add","args":{"camera":camera}}),
        json!({"message_id":"2","command":"server/info","args":{}}),
    ] {
        ws.feed(Frame::text(message.to_string())).await.unwrap();
    }
    ws.flush().await.unwrap();
    let added = read(&mut ws).await;
    assert_eq!(added["message_id"], "1");
    assert_eq!(
        read(&mut ws).await,
        json!({"event":"camera_added","data":{"id":added["result"]["id"]}})
    );
    assert_eq!(read(&mut ws).await["message_id"], "2");
}

#[tokio::test]
async fn token_storage_error_reports_how_to_check_the_installed_state() {
    let (dir, store) = account_store(json!({}));
    let mut s = stored(Some(store), false, None);
    s.identity = Some(Principal::local());
    let mut ws = connect(s).await;
    read(&mut ws).await;
    let mut competing = ca_store::Store::open(&dir).unwrap();
    let lock = competing.writer().unwrap();
    let failed = call(&mut ws, "auth/token_create", json!({"name":"integration"})).await;
    assert_eq!(failed["error_code"], "internal_error");
    assert!(
        failed["details"]
            .as_str()
            .unwrap()
            .contains("auth/tokens_list")
    );
    drop(lock);
    assert_eq!(
        call(&mut ws, "auth/tokens_list", json!({})).await["result"],
        json!([])
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn restored_tokens_must_be_individually_revocable_before_startup_writes() {
    let first = "a".repeat(32);
    let second = "b".repeat(32);
    let record = |id: &str| json!({"info":{"id":id,"name":"test","home_assistant":false},"digest":vec![1u8;32]});
    for invalid in [
        json!({(first.clone()):record(&second)}),
        json!({(first.clone()):record(&first),(second.clone()):record(&second)}),
    ] {
        let (dir, mut store) = account_store(Value::Null);
        let mut secrets = ca_store::Document::new();
        secrets.insert("api_tokens".into(), invalid);
        store.save_secrets(secrets).unwrap();
        let before = std::fs::read(dir.join("secrets.json")).unwrap();
        assert!(matches!(
            ServerInfo::load(Some(&mut store)),
            Err(StartupError::Tokens)
        ));
        assert!(store.config()["settings"].get("server_id").is_none());
        let limits = ca_registry::Limits {
            streams: 16,
            prerecord_ms: 10000,
            url_chars: 2048,
        };
        let mut registry = Registry::open(Some(store), false, limits, |_| {}).unwrap();
        assert!(Auth::load(&mut registry, None).is_err());
        assert_eq!(std::fs::read(dir.join("secrets.json")).unwrap(), before);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn health_notifications_invalidate_the_snapshot_only_on_item_changes() {
    let s = services(Some(Owner::Local));
    let addr = listen(s.clone()).await;
    let mut ws = upgrade(addr).await.unwrap();
    read(&mut ws).await;
    call(&mut ws, "subscribe_events", json!({})).await;
    let items = vec![HealthItem {
        key: "camera.front".into(),
        state: HealthState::Warning,
        message: "offline".into(),
        numbers: Default::default(),
    }];
    s.health.publish(items.clone(), None);
    assert_eq!(
        read(&mut ws).await,
        json!({"event":"health_changed","data":{}})
    );
    assert_eq!(
        call(&mut ws, "health/get", json!({})).await["result"],
        json!([{"key":"camera.front","state":"warning","message":"offline"}])
    );
    assert!(
        request(addr, "/health", "", "")
            .await
            .starts_with("HTTP/1.1 200")
    );
    s.health.publish(items, Some("changed 1\n".into()));
    assert!(
        timeout(Duration::from_millis(100), ws.next())
            .await
            .is_err()
    );
    s.health.publish(vec![], None);
    assert_eq!(read(&mut ws).await["event"], "health_changed");
    assert_eq!(
        call(&mut ws, "health/get", json!({})).await["result"],
        json!([])
    );
}

#[tokio::test]
async fn queued_camera_events_get_a_turn_before_pending_health() {
    let s = services(Some(Owner::Local));
    let mut ws = connect(s.clone()).await;
    read(&mut ws).await;
    call(&mut ws, "subscribe_events", json!({})).await;
    // Queue both without yielding, as if the prior socket write just finished.
    let camera=serde_json::from_value(json!({"name":"front","source":"rtsp","streams":{"main":"rtsp://cam/front"},"recording":{"mode":"off","streams":["main"],"pre_roll":0},"enabled":true,"external_ids":{}})).unwrap();
    s.health.publish(
        vec![HealthItem {
            key: "test".into(),
            state: HealthState::Ok,
            message: String::new(),
            numbers: Default::default(),
        }],
        None,
    );
    s.registry
        .lock()
        .unwrap()
        .add(Owner::Local, camera, None)
        .unwrap();
    assert_eq!(read(&mut ws).await["event"], "camera_added");
    assert_eq!(read(&mut ws).await["event"], "health_changed");
}

#[test]
fn log_policy_rejects_unknown_parts_and_free_form_filters() {
    for args in [
        json!({"level":"ca_server=trace"}),
        json!({"level":"warn","overrides":{"main":"info"}}),
    ] {
        assert!(
            serde_json::from_value::<Request>(
                json!({"command":"logs/set_level","message_id":"1","args":args})
            )
            .is_err()
        );
    }
    let args: LogOverrides =
        serde_json::from_value(json!({"worker":"trace","core":"error"})).unwrap();
    assert_eq!(args.encode(LogLevel::Warn), 194);
    assert_eq!(LogOverrides::default().encode(LogLevel::Info), 130);
}

/// A signed-in socket, the ID of a camera it added and the live requests.
async fn viewing() -> (
    Services,
    Client,
    Value,
    tokio::sync::mpsc::UnboundedReceiver<LiveRequest>,
) {
    let (live, requests) = Live::channel();
    let s = Services {
        live,
        ..services(Some(Owner::Local))
    };
    let mut ws = connect(s.clone()).await;
    read(&mut ws).await;
    let camera = json!({"name":"front","source":"rtsp","streams":{"main":"rtsp://cam/front"},"recording":{"mode":"off","streams":["main"],"pre_roll":0},"enabled":true,"external_ids":{}});
    let added = call(&mut ws, "cameras/add", json!({"camera":camera})).await;
    (s, ws, added["result"]["id"].clone(), requests)
}

/// Offers, accepts the offer as the live service and returns the session.
async fn offer(
    ws: &mut Client,
    camera: &Value,
    requests: &mut tokio::sync::mpsc::UnboundedReceiver<LiveRequest>,
) -> (String, broadcast::Sender<Event>) {
    let accept = async {
        let Some(LiveRequest::Offer {
            session_id,
            stream_id,
            events,
            reply,
            ..
        }) = requests.recv().await
        else {
            panic!("no offer");
        };
        assert_eq!(stream_id, format!("{}.main", camera.as_str().unwrap()));
        reply.send(Ok(())).unwrap();
        (session_id, events)
    };
    let args = json!({"camera_id":camera,"sdp":"v=0"});
    let (reply, accepted) = tokio::join!(call(ws, "live/offer", args), accept);
    assert_eq!(reply["result"], json!({"session_id":accepted.0}));
    accepted
}

async fn closed(
    requests: &mut tokio::sync::mpsc::UnboundedReceiver<LiveRequest>,
) -> Option<String> {
    match timeout(Duration::from_secs(3), requests.recv())
        .await
        .expect("no live request")
    {
        Some(LiveRequest::Close { session_id }) => Some(session_id),
        _ => None,
    }
}

#[tokio::test]
async fn live_session_passes_signalling_between_its_socket_and_the_service() {
    let (_s, mut ws, camera, mut requests) = viewing().await;
    let servers = json!([{"urls":["turn:relay.example"],"username":"user","credential":"secret"}]);
    let args = json!({"camera_id":camera,"sdp":"v=0 offer","ice_servers":servers});
    let service = async {
        let Some(LiveRequest::Offer {
            session_id,
            sdp,
            ice_servers,
            events,
            reply,
            ..
        }) = requests.recv().await
        else {
            panic!("no offer");
        };
        assert_eq!(sdp, "v=0 offer");
        let server = ice_servers.unwrap().remove(0);
        assert_eq!(server.urls, ["turn:relay.example"]);
        assert_eq!(server.username.as_deref(), Some("user"));
        assert_eq!(server.credential.as_deref(), Some("secret"));
        // Events queued with the reply must still follow it.
        reply.send(Ok(())).unwrap();
        for event in [
            Event::LiveAnswer {
                session_id: session_id.clone(),
                sdp: "v=0 answer".into(),
            },
            Event::LiveCandidate {
                session_id: session_id.clone(),
                candidate: String::new(),
                sdp_mid: Some("0".into()),
                sdp_mline_index: None,
            },
        ] {
            assert!(events.send(event).is_ok());
        }
        (session_id, events)
    };
    let (reply, (id, events)) = tokio::join!(call(&mut ws, "live/offer", args), service);
    assert_eq!(reply["result"], json!({"session_id":id}));
    assert_eq!(
        read(&mut ws).await,
        json!({"event":"live_answer","data":{"session_id":id,"sdp":"v=0 answer"}})
    );
    assert_eq!(
        read(&mut ws).await,
        json!({"event":"live_candidate","data":{"session_id":id,"candidate":"","sdp_mid":"0"}})
    );

    let args = json!({"session_id":id,"candidate":"candidate:1","sdp_mid":"0","sdp_mline_index":0});
    let service = async {
        let Some(LiveRequest::Candidate {
            session_id,
            candidate,
            sdp_mid,
            sdp_mline_index,
            reply,
        }) = requests.recv().await
        else {
            panic!("no candidate");
        };
        assert_eq!(session_id, id);
        assert_eq!(candidate, "candidate:1");
        assert_eq!(sdp_mid.as_deref(), Some("0"));
        assert_eq!(sdp_mline_index, Some(0));
        reply.send(Ok(())).unwrap();
    };
    let (reply, ()) = tokio::join!(call(&mut ws, "live/candidate", args), service);
    assert_eq!(reply["result"], json!({}));

    let end = Event::LiveClosed {
        session_id: id.clone(),
        code: LiveEnd::SourceUnreachable,
        details: "connection refused".into(),
    };
    assert!(events.send(end).is_ok());
    assert_eq!(
        read(&mut ws).await,
        json!({"event":"live_closed","data":{"session_id":id,"code":"source_unreachable","details":"connection refused"}})
    );
    // The session is over, so nothing is left to close.
    assert_eq!(
        call(&mut ws, "live/close", json!({"session_id":id})).await["error_code"],
        "not_found"
    );
    drop(ws);
    assert!(
        timeout(Duration::from_millis(100), requests.recv())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn live_session_belongs_to_the_connection_that_opened_it() {
    let (s, mut ws, camera, mut requests) = viewing().await;
    let (id, _events) = offer(&mut ws, &camera, &mut requests).await;
    let mut other = connect(s).await;
    read(&mut other).await;
    for (command, args) in [
        (
            "live/candidate",
            json!({"session_id":id,"candidate":"candidate:1"}),
        ),
        ("live/close", json!({"session_id":id})),
    ] {
        assert_eq!(
            call(&mut other, command, args).await["error_code"],
            "not_found"
        );
    }
    drop(other);
    assert!(requests.try_recv().is_err());
    // Losing the connection ends its own sessions.
    let (second, _events) = offer(&mut ws, &camera, &mut requests).await;
    drop(ws);
    let mut ended = [
        closed(&mut requests).await.unwrap(),
        closed(&mut requests).await.unwrap(),
    ];
    ended.sort();
    let mut expected = [id, second];
    expected.sort();
    assert_eq!(ended, expected);
}

#[tokio::test]
async fn live_close_ends_the_session_and_drops_its_queued_events() {
    let (_s, mut ws, camera, mut requests) = viewing().await;
    let (id, events) = offer(&mut ws, &camera, &mut requests).await;
    assert_eq!(
        call(&mut ws, "live/close", json!({"session_id":id})).await["result"],
        json!({})
    );
    assert_eq!(closed(&mut requests).await, Some(id.clone()));
    let late = Event::LiveAnswer {
        session_id: id,
        sdp: "late".into(),
    };
    assert!(events.send(late).is_ok());
    assert!(call(&mut ws, "server/info", json!({})).await["result"].is_object());
}

#[tokio::test]
async fn live_offer_errors_name_the_camera_the_stream_or_the_limit() {
    let (_s, mut ws, camera, mut requests) = viewing().await;
    let unknown = call(
        &mut ws,
        "live/offer",
        json!({"camera_id":"none","sdp":"v=0"}),
    )
    .await;
    assert_eq!(unknown["error_code"], "not_found");
    assert_eq!(unknown["details"], "Camera not found");
    let base = json!({"name":"other","recording":{"mode":"off","streams":["main"],"pre_roll":0},"external_ids":{}});
    for (source, streams, enabled) in [
        ("rtsp", json!({"main":"rtsp://cam/disabled"}), false),
        ("matter", json!({"node_id":"1"}), true),
    ] {
        let mut input = base.clone();
        input["source"] = json!(source);
        input["streams"] = streams;
        input["enabled"] = json!(enabled);
        let added = call(&mut ws, "cameras/add", json!({"camera":input})).await;
        let args = json!({"camera_id":added["result"]["id"],"sdp":"v=0"});
        let reply = call(&mut ws, "live/offer", args).await;
        assert_eq!(reply["error_code"], "stream_unavailable", "{source}");
    }
    assert!(requests.try_recv().is_err());

    for (answer, code, details) in [
        (Some(Code::LimitReached), "limit_reached", "Too many"),
        (
            Some(Code::InvalidRequest),
            "invalid_request",
            "Invalid offer",
        ),
        (Some(Code::NotFound), "not_found", "no live session"),
        (Some(Code::InternalError), "internal_error", "failed"),
        (None, "stream_unavailable", "no live stream"),
    ] {
        let service = async {
            let Some(LiveRequest::Offer { reply, .. }) = requests.recv().await else {
                panic!("no offer");
            };
            if let Some(answer) = answer {
                reply.send(Err(answer)).unwrap();
            }
        };
        let args = json!({"camera_id":camera,"sdp":"v=0"});
        let (reply, ()) = tokio::join!(call(&mut ws, "live/offer", args), service);
        assert_eq!(reply["error_code"], code);
        assert!(reply["details"].as_str().unwrap().contains(details));
    }
    // A refused offer leaves no session to close.
    drop(ws);
    assert!(
        timeout(Duration::from_millis(100), requests.recv())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn live_events_end_a_connection_that_missed_some() {
    let (_s, mut ws, camera, mut requests) = viewing().await;
    let (id, events) = offer(&mut ws, &camera, &mut requests).await;
    // Queued without yielding, so the socket cannot keep up.
    for _ in 0..1000 {
        let session_id = id.clone();
        let sdp = String::new();
        assert!(events.send(Event::LiveAnswer { session_id, sdp }).is_ok());
    }
    let frame = timeout(Duration::from_secs(3), ws.next()).await.unwrap();
    assert!(!matches!(frame, Some(Ok(Frame::Text(_)))));
    assert_eq!(closed(&mut requests).await, Some(id));
}

#[tokio::test]
async fn revoked_token_cannot_start_live_view_and_ends_its_sessions() {
    let (service, mut requests) = Live::channel();
    let mut s = services(Some(Owner::Local));
    s.live = service;
    s.identity.as_mut().unwrap().token = Some("session".into());
    s.auth.active.send_replace(vec!["session".into()]);
    let mut ws = connect(s.clone()).await;
    read(&mut ws).await;
    let camera = json!({"name":"front","source":"rtsp","streams":{"main":"rtsp://cam/front"},"recording":{"mode":"off","streams":["main"],"pre_roll":0},"enabled":true,"external_ids":{}});
    let added = call(&mut ws, "cameras/add", json!({"camera":camera})).await;
    let (id, _events) = offer(&mut ws, &added["result"]["id"], &mut requests).await;
    s.auth.active.send_replace(vec![]);
    assert_eq!(closed(&mut requests).await, Some(id));

    let mut viewer = Viewer::new(s.live.clone());
    let command = Command::LiveOffer {
        camera_id: added["result"]["id"].as_str().unwrap().into(),
        sdp: "v=0".into(),
        ice_servers: None,
    };
    let refused = timeout(Duration::from_secs(3), live(&s, &mut viewer, command)).await;
    assert!(matches!(refused, Ok(Err((Code::Unauthorized, _)))));
}

#[tokio::test]
async fn token_revoked_while_an_offer_waits_for_the_registry_starts_no_session() {
    let (service, mut requests) = Live::channel();
    let mut s = services(Some(Owner::Local));
    s.live = service;
    s.identity.as_mut().unwrap().token = Some("session".into());
    s.auth.active.send_replace(vec!["session".into()]);
    let mut viewer = Viewer::new(s.live.clone());
    let command = Command::LiveOffer {
        camera_id: "front".into(),
        sdp: "v=0".into(),
        ice_servers: None,
    };
    let registry = s.registry.clone();
    let locked = registry.lock().unwrap();
    let mut pending = std::pin::pin!(live(&s, &mut viewer, command));
    // Passes the check on entry, then waits for the registry.
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(pending.as_mut().poll(&mut context).is_pending());
    s.auth.active.send_replace(vec![]);
    drop(locked);
    assert!(matches!(pending.await, Err((Code::Unauthorized, _))));
    assert!(requests.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn live_requests_wait_ten_seconds_for_a_reply_and_close_an_unanswered_offer() {
    let (service, mut requests) = Live::channel();
    let mut viewer = Viewer::new(service);
    let asked = tokio::time::Instant::now();
    let unanswered = viewer.offer("front.main".into(), "v=0".into(), None).await;
    assert!(matches!(unanswered, Err(Code::StreamUnavailable)));
    assert_eq!(asked.elapsed(), Duration::from_secs(10));
    // The service can still open the session, so it is told to end it.
    let Some(LiveRequest::Offer {
        session_id,
        reply: _unanswered,
        ..
    }) = requests.recv().await
    else {
        panic!("no offer");
    };
    assert_eq!(closed(&mut requests).await, Some(session_id));

    let accept = async {
        let Some(LiveRequest::Offer { reply, .. }) = requests.recv().await else {
            panic!("no offer");
        };
        reply.send(Ok(())).unwrap();
    };
    let offered = viewer.offer("front.main".into(), "v=0".into(), None);
    let (session_id, ()) = tokio::join!(offered, accept);
    let asked = tokio::time::Instant::now();
    let unanswered = viewer
        .candidate(session_id.unwrap(), "candidate:1".into(), None, None)
        .await;
    assert!(matches!(unanswered, Err(Code::StreamUnavailable)));
    assert_eq!(asked.elapsed(), Duration::from_secs(10));
}
