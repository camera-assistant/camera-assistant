//! Check the Unix control socket's metrics with Prometheus' own parser.
#![allow(
    clippy::missing_docs_in_private_items,
    clippy::arithmetic_side_effects,
    reason = "test code"
)]
mod common;

use std::io::{Read as _, Write as _};
use std::os::unix::net::UnixStream;
use std::process::{Command, Stdio};

#[test]
#[ignore = "requires promtool from mise run interop"]
#[expect(
    clippy::disallowed_methods,
    reason = "the interop test runs the pinned Prometheus parser"
)]
fn prometheus_parses_the_unix_control_metrics() {
    let dir = common::socket_dir("prometheus");
    let socket = dir.join("ca-server.sock");
    let mut daemon = common::Daemon::start(
        &[
            "--socket",
            socket.to_str().unwrap(),
            "--webrtc-udp-listen",
            "127.0.0.1:0",
            "--webrtc-tcp-listen",
            "127.0.0.1:0",
            "--log-format",
            "json",
        ],
        &[],
    );
    daemon.wait_for("\"event\":\"ready\"");
    daemon.first("core services ready");
    let mut stream = UnixStream::connect(socket).unwrap();
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    write!(
        stream,
        "GET /v0/metrics HTTP/1.0\r\nHost: localhost\r\nAccept: text/plain\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(headers.contains("200 OK"), "{headers}");
    assert!(body.contains("# TYPE"), "{body}");
    let mut parser = Command::new("promtool")
        .args(["check", "metrics"])
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    parser
        .stdin
        .take()
        .unwrap()
        .write_all(body.as_bytes())
        .unwrap();
    assert!(parser.wait().unwrap().success());
    assert_eq!(daemon.terminate().0, Some(0));
}
