//! Runs the built `ca-server` binary as a subprocess, the only way to cover
//! `main`: usage errors, configuration precedence, the `ready` event, and a
//! clean stop on `SIGTERM` and `SIGINT`. Coverage of the child is collected
//! because the binary is instrumented too.

#![allow(
    clippy::missing_docs_in_private_items,
    clippy::arithmetic_side_effects,
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    reason = "test code; the helpers outside #[test] functions panic on harness failures"
)]

mod common;

use common::{Daemon, ca_server, json, socket_dir};

#[test]
fn help_and_version_print_and_exit_zero() {
    let output = ca_server().arg("--help").output().expect("runs");
    assert!(output.status.success());
    let help = String::from_utf8_lossy(&output.stdout);
    assert!(help.contains("serve"), "{help}");
    let output = ca_server()
        .args(["serve", "--help"])
        .output()
        .expect("runs");
    let help = String::from_utf8_lossy(&output.stdout);
    assert!(help.contains("CA_SOCKET"), "{help}");
    assert!(!help.contains("--sandbox"), "{help}");
    let output = ca_server().arg("--version").output().expect("runs");
    assert!(String::from_utf8_lossy(&output.stdout).starts_with("ca-server "));
}

#[test]
fn usage_errors_exit_two_and_config_errors_exit_one() {
    let output = ca_server().output().expect("runs");
    assert_eq!(output.status.code(), Some(2), "no subcommand");
    let output = ca_server()
        .args(["serve", "--socket", "/x", "--no-such-flag"])
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(2), "an unknown flag");
    assert!(String::from_utf8_lossy(&output.stderr).contains("--no-such-flag"));

    let output = ca_server().arg("serve").output().expect("runs");
    assert_eq!(output.status.code(), Some(1), "no socket");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("ca-server failed"), "{stderr}");
    assert!(stderr.contains("--socket"), "{stderr}");
    assert!(output.stdout.is_empty(), "nothing on stdout");
}

#[test]
fn serve_logs_its_config_reports_ready_and_stops_on_sigterm() {
    let dir = socket_dir("ready");
    let socket = dir.join("ca-server.sock");
    let mut daemon = Daemon::start(
        &[
            "--webrtc-udp-listen",
            "127.0.0.1:0",
            "--webrtc-tcp-listen",
            "127.0.0.1:0",
            "--socket",
            socket.to_str().expect("utf-8 path"),
            "--log-format",
            "json",
        ],
        &[],
    );
    let starting = json(&daemon.wait_for("ca-server starting"));
    assert_eq!(starting["level"], "INFO");
    assert_eq!(starting["spans"][0]["kind"], "supervisor");
    let pid = starting["spans"][0]["pid"].as_u64().unwrap();
    common::assert_thp_disabled(u32::try_from(pid).unwrap());

    let line = daemon.wait_for("\"setting\":\"limits.max_streams\"");
    assert_eq!(json(&line)["source"], "default");

    let ready = json(&daemon.wait_for("\"event\":\"ready\""));
    assert_eq!(ready["socket"], socket.to_str().expect("utf-8 path"));
    assert!(
        ready["udp_listen"]
            .as_str()
            .is_some_and(|udp| udp.starts_with("127.0.0.1:") && !udp.ends_with(":0")),
        "{ready}"
    );
    assert!(ready["udp_recv_buffer"].as_u64().is_some_and(|n| n > 0));

    let (code, rest) = daemon.terminate();
    assert_eq!(code, Some(0), "clean exit\n{}", rest.join("\n"));
    let stopping = rest
        .iter()
        .find(|line| line.contains("\"message\":\"shutting down\""))
        .unwrap_or_else(|| panic!("no shutdown line\n{}", rest.join("\n")));
    assert_eq!(json(stopping)["reason"], "sigterm");
    assert!(rest.iter().any(|line| line.contains("ca-server exited")));
}

#[test]
fn environment_overrides_the_file_and_flags_override_the_environment() {
    let dir = socket_dir("precedence");
    let config = dir.join("ca-server.toml");
    std::fs::write(
        &config,
        format!(
            // Ephemeral listeners, so a daemon on the default port does not
            // fail the test.
            "socket = \"{}\"\n[webrtc]\nudp_listen = \"127.0.0.1:0\"\ntcp_listen = \"127.0.0.1:0\"\n[stream]\nlinger_ms = 1234\n[limits]\nmax_streams = 3\nsession_grace_ms = 4321\n[log]\nformat = \"json\"\n",
            dir.join("ca-server.sock").display()
        ),
    )
    .expect("config written");
    let socket = dir.join("env.sock");
    let socket = socket.to_str().expect("utf-8");
    let mut daemon = Daemon::start(
        &[
            "--config",
            config.to_str().expect("utf-8"),
            "--max-streams",
            "7",
        ],
        &[
            ("CA_SOCKET", socket),
            ("CA_LINGER_MS", "999"),
            ("CA_MAX_STREAMS", "5"),
        ],
    );
    // Settings are logged in a fixed order: the socket first, then limits
    // before stream before log.
    let from_env = json(&daemon.wait_for("\"setting\":\"socket\""));
    assert_eq!(
        (from_env["value"].as_str(), from_env["source"].as_str()),
        (Some(socket), Some("env"))
    );
    let streams = json(&daemon.wait_for("\"setting\":\"limits.max_streams\""));
    assert_eq!(
        (streams["value"].as_str(), streams["source"].as_str()),
        (Some("7"), Some("flag"))
    );
    // Neither a flag nor a variable sets it: the file's value applies.
    let grace = json(&daemon.wait_for("\"setting\":\"limits.session_grace_ms\""));
    assert_eq!(
        (grace["value"].as_str(), grace["source"].as_str()),
        (Some("4321"), Some("file"))
    );
    let linger = json(&daemon.wait_for("\"setting\":\"stream.linger_ms\""));
    assert_eq!(
        (linger["value"].as_str(), linger["source"].as_str()),
        (Some("999"), Some("env"))
    );
    let format = json(&daemon.wait_for("\"setting\":\"log.format\""));
    assert_eq!(
        (format["value"].as_str(), format["source"].as_str()),
        (Some("json"), Some("file"))
    );
    let ready = json(&daemon.wait_for("\"event\":\"ready\""));
    assert_eq!(ready["socket"], socket);
    assert_eq!(ready["max_streams"], 7);
    assert_eq!(ready["linger_ms"], 999);
    let (code, _) = daemon.terminate();
    assert_eq!(code, Some(0));
}

#[test]
fn text_logs_and_rust_log_override_the_level() {
    let dir = socket_dir("text");
    let socket = dir.join("ca-server.sock");
    let mut daemon = Daemon::start(
        &[
            "--webrtc-udp-listen",
            "127.0.0.1:0",
            "--webrtc-tcp-listen",
            "127.0.0.1:0",
            "--socket",
            socket.to_str().expect("utf-8"),
            "--log-format",
            "text",
            "--log-level",
            "error",
        ],
        &[("RUST_LOG", "info")],
    );
    // `error` alone would hide the ready line; RUST_LOG=info wins.
    let ready = daemon.wait_for("supervisor ready");
    assert!(!ready.starts_with('{'), "text, not JSON: {ready}");
    assert!(ready.contains("INFO"), "{ready}");
    let (code, _) = daemon.terminate();
    assert_eq!(code, Some(0));
}

#[cfg(target_os = "linux")]
#[test]
fn the_supervisor_automatically_applies_its_profile() {
    let dir = socket_dir("sandboxed");
    let socket = dir.join("ca-server.sock");
    let mut daemon = Daemon::start(
        &[
            "--webrtc-udp-listen",
            "127.0.0.1:0",
            "--webrtc-tcp-listen",
            "127.0.0.1:0",
            "--socket",
            socket.to_str().expect("utf-8"),
        ],
        &[("CA_SANDBOX", "off")],
    );
    let applied = json(&daemon.wait_for("sandbox applied"));
    assert!(applied["no_new_privs"].as_bool().unwrap_or(false));
    daemon.wait_for("\"event\":\"ready\"");
    let (code, _) = daemon.terminate();
    assert_eq!(code, Some(0));
}

#[test]
fn the_internal_control_api_has_no_tcp_or_pairing_option() {
    for args in [
        vec!["serve", "--control-listen", "127.0.0.1:0"],
        vec!["pair"],
        vec!["identity"],
        vec!["ctl", "clients", "list"],
    ] {
        assert_eq!(
            ca_server().args(args).output().unwrap().status.code(),
            Some(2)
        );
    }
}

#[test]
fn settings_migrate_without_public_api_and_a_newer_config_refuses_startup() {
    use std::os::unix::fs::MetadataExt as _;
    let dir = socket_dir("settings");
    let socket = dir.join("control.sock");
    let config = dir.join("config.json");
    let secrets = dir.join("secrets.json");
    std::fs::write(&config, r#"{"schema_version":0,"example":42}"#).unwrap();
    let start = || {
        Daemon::start(
            &[
                "--socket",
                socket.to_str().unwrap(),
                "--webrtc-udp-listen",
                "127.0.0.1:0",
                "--webrtc-tcp-listen",
                "off",
            ],
            &[("CA_DATA_DIR", dir.to_str().unwrap())],
        )
    };
    let mut daemon = start();
    let startup = daemon.wait_for_any(&["core services ready", "child restart scheduled"]);
    assert!(startup.contains("core services ready"), "{startup}");
    assert_eq!(daemon.terminate().0, Some(0));
    let data = json(&std::fs::read_to_string(&config).unwrap());
    assert_eq!(data["schema_version"], 1);
    assert_eq!(data["settings"]["example"], 42);
    assert!(data["settings"].get("server_id").is_none());
    assert_eq!(secrets.metadata().unwrap().mode() & 0o777, 0o600);
    let future = r#"{"schema_version":999,"private":"do-not-log"}"#;
    std::fs::write(&config, future).unwrap();
    let (code, lines) = start().exit();
    assert_ne!(code, Some(0));
    let logs = lines.join("\n");
    assert!(logs.contains("schema_version 999 is newer"), "{logs}");
    assert!(!logs.contains("do-not-log"));
    assert_eq!(std::fs::read_to_string(config).unwrap(), future);
    assert_eq!(std::fs::read_to_string(secrets).unwrap(), "{}");
}

#[cfg(feature = "source-rtsp")]
#[test]
fn persisted_camera_reaches_the_supervisor_without_disclosing_credentials() {
    use ca_registry::{Input, Limits, Mode, Owner, Recording, Registry, Source, Stream};
    let dir = socket_dir("camera-registry");
    let socket = dir.join("api.sock");
    let mut registry = Registry::open(
        Some(ca_store::Store::open(&dir).unwrap()),
        false,
        Limits {
            streams: 2,
            prerecord_ms: 0,
            url_chars: 4096,
        },
        |_| {},
    )
    .unwrap();
    let camera = registry
        .add(
            Owner::Local,
            Input {
                name: "Front".into(),
                enabled: true,
                external_ids: std::collections::BTreeMap::new(),
                source: Source::Rtsp {
                    main: "rtsp://reader:sentinel@127.0.0.1:1/main".into(),
                    sub: None,
                },
                recording: Recording {
                    mode: Mode::Continuous,
                    streams: vec![Stream::Main],
                    pre_roll: 0,
                },
            },
            None,
        )
        .unwrap();
    drop(registry);
    let mut daemon = Daemon::start(
        &[
            "--socket",
            socket.to_str().unwrap(),
            "--webrtc-udp-listen",
            "127.0.0.1:0",
            "--webrtc-tcp-listen",
            "off",
        ],
        &[("CA_DATA_DIR", dir.to_str().unwrap())],
    );
    let line = daemon.wait_for_any(&[
        "core demand reconciled",
        "replay failed",
        "child restart scheduled",
    ]);
    assert!(line.contains("core demand reconciled"), "{line}");
    let output = ca_server()
        .args([
            "ctl",
            "--socket",
            socket.to_str().unwrap(),
            "--compact",
            "stream",
            "get",
            &format!("{}.main", camera.id()),
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let mut logs = daemon.startup_logs().to_vec();
    let (status, rest) = daemon.terminate();
    assert_eq!(status, Some(0));
    logs.extend(rest);
    logs.push(String::from_utf8(output.stdout).unwrap());
    logs.push(String::from_utf8(output.stderr).unwrap());
    for line in logs {
        assert!(!line.contains("sentinel") && !line.contains("reader:"));
    }
}

#[test]
fn occupied_public_port_refuses_startup_before_either_service_reports_ready() {
    let dir = socket_dir("public-busy");
    let socket = dir.join("control.sock");
    let busy = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = busy.local_addr().unwrap().to_string();
    let start = || {
        Daemon::start(
            &[
                "--socket",
                socket.to_str().unwrap(),
                "--api-listen",
                &address,
                "--webrtc-udp-listen",
                "127.0.0.1:0",
                "--webrtc-tcp-listen",
                "off",
                "--log-format",
                "json",
            ],
            &[],
        )
    };

    let cause = std::net::TcpListener::bind(&address)
        .unwrap_err()
        .to_string();
    let (status, lines) = start().exit();
    assert_eq!(status, Some(1), "{lines:?}");
    assert!(
        lines.iter().any(|line| {
            line.contains("core startup failed")
                && line.contains("public API socket")
                && json(line)["error"]
                    .as_str()
                    .is_some_and(|error| error.contains(&cause))
        }),
        "{lines:?}"
    );
    for marker in [
        "public API listening",
        "core services ready",
        "supervisor ready",
        "\"event\":\"ready\"",
    ] {
        assert!(!lines.iter().any(|line| line.contains(marker)), "{lines:?}");
    }

    // The same launch must succeed once the conflict is gone.
    drop(busy);
    let mut daemon = start();
    assert_eq!(
        json(&daemon.first("public API listening"))["address"],
        address
    );
    daemon.first("core services ready");
    daemon.first("\"event\":\"ready\"");
    assert_eq!(daemon.terminate().0, Some(0));
}

#[test]
fn public_http_is_opt_in_and_does_not_expose_internal_routes() {
    use std::io::{Read as _, Write as _};
    let dir = socket_dir("public");
    let socket = dir.join("ca-server.sock");
    let mut previous = None;
    for _ in 0..2 {
        let mut daemon = Daemon::start(
            &[
                "--socket",
                socket.to_str().unwrap(),
                "--webrtc-udp-listen",
                "127.0.0.1:0",
                "--webrtc-tcp-listen",
                "127.0.0.1:0",
                "--log-format",
                "json",
                "--data-dir",
                dir.to_str().unwrap(),
            ],
            &[("CA_API_LISTEN", "127.0.0.1:0")],
        );
        let listening = json(&daemon.wait_for("public API listening"));
        let address = listening["address"].as_str().unwrap();
        for (path, status) in [
            ("/health", 200),
            ("/v0/ws", 401),
            ("/v0/metrics", 401),
            ("/media/test", 401),
            ("/", 401),
        ] {
            let mut stream = std::net::TcpStream::connect(address).unwrap();
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                .unwrap();
            write!(
                stream,
                "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
            )
            .unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).unwrap();
            assert!(
                response.starts_with(&format!("HTTP/1.1 {status} ")),
                "{response}"
            );
        }
        let config: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("config.json")).unwrap()).unwrap();
        let id = config["settings"]["server_id"].as_str().unwrap();
        if let Some(old) = previous.replace(id.to_owned()) {
            assert_eq!(id, old);
        }
        assert_eq!(daemon.terminate().0, Some(0));
    }
}

#[test]
fn malformed_media_key_refuses_public_startup_without_disclosure() {
    use std::os::unix::fs::PermissionsExt as _;
    let dir = socket_dir("invalid-key");
    let socket = dir.join("control.sock");
    let secrets = dir.join("secrets.json");
    let invalid = r#"{"media_key":"invalid-do-not-log"}"#;
    std::fs::write(&secrets, invalid).unwrap();
    std::fs::set_permissions(&secrets, std::fs::Permissions::from_mode(0o600)).unwrap();
    let (status, lines) = Daemon::start(
        &[
            "--socket",
            socket.to_str().unwrap(),
            "--data-dir",
            dir.to_str().unwrap(),
            "--api-listen",
            "127.0.0.1:0",
            "--webrtc-udp-listen",
            "127.0.0.1:0",
            "--webrtc-tcp-listen",
            "off",
        ],
        &[],
    )
    .exit();
    let logs = lines.join("\n");
    assert_eq!(status, Some(1), "{logs}");
    assert!(
        logs.contains("cannot initialize authentication storage"),
        "{logs}"
    );
    assert!(!logs.contains("core services ready"));
    assert!(!logs.contains("public API listening"));
    assert!(!logs.contains("invalid-do-not-log"));
    assert_eq!(std::fs::read_to_string(secrets).unwrap(), invalid);
}
