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
fn the_control_tls_listener_starts_with_its_identity_and_identity_prints_its_pin() {
    use std::os::unix::fs::DirBuilderExt as _;

    let dir = socket_dir("control-tls");
    let socket = dir.join("ca-server.sock");
    let data = dir.join("data");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&data)
        .unwrap();
    let link = dir.join("data-link");
    std::os::unix::fs::symlink(&data, &link).unwrap();
    let data = link.to_str().expect("utf-8 path");
    let output = ca_server()
        .args(["identity", "--data-dir", data])
        .output()
        .expect("runs");
    assert_eq!(
        output.status.code(),
        Some(1),
        "no identity before the first start"
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("first start"));

    let client = "ba:78:16:bf:8f:01:cf:ea:41:41:40:de:5d:ae:22:23:b0:03:61:a3:96:17:7a:9c:b4:10:ff:61:f2:00:15:ad";
    let mut daemon = Daemon::start(
        &[
            "--webrtc-udp-listen",
            "127.0.0.1:0",
            "--webrtc-tcp-listen",
            "off",
            "--socket",
            socket.to_str().expect("utf-8 path"),
            "--control-listen",
            "127.0.0.1:0",
        ],
        &[("CA_CONTROL_CLIENTS", client), ("CA_DATA_DIR", data)],
    );
    let created = json(&daemon.wait_for("control identity generated"));
    let bound = json(&daemon.wait_for("control TLS listener bound"));
    assert_eq!(bound["server_pin"], created["server_pin"]);
    assert_eq!(bound["clients"], 1);
    daemon.wait_for("\"event\":\"ready\"");
    let (code, rest) = daemon.terminate();
    assert_eq!(code, Some(0), "clean exit\n{}", rest.join("\n"));

    // Restart with the flag and environment roles reversed. The same data
    // directory must yield the same identity on the new listener.
    let mut restarted = Daemon::start(
        &[
            "--webrtc-udp-listen",
            "127.0.0.1:0",
            "--webrtc-tcp-listen",
            "off",
            "--socket",
            socket.to_str().expect("utf-8 path"),
            "--data-dir",
            data,
        ],
        &[
            ("CA_CONTROL_CLIENTS", client),
            ("CA_CONTROL_LISTEN", "127.0.0.1:0"),
        ],
    );
    let listener = json(&restarted.wait_for("control TLS listener bound"));
    assert_eq!(listener["server_pin"], bound["server_pin"]);
    let addr: std::net::SocketAddr = listener["addr"].as_str().unwrap().parse().unwrap();
    assert!(addr.ip().is_loopback());
    assert_ne!(addr.port(), 0);
    restarted.wait_for("\"event\":\"ready\"");
    let (code, rest) = restarted.stop(rustix::process::Signal::INT);
    assert_eq!(code, Some(0), "clean exit\n{}", rest.join("\n"));
    assert!(
        rest.iter()
            .any(|line| line.contains("\"message\":\"shutting down\"")
                && json(line)["reason"] == "sigint")
    );
    assert!(rest.iter().any(|line| line.contains("ca-server exited")));

    // The drop target, as `serve` takes it, changes nothing for a start
    // that is not root.
    for user in [None, Some("4242")] {
        let mut identity = ca_server();
        identity.arg("identity").env("CA_DATA_DIR", data);
        if let Some(user) = user {
            identity.env("CA_USER", user);
        }
        let output = identity.output().expect("runs");
        assert!(output.status.success(), "{user:?}");
        assert_eq!(
            String::from_utf8_lossy(&output.stdout).trim(),
            bound["server_pin"].as_str().unwrap()
        );
    }
}

/// An identity an older daemon made, without the DNS name: `--certificate`
/// prints it and says what to do, `--reissue` replaces the certificate
/// from the same key, and the pin changes.
#[test]
fn identity_prints_the_certificate_rfc7468_5_and_reissues_it_naming_camera_assistant_rfc5280_4_2_1_6()
 {
    use std::io::Write as _;
    use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};

    let dir = socket_dir("identity-reissue");
    let data = dir.join("data");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&data)
        .unwrap();
    let identity = |args: &[&str]| {
        ca_server()
            .arg("identity")
            .args(args)
            .env("CA_DATA_DIR", &data)
            .output()
            .expect("runs")
    };
    let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
    let missing = identity(&["--reissue"]);
    assert_eq!(missing.status.code(), Some(1));
    assert!(text(&missing.stderr).contains("reissuing the control identity"));

    let legacy = ca_testing::control_tls::legacy_server_identity_pem().unwrap();
    let file = data.join("control-identity.pem");
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&file)
        .unwrap()
        .write_all(legacy.as_bytes())
        .unwrap();
    let old_pin = text(&identity(&[]).stdout).trim().to_owned();
    let old = identity(&["--certificate"]);
    assert!(old.status.success());
    let old_pem = text(&old.stdout);
    assert!(
        old_pem.starts_with("-----BEGIN CERTIFICATE-----\n"),
        "{old_pem}"
    );
    assert!(
        old_pem.ends_with("-----END CERTIFICATE-----\n"),
        "{old_pem}"
    );
    assert!(!old_pem.contains("PRIVATE"), "never the key");
    assert!(legacy.ends_with(&old_pem), "the certificate as it is");
    assert!(text(&old.stderr).contains("ca-server identity --reissue"));

    let both = identity(&["--certificate", "--reissue"]);
    assert_eq!(both.status.code(), Some(2), "the flags exclude each other");
    assert_eq!(text(&identity(&[]).stdout).trim(), old_pin, "untouched");

    let reissued = identity(&["--reissue"]);
    assert!(reissued.status.success(), "{reissued:?}");
    let new_pin = text(&reissued.stdout).trim().to_owned();
    assert_ne!(new_pin, old_pin);
    assert!(text(&reissued.stderr).contains("every client must pair again"));
    assert_eq!(text(&identity(&[]).stdout).trim(), new_pin);
    let new = identity(&["--certificate"]);
    assert!(new.status.success());
    assert_ne!(text(&new.stdout), old_pem);
    assert!(
        new.stderr.is_empty(),
        "it names camera-assistant: {}",
        text(&new.stderr)
    );
    let key = |pem: &str| pem[..pem.find("-----BEGIN CERTIFICATE").unwrap()].to_owned();
    assert_eq!(
        key(&std::fs::read_to_string(&file).unwrap()),
        key(&legacy),
        "the same key"
    );
}

#[test]
fn without_a_client_the_daemon_logs_a_first_code_and_pair_prints_a_new_one() {
    use std::os::unix::fs::DirBuilderExt as _;

    let dir = socket_dir("pair");
    let socket = dir.join("ca-server.sock");
    let socket = socket.to_str().expect("utf-8 path");
    let data = dir.join("data");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&data)
        .unwrap();
    let data = data.to_str().expect("utf-8 path");
    let mut daemon = Daemon::start(
        &[
            "--webrtc-udp-listen",
            "127.0.0.1:0",
            "--webrtc-tcp-listen",
            "off",
            "--socket",
            socket,
            "--control-listen",
            "127.0.0.1:0",
            "--data-dir",
            data,
        ],
        &[],
    );
    let bound = json(&daemon.wait_for("control TLS listener bound"));
    let pin = bound["server_pin"].as_str().unwrap().replace(':', "");
    let first = json(&daemon.wait_for("pairing code for the first client"));
    let first = first["code"].as_str().unwrap().to_owned();
    assert!(first.starts_with(&format!("CA1-{pin}-")), "{first}");

    let output = ca_server()
        .args(["pair", "--socket", socket])
        .output()
        .expect("runs");
    assert!(output.status.success(), "{output:?}");
    let code = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    assert!(code.starts_with(&format!("CA1-{pin}-")), "{code}");
    assert_ne!(code, first, "a new code replaces the first");
    daemon.wait_for("pairing code issued");
    let (exit, rest) = daemon.terminate();
    assert_eq!(exit, Some(0), "clean exit\n{}", rest.join("\n"));
    assert!(
        rest.iter().all(|line| !line.contains(&code)),
        "the issued code is never logged"
    );
}

#[test]
fn pair_without_a_control_tls_listener_fails() {
    let dir = socket_dir("pair-off");
    let socket = dir.join("ca-server.sock");
    let socket = socket.to_str().expect("utf-8 path");
    let mut daemon = Daemon::start(
        &[
            "--webrtc-udp-listen",
            "127.0.0.1:0",
            "--webrtc-tcp-listen",
            "off",
            "--socket",
            socket,
        ],
        &[],
    );
    daemon.wait_for("\"event\":\"ready\"");
    let output = ca_server()
        .args(["pair", "--socket", socket])
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(1));
    let printed = String::from_utf8_lossy(&output.stdout);
    assert!(printed.contains("invalid_request"), "{printed}");
    let (exit, _rest) = daemon.terminate();
    assert_eq!(exit, Some(0));
}

#[test]
fn ctl_clients_lists_the_pins_adds_a_metrics_pin_and_removes_an_enrolled_one_for_good() {
    use std::io::Write as _;
    use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _, OpenOptionsExt as _};

    let dir = socket_dir("clients");
    let socket = dir.join("ca-server.sock");
    let socket = socket.to_str().expect("utf-8 path");
    let data = dir.join("data");
    let mut private = std::fs::DirBuilder::new();
    private.mode(0o700);
    private.create(&data).unwrap();
    private.create(data.join("clients")).unwrap();
    let pins = data.join("clients").join("pins");
    let fixed = "ba:78:16:bf:8f:01:cf:ea:41:41:40:de:5d:ae:22:23:b0:03:61:a3:96:17:7a:9c:b4:10:ff:61:f2:00:15:ad";
    let enrolled = ["11"; 32].join(":");
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&pins)
        .unwrap();
    writeln!(file, "{enrolled}").unwrap();
    drop(file);
    // Owned by the uid the daemon runs as: root drops to nobody.
    let meta = std::fs::metadata(&data).unwrap();
    let owner = if meta.uid() == 0 {
        (65534, 65534)
    } else {
        (meta.uid(), meta.gid())
    };
    for path in [data.join("clients"), pins.clone()] {
        std::os::unix::fs::chown(path, Some(owner.0), Some(owner.1)).unwrap();
    }
    let mut daemon = Daemon::start(
        &[
            "--webrtc-udp-listen",
            "127.0.0.1:0",
            "--webrtc-tcp-listen",
            "off",
            "--socket",
            socket,
            "--control-listen",
            "127.0.0.1:0",
            "--data-dir",
            data.to_str().expect("utf-8 path"),
        ],
        &[("CA_CONTROL_CLIENTS", fixed)],
    );
    daemon.wait_for("\"event\":\"ready\"");
    let ctl = |args: &[&str]| {
        ca_server()
            .args(["ctl", "--socket", socket, "--compact", "clients"])
            .args(args)
            .output()
            .expect("runs")
    };
    let printed = |output: &std::process::Output| -> serde_json::Value {
        serde_json::from_slice(&output.stdout).expect("JSON on stdout")
    };

    let output = ctl(&["list"]);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        printed(&output),
        serde_json::json!({ "clients": [
            { "pin": enrolled, "fixed": false, "role": "control", "connected": false },
            { "pin": fixed, "fixed": true, "role": "control", "connected": false },
        ] })
    );
    let output = ctl(&["remove", fixed]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert_eq!(printed(&output)["error"]["code"], "not_permitted");
    let output = ctl(&["remove", &"11".repeat(32)]);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(printed(&output), serde_json::json!({}));
    daemon.wait_for("control client removed");
    let output = ctl(&["list"]);
    assert_eq!(
        printed(&output)["clients"],
        serde_json::json!([{ "pin": fixed, "fixed": true, "role": "control", "connected": false }])
    );
    // A scraper's pin, as `openssl x509 -fingerprint -sha256` prints it:
    // enrolled as `metrics` on the socket, no restart.
    let scraper = ["AB"; 32].join(":");
    let output = ctl(&["add", &scraper, "metrics"]);
    assert!(output.status.success(), "{output:?}");
    daemon.wait_for("control client added");
    let output = ctl(&["add", fixed, "metrics"]);
    assert_eq!(printed(&output)["error"]["details"]["role"], "control");
    let output = ctl(&["add", &scraper, "admin"]);
    assert_eq!(printed(&output)["error"]["code"], "invalid_request");
    let output = ctl(&["list"]);
    assert_eq!(
        printed(&output)["clients"][0],
        serde_json::json!({ "pin": scraper.to_lowercase(), "fixed": false, "role": "metrics", "connected": false })
    );
    let (exit, rest) = daemon.terminate();
    assert_eq!(exit, Some(0), "clean exit\n{}", rest.join("\n"));
    assert_eq!(
        std::fs::read_to_string(&pins).unwrap(),
        format!("{} metrics\n", scraper.to_lowercase())
    );
}

#[test]
fn a_pin_in_both_client_lists_stops_the_start() {
    use std::os::unix::fs::DirBuilderExt as _;

    let dir = socket_dir("both-roles");
    let socket = dir.join("ca-server.sock");
    let data = dir.join("data");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&data)
        .unwrap();
    let pin = ["ab"; 32].join(":");
    let output = ca_server()
        .args([
            "serve",
            "--webrtc-udp-listen",
            "127.0.0.1:0",
            "--webrtc-tcp-listen",
            "off",
            "--socket",
            socket.to_str().expect("utf-8 path"),
            "--control-listen",
            "127.0.0.1:0",
            "--data-dir",
            data.to_str().expect("utf-8 path"),
            "--control-clients",
            &pin,
            "--metrics-clients",
            &pin,
        ])
        .output()
        .expect("runs");
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("is configured both as a control and as a metrics client"),
        "{output:?}"
    );
}

#[test]
fn settings_migrate_without_tls_and_a_newer_config_refuses_startup() {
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
