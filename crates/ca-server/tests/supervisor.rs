//! Drives the supervisor in-process against real workers: `stream/put`
//! with `preload` starts a `ca-server worker` running the fake source, the
//! stream goes live with its tracks, losing demand lingers then stops the
//! worker, a crashing worker is restarted with backoff, connection
//! attempts take turns under `sources.connect_concurrency`, a backchannel
//! probe among them, and shutdown stops everything within the budget; a
//! signaled source starts its worker without a host lookup and, with no
//! client subscribing to its signaling within the wait, backs off
//! unreachable.
//! Needs the `source-fake` feature (on with `--all-features`).

#![cfg(feature = "source-fake")]
#![allow(
    clippy::missing_docs_in_private_items,
    clippy::arithmetic_side_effects,
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test code; the helpers outside #[test] functions panic on harness failures"
)]

use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use ca_api_types::command::parse_command;
use ca_api_types::info::{BuildInfo, LandlockInfo, SandboxInfo};
use ca_core::clock::{Clock, SystemClock};
use ca_core::registry::Registries;
use ca_core::test_util::{FakeSignaledSourceFactory, FakeSourceFactory};
use ca_supervisor::api::{ConnectionId, Event, Handler as _, Outcome};
use ca_supervisor::worker::WorkerConfig;
use ca_supervisor::{Environment, Identity, Limits, Settings, Supervisor};
use serde_json::{Value, json};
use tokio::sync::mpsc;

/// A supervisor whose workers are the built binary, with a short linger.
fn supervisor() -> Supervisor {
    supervisor_with(ca_supervisor::DEFAULT_CONNECT_CONCURRENCY)
}

/// [`supervisor`] allowing `connects` connection attempts at once.
fn supervisor_with(connects: NonZeroUsize) -> Supervisor {
    let settings = Settings {
        socket: PathBuf::from("/nonexistent/ca-server.sock"),
        owners: ca_supervisor::Owners::only(0),
        allow_uid: 0,
        control_tls: None,
        udp_listen: "[::]:18556".parse().unwrap(),
        tcp_listen: None,
        advertise: Vec::new(),
        limits: Limits {
            max_connections: 8,
            max_streams: 8,
            max_sessions: 256,
            max_sessions_per_stream: 16,
            session_grace: Duration::from_secs(10),
            worker_threads: 1,
            worker_address_space: 1 << 30,
            recordings: ca_supervisor::RecordingLimits::DEFAULT,
            live: ca_supervisor::LiveLimits::DEFAULT,
            hls: None,
        },
        linger: Duration::from_millis(200),
        connect_concurrency: connects,
        shutdown_budget: Duration::from_secs(2),
    };
    let mut registries = Registries::default();
    registries
        .sources
        .register(Arc::new(FakeSourceFactory::new(&["fake"])))
        .unwrap();
    registries
        .sources
        .register_signaled(Arc::new(FakeSignaledSourceFactory::new("fake-signaled")))
        .unwrap();
    let environment = Environment {
        registries,
        worker: WorkerConfig {
            binary: PathBuf::from(env!("CARGO_BIN_EXE_ca-server")),
            log_format: "json".into(),
            log_level: "debug".into(),
            worker_threads: 1,
            worker_address_space: 1 << 30,
            max_sessions: 256,
            recordings: ca_supervisor::RecordingLimits::DEFAULT,
            live: ca_supervisor::LiveLimits::DEFAULT,
        },
        udp: None,
        front_door: None,
        identity: Identity {
            version: "0.0.0-test".into(),
            build: BuildInfo {
                target: "test".into(),
                rustc: "test".into(),
            },
            sandbox: SandboxInfo {
                uid: 0,
                gid: 0,
                no_new_privs: false,
                seccomp: ca_api_types::info::LayerStatus::Unavailable,
                landlock: LandlockInfo {
                    fs: ca_api_types::info::LayerStatus::Unavailable,
                    net: ca_api_types::info::LayerStatus::Unavailable,
                    abi: 0,
                },
                notes: vec![],
            },
        },
    };
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    Supervisor::new(settings, environment, clock)
}

async fn call(supervisor: &Supervisor, command: Value) -> Outcome {
    let command = parse_command(&command.to_string()).expect("a command");
    supervisor.handle(ConnectionId(1), command).await
}

fn result(outcome: Outcome) -> Value {
    match outcome {
        Outcome::Result(value) => value,
        Outcome::Error(err) => panic!("error {err}"),
        Outcome::Subscribed(_) | Outcome::SubscribedWith { .. } => panic!("subscription"),
    }
}

fn subscription(outcome: Outcome) -> mpsc::Receiver<Event> {
    match outcome {
        Outcome::Subscribed(rx) => rx,
        other => panic!("not a subscription: {other:?}"),
    }
}

/// The next `stream` event's state, skipping nothing: every change counts.
async fn next_state(events: &mut mpsc::Receiver<Event>) -> (String, Option<String>) {
    let event = events.recv().await.expect("an event").payload;
    assert_eq!(event["type"], "stream", "{event}");
    (
        event["state"].as_str().unwrap().to_owned(),
        event["last_error"]["code"].as_str().map(str::to_owned),
    )
}

fn put(stream_id: &str, options: &Value, preload: bool) -> Value {
    json!({ "id": 1, "type": "stream/put", "stream_id": stream_id,
            "sources": [ca_testing::source("fake://127.0.0.1/", options.clone())], "preload": preload })
}

#[tokio::test]
async fn preload_starts_a_worker_that_goes_live_and_linger_stops_it() {
    let s = supervisor();
    let mut events = subscription(call(&s, json!({ "id": 1, "type": "stream/subscribe" })).await);
    assert_eq!(
        result(call(&s, put("front", &json!({}), true)).await)["created"],
        true
    );
    for expected in ["idle", "connecting", "live"] {
        assert_eq!(next_state(&mut events).await.0, expected);
    }
    let front = result(
        call(
            &s,
            json!({ "id": 2, "type": "stream/get", "stream_id": "front" }),
        )
        .await,
    );
    assert_eq!(front["state"], "live");
    assert_eq!(front["last_error"], Value::Null);
    assert_eq!(front["tracks"][0]["id"], "v0");
    assert_eq!(front["tracks"][0]["codec"], "h264");
    assert_eq!(front["tracks"][0]["kind"], "video");
    // The fake source's H.264 track carries no SPS: neither its
    // `profile-level-id` nor its picture is known, and it has no audio
    // parameters.
    for field in [
        "profile_level_id",
        "width",
        "height",
        "sample_rate",
        "channels",
    ] {
        assert!(front["tracks"][0].get(field).is_none(), "{field}: {front}");
    }
    let worker = &front["sources"][0]["connection"]["worker"];
    assert!(worker["pid"].as_u64().unwrap() > 0, "{front}");
    assert_eq!(worker["restarts"], 0);
    // No demand: the linger runs, then the worker is stopped.
    assert_eq!(
        result(call(&s, put("front", &json!({}), false)).await)["created"],
        false
    );
    assert_eq!(next_state(&mut events).await.0, "draining");
    assert_eq!(next_state(&mut events).await.0, "idle");
    let front = result(
        call(
            &s,
            json!({ "id": 3, "type": "stream/get", "stream_id": "front" }),
        )
        .await,
    );
    assert_eq!(front["sources"][0]["connection"]["worker"], Value::Null);
    // Demand within the next linger would have kept it; here it restarts.
    result(call(&s, put("front", &json!({}), true)).await);
    for expected in ["connecting", "live"] {
        assert_eq!(next_state(&mut events).await.0, expected);
    }
    result(
        call(
            &s,
            json!({ "id": 4, "type": "stream/delete", "stream_id": "front" }),
        )
        .await,
    );
    assert_eq!(
        events.recv().await.unwrap().payload["type"],
        "stream_removed"
    );
    s.shutdown().await;
}

/// A signaled source, named by its protocol, starts its worker without a
/// host lookup (it has no address), and with no control-API client
/// subscribing to its signaling the supervisor refuses its open once it
/// waited 10 s for one: the source's attempt ends unreachable, and the
/// stream backs off with that as its last error.
#[tokio::test]
async fn a_signaled_source_without_a_signaling_client_backs_off_unreachable() {
    let s = supervisor();
    let mut events = subscription(call(&s, json!({ "id": 1, "type": "stream/subscribe" })).await);
    let put = json!({ "id": 2, "type": "stream/put", "stream_id": "door",
        "sources": [{ "protocol": "fake-signaled" }], "preload": true });
    assert_eq!(result(call(&s, put).await)["created"], true);
    let mut states = Vec::new();
    let error = loop {
        let (state, error) = next_state(&mut events).await;
        if state == "backoff" {
            break error;
        }
        states.push(state);
    };
    assert_eq!(states, ["idle", "connecting"]);
    assert_eq!(error.as_deref(), Some("source_unreachable"));
    let door = result(
        call(
            &s,
            json!({ "id": 3, "type": "stream/get", "stream_id": "door" }),
        )
        .await,
    );
    let message = door["last_error"]["message"].as_str().unwrap();
    assert!(
        message.contains("no_signaling_client") && !message.contains("resolving"),
        "{door}"
    );
    // The worker runs on, backing off: only its source failed.
    let worker = &door["sources"][0]["connection"]["worker"];
    assert!(worker["pid"].as_u64().unwrap() > 0, "{door}");
    s.shutdown().await;
}

#[tokio::test]
async fn rfc3550_6_4_1_stream_get_reports_the_sync_tracks_have_now() {
    // The fake camera's Sender Reports start a second after it went live
    // (RFC 3550 §6.4.1): the tracks were announced mapping by arrival,
    // and map from the reports soon after.
    let s = supervisor();
    let mut events = subscription(call(&s, json!({ "id": 1, "type": "stream/subscribe" })).await);
    result(call(&s, put("front", &json!({ "audio": "aac_drifting" }), true)).await);
    for expected in ["idle", "connecting", "live"] {
        assert_eq!(next_state(&mut events).await.0, expected);
    }
    let clock = SystemClock;
    let deadline = clock.now() + Duration::from_secs(10);
    let front = loop {
        let front = result(
            call(
                &s,
                json!({ "id": 2, "type": "stream/get", "stream_id": "front" }),
            )
            .await,
        );
        let syncs: Vec<&str> = front["tracks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|track| track["sync"].as_str().unwrap())
            .collect();
        if syncs == ["sender_reports", "sender_reports"] {
            break front;
        }
        assert!(clock.now() < deadline, "still {syncs:?}: {front}");
        clock.sleep(Duration::from_millis(50)).await;
    };
    // ISO/IEC 14496-3 §1.6.2.1: the AAC track's rate and channels, from
    // its `AudioSpecificConfig`.
    let audio = &front["tracks"][1];
    assert_eq!(
        (&audio["codec"], &audio["sample_rate"], &audio["channels"]),
        (&json!("aac_lc"), &json!(16_000), &json!(1)),
        "{front}"
    );
    assert!(audio.get("width").is_none(), "{front}");
    s.shutdown().await;
}

#[tokio::test]
async fn a_crashing_worker_is_restarted_with_backoff_and_shutdown_stops_it() {
    let s = supervisor();
    let mut events = subscription(call(&s, json!({ "id": 1, "type": "stream/subscribe" })).await);
    result(call(&s, put("crash", &json!({ "crash": true }), true)).await);
    assert_eq!(next_state(&mut events).await.0, "idle");
    assert_eq!(next_state(&mut events).await.0, "connecting");
    // The fake source aborts the worker right after going live; whether the
    // `live` report races ahead of the exit or not, the crash is seen.
    let (state, error) = loop {
        let next = next_state(&mut events).await;
        if next.0 != "live" {
            break next;
        }
    };
    assert_eq!(
        (state.as_str(), error.as_deref()),
        ("restarting", Some("worker_crashed"))
    );
    let crash = result(
        call(
            &s,
            json!({ "id": 2, "type": "stream/get", "stream_id": "crash" }),
        )
        .await,
    );
    assert_eq!(crash["last_error"]["code"], "worker_crashed");
    assert_eq!(crash["sources"][0]["connection"]["worker"], Value::Null);
    // After the 0.5 s backoff a new worker is started.
    assert_eq!(next_state(&mut events).await.0, "connecting");
    let metrics = result(call(&s, json!({ "id": 3, "type": "metrics/get" })).await);
    assert!(
        metrics["worker_restarts"].as_u64().unwrap() >= 1,
        "{metrics}"
    );
    s.shutdown().await;
}

#[tokio::test]
async fn with_one_connect_permit_two_preloaded_cameras_connect_one_at_a_time() {
    let s = supervisor_with(NonZeroUsize::MIN);
    let mut events = subscription(call(&s, json!({ "id": 1, "type": "stream/subscribe" })).await);
    // Each camera takes 400 ms to go live; one permit means the attempt
    // that waits starts only once the other is live.
    for (stream, port) in [("first", 1), ("second", 2)] {
        result(
            call(
                &s,
                json!({ "id": 1, "type": "stream/put", "stream_id": stream,
                        "sources": [ca_testing::source(&format!("fake://127.0.0.1:{port}/"), json!({ "ready_after_ms": 400 }))],
                        "preload": true }),
            )
            .await,
        );
    }
    let mut live = Vec::new();
    while live.len() < 2 {
        let event = events.recv().await.expect("an event").payload;
        if event["state"] == "live" {
            live.push((
                event["stream_id"].as_str().unwrap().to_owned(),
                SystemClock.now(),
            ));
        }
    }
    assert_ne!(live[0].0, live[1].0, "{live:?}");
    let apart = live[1].1.saturating_duration_since(live[0].1);
    assert!(
        apart >= Duration::from_millis(300),
        "the second connected while the first held the permit: {apart:?}"
    );
    s.shutdown().await;
}

/// With one connect permit, a camera whose source probes its backchannel
/// goes live at once and then offers it: the probe asks for its permit
/// only once the tracks are ready, so it never waits for the permit its
/// own attempt holds until it is live, and gets that one then. A probe
/// that waited first would keep the attempt from going live until its
/// 30 s ready timeout.
#[tokio::test]
async fn with_one_connect_permit_a_camera_that_probes_its_backchannel_goes_live() {
    let s = supervisor_with(NonZeroUsize::MIN);
    let mut events = subscription(call(&s, json!({ "id": 1, "type": "stream/subscribe" })).await);
    result(call(&s, put("door", &json!({ "backchannel": "pcmu" }), true)).await);
    let live = async {
        loop {
            let (state, error) = next_state(&mut events).await;
            assert_eq!(error, None, "no attempt failed");
            if state == "live" {
                break;
            }
        }
    };
    tokio::select! {
        () = live => {}
        () = SystemClock.sleep(Duration::from_secs(10)) => panic!("not live within 10 s"),
    }
    let offered = async {
        loop {
            let door = result(
                call(
                    &s,
                    json!({ "id": 2, "type": "stream/get", "stream_id": "door" }),
                )
                .await,
            );
            if door["sources"][0]["backchannel"]["codec"] == "pcmu" {
                break;
            }
            SystemClock.sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::select! {
        () = offered => {}
        () = SystemClock.sleep(Duration::from_secs(10)) => panic!("the probe's offer never came"),
    }
    s.shutdown().await;
}

async fn camera_state(s: &Supervisor, stream: &str, expected: &str) -> Value {
    let clock = SystemClock;
    let deadline = clock.now() + Duration::from_secs(16);
    loop {
        let state = result(call(s, json!({"id":1,"type":"stream/get","stream_id":stream})).await);
        if state["state"] == expected {
            return state["sources"][0]["connection"]["worker"].clone();
        }
        assert!(clock.now() < deadline, "{stream}: {state}");
        clock.sleep(Duration::from_millis(20)).await;
    }
}

fn grouped(camera: &str, stream: &str, preload: bool) -> Value {
    json!({"id":1,"type":"stream/put","camera_id":camera,"stream_id":stream,
        "preload":preload,"sources":[ca_testing::source(&format!("fake://127.0.0.1/{stream}"),json!({}))]})
}

#[tokio::test]
async fn grouped_demand_stops_either_source_and_the_last_release_stops_the_camera() {
    let s = supervisor();
    for id in ["main", "sub"] {
        result(call(&s, grouped("front", id, false)).await);
        assert!(camera_state(&s, id, "idle").await.is_null());
    }
    result(call(&s, grouped("front", "sub", true)).await);
    let pid = camera_state(&s, "sub", "live").await["pid"].clone();
    assert!(pid.is_number());
    SystemClock.sleep(Duration::from_millis(100)).await;
    result(call(&s, grouped("front", "main", true)).await);
    assert_eq!(camera_state(&s, "main", "live").await["pid"], pid);
    let metrics = result(call(&s, json!({"id":2,"type":"metrics/get"})).await);
    assert_eq!(metrics["workers"].as_object().unwrap().len(), 1);
    for (stop, keep) in [("sub", "main"), ("main", "sub")] {
        result(call(&s, grouped("front", stop, false)).await);
        assert!(camera_state(&s, stop, "idle").await.is_null());
        assert_eq!(camera_state(&s, keep, "live").await["pid"], pid);
        let metrics = result(call(&s, json!({"id":2,"type":"metrics/get"})).await);
        let worker = metrics["workers"]
            .as_object()
            .unwrap()
            .values()
            .next()
            .unwrap();
        assert!(worker["uptime_ms"].as_u64().unwrap() >= 100);
        assert_eq!(worker["restarts"], 0);
        result(call(&s, grouped("front", stop, true)).await);
        assert_eq!(camera_state(&s, stop, "live").await["pid"], pid);
    }
    for id in ["main", "sub"] {
        result(call(&s, grouped("front", id, false)).await);
        assert!(camera_state(&s, id, "idle").await.is_null());
    }
    let proc = PathBuf::from(format!("/proc/{pid}"));
    for _ in 0..200 {
        if !proc.exists() {
            break;
        }
        SystemClock.sleep(Duration::from_millis(20)).await;
    }
    assert!(!proc.exists());
    s.shutdown().await;
}

#[tokio::test]
async fn shutdown_reaps_a_frozen_ready_camera_before_returning() {
    use rustix::process::{Pid, Signal, kill_process};
    let s = supervisor();
    for stream in ["main", "sub"] {
        result(call(&s, grouped("front", stream, true)).await);
    }
    let pid = camera_state(&s, "main", "live").await["pid"]
        .as_i64()
        .unwrap();
    assert_eq!(camera_state(&s, "sub", "live").await["pid"], pid);
    let process = Pid::from_raw(i32::try_from(pid).unwrap()).unwrap();
    kill_process(process, Signal::STOP).unwrap();
    s.shutdown().await;
    let alive = PathBuf::from(format!("/proc/{pid}")).exists();
    if alive {
        let _cleanup = kill_process(process, Signal::KILL);
    }
    assert!(!alive, "the frozen camera was not reaped during shutdown");
}

#[tokio::test]
async fn grouped_crash_and_silence_restart_only_the_affected_camera() {
    use rustix::process::{Pid, Signal, kill_process};
    let s = supervisor();
    for (camera, stream) in [("front", "main"), ("front", "sub"), ("rear", "other")] {
        result(call(&s, grouped(camera, stream, true)).await);
    }
    let other = camera_state(&s, "other", "live").await["pid"].clone();
    for signal in [Signal::KILL, Signal::STOP] {
        let pid = camera_state(&s, "main", "live").await["pid"].clone();
        assert_ne!(pid, other);
        assert_eq!(camera_state(&s, "sub", "live").await["pid"], pid);
        kill_process(
            Pid::from_raw(i32::try_from(pid.as_u64().unwrap()).unwrap()).unwrap(),
            signal,
        )
        .unwrap();
        camera_state(&s, "main", "restarting").await;
        let next = camera_state(&s, "main", "live").await;
        assert_ne!(next["pid"], pid);
        assert_eq!(camera_state(&s, "sub", "live").await["pid"], next["pid"]);
        assert_eq!(camera_state(&s, "other", "live").await["pid"], other);
    }
    let metrics = result(call(&s, json!({"id":2,"type":"metrics/get"})).await);
    assert_eq!(metrics["worker_restarts"], 2);
    let previous = camera_state(&s, "main", "live").await;
    assert_eq!(previous["restarts"], 2);
    assert!(previous["last_crash"].is_string());
    result(call(&s, grouped("front", "late", true)).await);
    assert_eq!(
        camera_state(&s, "late", "live").await["pid"],
        previous["pid"]
    );
    for id in ["main", "sub"] {
        result(call(&s, grouped("front", id, false)).await);
        camera_state(&s, id, "idle").await;
    }
    let late = camera_state(&s, "late", "live").await;
    assert_eq!(late["restarts"], 2);
    assert_eq!(late["last_crash"], previous["last_crash"]);
    let metrics = result(call(&s, json!({"id":2,"type":"metrics/get"})).await);
    let workers = metrics["workers"].as_object().unwrap();
    assert_eq!(
        workers.values().find(|w| w["pid"] == late["pid"]).unwrap()["restarts"],
        2
    );
    assert_eq!(camera_state(&s, "other", "live").await["restarts"], 0);
    s.shutdown().await;
}

#[tokio::test]
async fn grouped_source_failure_leaves_its_sibling_and_another_camera_live() {
    let s = supervisor();
    result(call(&s, grouped("front", "main", true)).await);
    result(call(&s, grouped("rear", "other", true)).await);
    let main = camera_state(&s, "main", "live").await;
    let other = camera_state(&s, "other", "live").await;
    result(
        call(
            &s,
            json!({"id":2,"type":"stream/put","stream_id":"sub",
        "camera_id":"front","sources":[{"protocol":"fake-signaled"}],"preload":true}),
        )
        .await,
    );
    let failed = camera_state(&s, "sub", "backoff").await;
    assert_eq!(failed["pid"], main["pid"]);
    assert_eq!(camera_state(&s, "main", "live").await["pid"], main["pid"]);
    assert_eq!(camera_state(&s, "other", "live").await["pid"], other["pid"]);
    s.shutdown().await;
}

#[tokio::test]
async fn changing_only_the_camera_id_moves_a_source_between_workers() {
    let s = supervisor();
    result(call(&s, grouped("front", "main", true)).await);
    result(call(&s, grouped("rear", "other", true)).await);
    let main = camera_state(&s, "main", "live").await;
    let rear = camera_state(&s, "other", "live").await;
    assert_ne!(main["pid"], rear["pid"]);
    result(call(&s, grouped("rear", "main", true)).await);
    assert_eq!(camera_state(&s, "main", "live").await["pid"], rear["pid"]);
    s.shutdown().await;
}

#[tokio::test]
async fn adding_a_new_camera_port_replaces_the_sandbox_for_both_sources() {
    let s = supervisor();
    result(call(&s, grouped("front", "main", true)).await);
    let original = camera_state(&s, "main", "live").await;
    let mut sub = grouped("front", "sub", true);
    sub["sources"][0] = ca_testing::source("fake://127.0.0.1:554/sub", json!({}));
    result(call(&s, sub).await);
    let next = camera_state(&s, "sub", "live").await;
    assert_ne!(original["pid"], next["pid"]);
    assert_eq!(camera_state(&s, "main", "live").await["pid"], next["pid"]);
    s.shutdown().await;
}
