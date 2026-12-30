//! Exercise the synchronous main process and both real child runtimes.
#![allow(
    clippy::arithmetic_side_effects,
    clippy::missing_docs_in_private_items,
    reason = "test code"
)]

mod common;

#[cfg(test)]
mod tests {
    use super::common::{self, Daemon, SocketDir, json, socket_dir};
    use ca_core::clock::{Clock, SystemClock};
    use rustix::process::{Pid, Signal, kill_process, test_kill_process};
    use std::time::Duration;

    fn launch(name: &str) -> (SocketDir, Daemon, Pid, Pid) {
        let dir = socket_dir(name);
        let path = dir.join("server.toml");
        std::fs::write(
            &path,
            format!("socket = '{}'", dir.join("control.sock").display()),
        )
        .unwrap();
        let mut daemon = Daemon::start(
            &[
                "--user",
                "65532",
                "--group",
                "65531",
                "--config",
                path.to_str().unwrap(),
                "--webrtc-udp-listen",
                "127.0.0.1:0",
                "--webrtc-tcp-listen",
                "off",
            ],
            &[],
        );
        let media = child_pid(&daemon.first("ca-server starting"));
        let core = child_pid(&daemon.first("core services ready"));
        daemon.first("supervisor ready");
        let policy = json(&daemon.first("sandbox applied"));
        let credentials = json(&daemon.first("core credentials applied"));
        assert_eq!(credentials["target_uid"], 65532);
        assert_eq!(credentials["target_gid"], 65531);
        assert_eq!(credentials["uid"], policy["uid"]);
        assert_eq!(credentials["gid"], policy["gid"]);
        assert_ne!(core, media);
        assert_ne!(media, daemon.pid());
        assert_ne!(core, daemon.pid());
        for pid in [core, media, daemon.pid()] {
            common::assert_thp_disabled(u32::try_from(pid.as_raw_pid()).unwrap());
        }
        // A restart must use the original configuration.
        std::fs::remove_file(path).unwrap();
        (dir, daemon, media, core)
    }

    pub(super) fn child_pid(line: &str) -> Pid {
        let raw = json(line)["spans"][0]["pid"].as_i64().unwrap();
        Pid::from_raw(i32::try_from(raw).unwrap()).unwrap()
    }

    fn restart(role: &str, signal: Signal) {
        let (_dir, mut daemon, media, core) = launch(&format!("{role}-{}", signal.as_raw()));
        let (target, sibling) = if role == "core" {
            (core, media)
        } else {
            (media, core)
        };
        kill_process(target, signal).unwrap();
        if signal == Signal::STOP {
            let warning = json(&daemon.wait_for("heartbeat timeout"));
            assert_eq!(warning["pid"], target.as_raw_pid());
        }
        let ready = if role == "core" {
            "core services ready"
        } else {
            "supervisor ready"
        };
        let mut started = None;
        let mut running = None;
        while started.is_none() || running.is_none() {
            let line = daemon.wait_for_any(&["child started", ready]);
            if line.contains(ready) {
                running = Some(child_pid(&line));
            } else {
                let event = json(&line);
                if event["restarts"] == 0 {
                    continue;
                }
                assert_eq!(event["role"], role);
                assert_eq!(event["restarts"], 1);
                started = Pid::from_raw(i32::try_from(event["pid"].as_i64().unwrap()).unwrap());
            }
        }
        assert_eq!(started, running);
        assert_ne!(running, Some(target));
        assert!(test_kill_process(target).is_err());
        test_kill_process(sibling).unwrap();
        let (exit, lines) = daemon.stop(if role == "core" {
            Signal::INT
        } else {
            Signal::TERM
        });
        assert_eq!(exit, Some(0));
        let (expected_core, reason) = if role == "core" {
            (running.unwrap(), "sigint")
        } else {
            (core, "sigterm")
        };
        assert!(
            lines
                .iter()
                .any(|line| line.contains("core services stopped")
                    && json(line)["reason"] == reason
                    && child_pid(line) == expected_core),
            "{lines:?}"
        );
        assert!(
            !lines
                .iter()
                .any(|line| line.contains("shutdown deadline expired"))
        );
        let stopped: Vec<_> = lines
            .iter()
            .filter(|line| line.contains("child stopped"))
            .map(|line| json(line)["role"].clone())
            .collect();
        assert_eq!(stopped, ["core", "supervisor"]);
    }

    #[test]
    fn main_and_children_disable_core_dumps() {
        let (_dir, daemon, media, core) = launch("dump-protection");
        let can_trace = rustix::thread::capabilities(None)
            .unwrap()
            .effective
            .contains(rustix::thread::CapabilitySet::SYS_PTRACE);
        for pid in [daemon.pid(), media, core] {
            let proc = format!("/proc/{}", pid.as_raw_pid());
            let limits = std::fs::read_to_string(format!("{proc}/limits")).unwrap();
            let limit = limits
                .lines()
                .find_map(|line| line.strip_prefix("Max core file size"))
                .unwrap();
            assert_eq!(
                limit.split_whitespace().take(2).collect::<Vec<_>>(),
                ["0", "0"],
                "{proc}"
            );
            // proc_pid_environ(5) checks dumpability unless the caller
            // can bypass the ptrace access check. Never read the contents.
            if !can_trace {
                assert_eq!(
                    std::fs::File::open(format!("{proc}/environ"))
                        .unwrap_err()
                        .kind(),
                    std::io::ErrorKind::PermissionDenied,
                    "{proc}"
                );
            }
        }
        assert_eq!(daemon.terminate().0, Some(0));
    }

    #[test]
    fn a_core_crash_spares_the_supervisor() {
        restart("core", Signal::KILL);
    }

    #[test]
    fn a_supervisor_crash_spares_core_services() {
        restart("supervisor", Signal::KILL);
    }

    #[test]
    fn a_frozen_core_runtime_goes_silent() {
        restart("core", Signal::STOP);
    }

    #[test]
    fn a_frozen_supervisor_runtime_goes_silent() {
        restart("supervisor", Signal::STOP);
    }

    #[test]
    fn supervisor_exit_kills_a_worker_blocked_before_sandbox_setup() {
        use std::io::{self, Write as _};
        use std::os::unix::process::{CommandExt as _, ExitStatusExt as _};

        let (_dir, mut daemon, media, core) = launch("early-worker");
        // Fill stderr so the worker cannot pass its first log, before
        // PR_SET_PDEATHSIG. Launch it in the real supervisor's group from
        // the test so we can collect its exact exit status.
        let (_reader, mut writer) = io::pipe().unwrap();
        rustix::io::ioctl_fionbio(&writer, true).unwrap();
        loop {
            match writer.write(&[0; 4096]) {
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) => panic!("{error}"),
            }
        }
        rustix::io::ioctl_fionbio(&writer, false).unwrap();
        let mut worker = common::ca_server()
            .arg("worker")
            .process_group(media.as_raw_pid())
            .stderr(writer)
            .spawn()
            .unwrap();
        kill_process(media, Signal::KILL).unwrap();
        daemon.wait_for("supervisor ready");
        let status = worker.try_wait().unwrap();
        if status.is_none() {
            worker.kill().unwrap();
            worker.wait().unwrap();
        }
        assert_eq!(status.unwrap().signal(), Some(Signal::KILL.as_raw()));
        test_kill_process(core).unwrap();
        assert_eq!(daemon.terminate().0, Some(0));
    }

    #[test]
    fn a_slow_supervisor_can_finish_shutdown_without_sigkill() {
        let (_dir, mut daemon, media, _core) = launch("slow-stop");
        kill_process(media, Signal::STOP).unwrap();
        kill_process(daemon.pid(), Signal::TERM).unwrap();
        for role in ["core", "supervisor"] {
            assert_eq!(json(&daemon.wait_for("stopping child"))["role"], role);
        }
        // Hold the supervisor past the old four-second deadline, then
        // let it handle the pending SIGTERM and finish normally.
        let start = SystemClock.now();
        while SystemClock.now().duration_since(start) < Duration::from_secs(5) {
            std::thread::park_timeout(Duration::from_millis(50));
        }
        kill_process(media, Signal::CONT).unwrap();
        let (status, lines) = daemon.exit();
        assert_eq!(status, Some(0));
        assert!(
            lines.iter().any(
                |line| line.contains("supervisor stopped") && json(line)["reason"] == "sigterm"
            )
        );
        assert!(
            !lines
                .iter()
                .any(|line| line.contains("shutdown deadline expired"))
        );
    }

    #[tokio::test]
    async fn a_backpressured_websocket_can_reach_its_close_deadline_before_core_exits() {
        use futures_util::{SinkExt as _, StreamExt as _};
        use tokio_tungstenite::tungstenite::Message;
        let (dir, mut daemon, _, _) = launch("slow-client");
        let stream = tokio::net::UnixStream::connect(dir.join("control.sock"))
            .await
            .unwrap();
        let (mut ws, _) = tokio_tungstenite::client_async("ws://camera-assistant/v0/ws", stream)
            .await
            .unwrap();
        assert!(ws.next().await.unwrap().unwrap().is_text());
        // Leave the large schema replies unread until the outbox closes.
        for id in 1..=32 {
            let request = serde_json::json!({"id":id,"type":"schema"});
            ws.send(Message::Text(request.to_string().into()))
                .await
                .unwrap();
        }
        daemon.wait_for("outbound queue overflowed");
        let (status, lines) = daemon.terminate();
        assert_eq!(status, Some(0));
        assert!(
            lines
                .iter()
                .any(|line| line.contains("peer did not take the close frame"))
        );
        assert!(
            lines
                .iter()
                .any(|line| line.contains("core services stopped"))
        );
        assert!(
            !lines
                .iter()
                .any(|line| line.contains("shutdown deadline expired"))
        );
        drop(ws);
    }

    #[test]
    fn two_frozen_children_share_the_container_stop_budget() {
        let (_dir, daemon, media, core) = launch("both-frozen");
        for pid in [media, core] {
            kill_process(pid, Signal::STOP).unwrap();
        }
        let start = SystemClock.now();
        let (status, lines) = daemon.terminate();
        assert!(SystemClock.now().duration_since(start) < Duration::from_secs(15));
        assert_eq!(status, Some(0));
        let expired: Vec<_> = lines
            .iter()
            .filter(|line| line.contains("shutdown deadline expired"))
            .map(|line| json(line)["role"].clone())
            .collect();
        assert_eq!(expired, ["core", "supervisor"]);
        for pid in [media, core] {
            assert!(test_kill_process(pid).is_err());
        }
    }

    #[test]
    fn a_frozen_core_cannot_prevent_supervisor_shutdown() {
        let (_dir, daemon, media, core) = launch("stop-frozen");
        kill_process(core, Signal::STOP).unwrap();
        let start = SystemClock.now();
        let (status, lines) = daemon.terminate();
        assert!(SystemClock.now().duration_since(start) < Duration::from_secs(15));
        assert_eq!(status, Some(0));
        assert!(
            lines
                .iter()
                .any(|line| line.contains("shutdown deadline expired"))
        );
        assert!(lines.iter().any(|line| line.contains("supervisor stopped")));
        assert!(test_kill_process(media).is_err());
        assert!(test_kill_process(core).is_err());
    }

    #[test]
    fn a_busy_media_port_refuses_supervisor_startup() {
        let dir = socket_dir("media-refused");
        let busy = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = busy.local_addr().unwrap().to_string();
        let socket = dir.join("control.sock");
        let daemon = Daemon::start(
            &[
                "--socket",
                socket.to_str().unwrap(),
                "--webrtc-udp-listen",
                &addr,
                "--webrtc-tcp-listen",
                "off",
            ],
            &[],
        );
        let (status, lines) = daemon.exit();
        assert_eq!(status, Some(1));
        assert!(
            lines
                .iter()
                .any(|line| line.contains("supervisor startup failed"))
        );
    }

    #[test]
    fn a_bind_refusal_fails_initial_startup() {
        let dir = socket_dir("refused");
        let socket = dir.join("control.sock");
        std::fs::write(&socket, "keep").unwrap();
        let daemon = Daemon::start(&["--socket", socket.to_str().unwrap()], &[]);
        let (status, lines) = daemon.exit();
        assert_eq!(status, Some(1));
        assert!(
            lines
                .iter()
                .any(|line| line.contains("core startup failed"))
        );
        assert_eq!(std::fs::read_to_string(socket).unwrap(), "keep");
    }

    #[test]
    fn both_children_die_with_main() {
        // The last log descriptor closes before the kernel finishes exit.
        // Wait on stable process handles, independent of external reaping.
        use rustix::event::{PollFd, PollFlags, Timespec, poll};
        use rustix::process::{PidfdFlags, pidfd_open};
        let (_dir, daemon, media, core) = launch("parent-death");
        let handles = [core, media].map(|pid| pidfd_open(pid, PidfdFlags::empty()).unwrap());
        let (status, _) = daemon.stop(Signal::KILL);
        assert_eq!(status, None);
        let timeout = Timespec::try_from(Duration::from_secs(2)).unwrap();
        for handle in handles {
            let mut fds = [PollFd::new(&handle, PollFlags::IN)];
            assert_eq!(poll(&mut fds, Some(&timeout)).unwrap(), 1);
            assert!(fds[0].revents().contains(PollFlags::IN));
        }
    }

    #[cfg(feature = "source-fake")]
    #[test]
    fn a_worker_orphaned_by_supervisor_death_is_reaped_by_main() {
        let (dir, mut daemon, media, _core) = launch("orphan");
        let worker = start_worker(&dir, &mut daemon);
        kill_process(media, Signal::KILL).unwrap();
        let reaped = json(&daemon.wait_for("reaped orphan"));
        assert_eq!(reaped["pid"], worker.as_raw_pid());
        assert!(test_kill_process(worker).is_err());
        assert_eq!(daemon.terminate().0, Some(0));
    }

    #[cfg(feature = "source-fake")]
    fn start_worker(dir: &SocketDir, daemon: &mut Daemon) -> Pid {
        let result = common::ca_server()
            .args(["ctl", "--socket"])
            .arg(dir.join("control.sock"))
            .args([
                "stream",
                "put",
                "front",
                "--url",
                "fake://127.0.0.1/",
                "--preload",
            ])
            .output()
            .unwrap();
        assert!(result.status.success(), "{result:?}");
        let pid = child_pid(&daemon.wait_for("worker starting"));
        daemon.wait_for("worker ready");
        pid
    }

    #[cfg(feature = "source-fake")]
    #[test]
    fn restarted_supervisor_can_launch_workers_after_an_upgrade() {
        let dir = socket_dir("upgrade");
        let binary = dir.join("ca-server");
        std::fs::copy(env!("CARGO_BIN_EXE_ca-server"), &binary).unwrap();
        let mut daemon = Daemon::start_at(
            &binary,
            &[
                "--socket",
                dir.join("control.sock").to_str().unwrap(),
                "--webrtc-udp-listen",
                "127.0.0.1:0",
                "--webrtc-tcp-listen",
                "off",
            ],
            &[],
        );
        let media = child_pid(&daemon.first("ca-server starting"));
        daemon.first("supervisor ready");
        let next = dir.join("replacement");
        std::fs::write(&next, "replacement").unwrap();
        std::fs::rename(next, binary).unwrap();
        kill_process(media, Signal::KILL).unwrap();
        daemon.wait_for("supervisor ready");
        start_worker(&dir, &mut daemon);
        assert_eq!(daemon.terminate().0, Some(0));
    }

    #[cfg(feature = "source-fake")]
    #[test]
    fn forced_shutdown_reaps_the_supervisors_worker_within_the_container_timeout() {
        let (dir, mut daemon, media, core) = launch("forced-stop");
        let worker = start_worker(&dir, &mut daemon);
        for pid in [media, core] {
            kill_process(pid, Signal::STOP).unwrap();
        }
        let start = SystemClock.now();
        let (status, lines) = daemon.terminate();
        assert!(SystemClock.now().duration_since(start) < Duration::from_secs(15));
        assert_eq!(status, Some(0), "{lines:?}");
        assert!(
            lines
                .iter()
                .any(|line| line.contains("reaped orphan")
                    && json(line)["pid"] == worker.as_raw_pid())
        );
        assert!(test_kill_process(worker).is_err());
    }
}

#[cfg(test)]
mod health {
    use super::common::{Daemon, json, socket_dir};
    use ca_core::clock::{Clock, SystemClock};
    use futures_util::{SinkExt as _, StreamExt as _};
    use rustix::process::{Signal, kill_process};
    use serde_json::{Value, json};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::TcpStream;
    use tokio_tungstenite::{
        WebSocketStream,
        tungstenite::{Message, client::IntoClientRequest},
    };

    type Client = WebSocketStream<TcpStream>;

    async fn call(ws: &mut Client, command: &str, args: Value) -> Value {
        let request = json!({"message_id":"1","command":command,"args":args});
        ws.send(Message::text(request.to_string())).await.unwrap();
        let reply = json(ws.next().await.unwrap().unwrap().to_text().unwrap());
        assert!(reply.get("result").is_some(), "{command} failed");
        reply["result"].clone()
    }

    async fn request(address: &str, path: &str, token: &str) -> String {
        let mut socket = TcpStream::connect(address).await.unwrap();
        let req = format!(
            "GET {path} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
        );
        socket.write_all(req.as_bytes()).await.unwrap();
        let mut response = String::new();
        socket.read_to_string(&mut response).await.unwrap();
        response
    }

    async fn login(address: &str) -> Client {
        let mut upgrade = format!("ws://{address}/ws").into_client_request().unwrap();
        upgrade
            .headers_mut()
            .insert("origin", "https://ha.example".parse().unwrap());
        upgrade
            .headers_mut()
            .insert("x-remote-user-id", "test-user".parse().unwrap());
        let (mut ws, _) =
            tokio_tungstenite::client_async(upgrade, TcpStream::connect(address).await.unwrap())
                .await
                .unwrap();
        ws.next().await.unwrap().unwrap();
        call(&mut ws, "auth/login", json!({})).await;
        ws
    }

    #[cfg(feature = "source-fake")]
    #[tokio::test]
    async fn camera_logs_follow_the_runtime_policy_across_core_restarts() {
        let dir = socket_dir("log-control");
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
        let address = json(&daemon.first("public API listening"))["address"]
            .as_str()
            .unwrap()
            .to_owned();
        let core = super::tests::child_pid(&daemon.first("core services ready"));
        daemon.first("supervisor ready");
        let mut ws = login(&address).await;
        call(
            &mut ws,
            "logs/set_level",
            json!({"level":"debug","overrides":{"worker":"off"}}),
        )
        .await;
        daemon.wait_for("log level changed");
        kill_process(core, Signal::KILL).unwrap();
        let address = json(&daemon.wait_for("public API listening"))["address"]
            .as_str()
            .unwrap()
            .to_owned();
        let mut ws = login(&address).await;
        let id = "0123456789abcdef0123456789abcdef";
        let put = json!({"type":"stream/put","stream_id":"main","camera_id":format!("{id}.{id}"),"preload":true,"sources":[{"protocol":"fake","url":"fake://127.0.0.1/main"}]});
        let submit = |request: &Value| {
            super::common::ca_server()
                .args(["ctl", "--socket"])
                .arg(&socket)
                .args(["--compact", "raw", &request.to_string()])
                .output()
                .unwrap()
        };
        let output = submit(&put);
        assert!(output.status.success(), "{output:?}");
        daemon.wait_for("worker ready");
        assert!(
            !daemon
                .startup_logs()
                .iter()
                .any(|line| line.contains("worker starting"))
        );
        let rejected = "fedcba9876543210fedcba9876543210";
        let mut conflict = put;
        conflict["camera_id"] = json!(format!("{rejected}.{id}"));
        conflict["stream_id"] = json!("conflict");
        let _reply = submit(&conflict);
        let refusal = "stream/put refused: the source is another stream's";
        assert_eq!(json(&daemon.wait_for(refusal))["camera_id"], rejected);
        call(&mut ws, "logs/set_level", json!({"level":"info"})).await;
        let check = async {
            loop {
                let lines = call(&mut ws, "logs/get", json!({})).await;
                let has = |msg: &str, camera: &str| {
                    lines
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|line| line["message"] == msg && line["camera_id"] == camera)
                };
                if has("camera worker started", id)
                    && has(refusal, rejected)
                    && lines.as_array().unwrap().iter().any(|line| {
                        line["target"] == "ca_worker"
                            && line["message"] == "log level changed"
                            && line["camera_id"] == id
                    })
                {
                    break;
                }
                SystemClock.sleep(Duration::from_millis(100)).await;
            }
        };
        tokio::select! {
            () = check => {},
            () = SystemClock.sleep(Duration::from_secs(6)) => panic!("camera logs did not reach core"),
        }
        drop(ws);
        assert_eq!(daemon.terminate().0, Some(0));
    }

    async fn supervisor(ws: &mut Client, state: &str) -> Value {
        loop {
            let items = call(ws, "health/get", json!({})).await;
            if let Some(item) = items
                .as_array()
                .unwrap()
                .iter()
                .find(|i| i["key"] == "process.supervisor" && i["state"] == state)
            {
                return item.clone();
            }
            SystemClock.sleep(Duration::from_millis(100)).await;
        }
    }

    #[tokio::test]
    async fn supervisor_outage_invalidates_metrics_until_the_replacement_reports() {
        let dir = socket_dir("health-control");
        let data = socket_dir("health-data");
        if rustix::process::geteuid().is_root() {
            std::os::unix::fs::chown(&*data, Some(65532), Some(65532)).unwrap();
        }
        let mut daemon = Daemon::start(
            &[
                "--user",
                "65532",
                "--group",
                "65532",
                "--socket",
                dir.join("control.sock").to_str().unwrap(),
                "--data-dir",
                data.to_str().unwrap(),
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
        let address = json(&daemon.first("public API listening"))["address"]
            .as_str()
            .unwrap()
            .to_owned();
        let media = super::tests::child_pid(&daemon.first("ca-server starting"));
        let check = async {
            let mut ws = login(&address).await;
            let issued = call(&mut ws, "auth/token_create", json!({"name":"scrape"})).await;
            let token = issued["token"].as_str().unwrap();
            let old = media.as_raw_pid();
            let before = supervisor(&mut ws, "ok").await;
            assert_eq!(before["numbers"]["pid"].as_f64(), Some(f64::from(old)));
            // Main is non-dumpable. Core needs the inherited rollup to
            // report its kernel memory without elevated privileges.
            let items = call(&mut ws, "health/get", json!({})).await;
            let main = items
                .as_array()
                .unwrap()
                .iter()
                .find(|item| item["key"] == "process.main")
                .unwrap();
            let numbers = &main["numbers"];
            assert_eq!(
                numbers["pid"].as_f64(),
                Some(f64::from(daemon.pid().as_raw_pid()))
            );
            let pss = numbers["pss_bytes"].as_f64().unwrap();
            assert!(pss > 0.0 && numbers["rss_bytes"].as_f64().unwrap() >= pss);
            let series = r#"ca_process_pid{role="supervisor"}"#;
            let initial = request(&address, "/v0/metrics", token).await;
            assert!(
                initial.starts_with("HTTP/1.1 200")
                    && initial.contains(&format!("{series} {old}\n"))
            );

            kill_process(media, Signal::STOP).unwrap();
            let down = supervisor(&mut ws, "error").await;
            assert!(down.get("numbers").is_none());
            let unavailable = request(&address, "/v0/metrics", token).await;
            assert!(unavailable.starts_with("HTTP/1.1 503") && !unavailable.contains(series));
            assert!(
                request(&address, "/health", token)
                    .await
                    .starts_with("HTTP/1.1 200")
            );

            let recovered = supervisor(&mut ws, "ok").await;
            let new = recovered["numbers"]["pid"].as_f64().unwrap();
            assert_ne!(new, f64::from(old));
            let fresh = request(&address, "/v0/metrics", token).await;
            assert!(
                fresh.starts_with("HTTP/1.1 200") && fresh.contains(&format!("{series} {new}\n"))
            );
            assert!(!fresh.contains(&format!("{series} {old}\n")));
        };
        tokio::select! {
            ()=check=>{},
            ()=SystemClock.sleep(Duration::from_secs(35))=>panic!("health did not follow supervisor recovery"),
        }
        assert_eq!(daemon.terminate().0, Some(0));
    }
}
