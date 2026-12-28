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

    fn child_pid(line: &str) -> Pid {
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
