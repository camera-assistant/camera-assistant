//! Helpers owned by the core services runtime. Each role has one watchdog
//! and stays in core's process group so main can also clean up an exit
//! during exec, before the helper has armed its parent-death signal.

use std::collections::BTreeMap;
use std::io;
use std::process::{Command, Stdio};
use std::time::Duration;

use ca_core::clock::{Clock, SystemClock};
use rustix::process::{Pid, Signal, getpid, kill_process};

use crate::ShutdownReason;
use crate::tree::{TICK, delivered, start_heartbeat};
use crate::watchdog::{ChildHandle, Watchdog, end_with_parent};

/// Trusted command builders keyed by unique role. Pass the supplied core
/// PID to [`start`] in the helper. Leave its process group unchanged and
/// reserve stdout for heartbeats. Core inherits no server settings.
pub type Commands = BTreeMap<&'static str, fn(Pid) -> Command>;

/// Call from the helper's Tokio runtime after any credential changes,
/// before accepting work. Reject a parent lost during startup.
pub fn start(parent: Pid) -> io::Result<()> {
    end_with_parent(parent)?;
    start_heartbeat();
    Ok(())
}

/// A failure in one role must not end supervision of its siblings.
fn report(role: &str, operation: &str, result: io::Result<()>) {
    if let Err(error) = result {
        tracing::error!(role, operation, %error, "helper supervision failed");
    }
}

/// Poll from the core runtime's original thread. Retain ownership after
/// monitoring errors so a failed observation cannot start a duplicate.
pub(crate) async fn supervise(
    commands: Commands,
    health: crate::HealthSource,
    shutdown: impl Future<Output = ShutdownReason>,
) -> ShutdownReason {
    if commands.is_empty() {
        return shutdown.await;
    }
    let mut helpers: Vec<_> = commands
        .into_iter()
        .map(|(role, command)| (role, command, Watchdog::new(role)))
        .collect();
    tokio::pin!(shutdown);
    let mut delay = Duration::ZERO;
    let reason = loop {
        tokio::select! {
            biased;
            reason = &mut shutdown => break reason,
            () = SystemClock.sleep(delay) => {}
        }
        delay = TICK;
        for (role, command, watch) in &mut helpers {
            let result = watch.poll(&SystemClock, &mut |writer| {
                command(getpid())
                    .stdin(Stdio::null())
                    .stdout(writer)
                    .spawn()
            });
            if let Ok(Some(change)) = &result {
                health.helper(role, change);
            }
            report(role, "poll", result.map(drop));
        }
    };
    // Stop all live helpers concurrently while core drains API connections.
    futures_util::future::join_all(helpers.into_iter().filter_map(|(role, _, watch)| {
        let mut handle = watch.cancel()?;
        Some(async move {
            report(role, "stop", stop(role, &mut handle, kill_process).await);
        })
    }))
    .await;
    reason
}

/// Keep the pipe open through exit. Allow a second for orderly shutdown
/// and another half second to collect a forced exit. Main is the subreaper.
async fn stop(
    role: &str,
    handle: &mut ChildHandle,
    send: fn(Pid, Signal) -> rustix::io::Result<()>,
) -> io::Result<()> {
    let child = handle.child_mut();
    let pid = Pid::from_child(child);
    for (signal, budget) in [
        (Signal::TERM, Duration::from_secs(1)),
        (Signal::KILL, Duration::from_millis(500)),
    ] {
        tracing::info!(role, pid = child.id(), ?signal, "stopping helper");
        delivered(send(pid, signal))?;
        let start = SystemClock.now();
        loop {
            if let Some(status) = child.try_wait()? {
                tracing::info!(role, pid = child.id(), ?status, "helper stopped");
                return Ok(());
            }
            if SystemClock.now().saturating_duration_since(start) >= budget {
                break;
            }
            SystemClock.sleep(TICK).await;
        }
    }
    Err(io::Error::new(
        io::ErrorKind::TimedOut,
        "waiting for helper after SIGKILL",
    ))
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::arithmetic_side_effects,
        clippy::missing_docs_in_private_items,
        reason = "test code"
    )]

    use super::*;
    use crate::test_support::private_dir;
    use rustix::process::{PidfdFlags, pidfd_open, test_kill_process};
    use std::fs;
    use std::path::Path;
    use std::process::Child;

    const ROLE: &str = "CA_TEST_HELPER_ROLE";
    const PARENT: &str = "CA_TEST_HELPER_PARENT";

    #[expect(
        clippy::disallowed_methods,
        reason = "re-exec the test binary in each role"
    )]
    fn command(role: &str, parent: Pid) -> Command {
        let mut cmd = Command::new("/proc/self/exe");
        cmd.args(["--exact", "helpers::tests::child", "--nocapture"])
            .env(ROLE, role)
            .env(PARENT, parent.as_raw_pid().to_string());
        cmd
    }

    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "identify the isolated test process"
    )]
    fn child() {
        let Ok(role) = std::env::var(ROLE) else {
            return;
        };
        let parent = Pid::from_raw(std::env::var(PARENT).unwrap().parse().unwrap()).unwrap();
        if role == "core" {
            end_with_parent(parent).unwrap();
            let mut commands = Commands::new();
            commands.insert("first", |parent| command("first", parent));
            commands.insert("second", |parent| command("second", parent));
            crate::tree::run_core(commands, std::future::pending()).unwrap();
            return;
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let shutdown = crate::signals().unwrap();
            start(parent).unwrap();
            // Do not leave a test helper behind if a regression removes
            // the parent-death protection itself.
            assert_eq!(
                rustix::process::parent_process_death_signal().unwrap(),
                Some(Signal::KILL)
            );
            let lock = fs::File::create(format!("{role}.lock")).unwrap();
            if lock.try_lock().is_err() {
                fs::write("duplicate", []).unwrap();
                return;
            }
            fs::write(format!("{role}-{}", std::process::id()), []).unwrap();
            shutdown.await;
            fs::write(format!("{role}.stopped"), []).unwrap();
        });
    }

    struct Core(Child);

    impl Drop for Core {
        fn drop(&mut self) {
            let _kill = self.0.kill();
            let _exit = self.0.wait();
        }
    }

    fn launch(dir: &Path) -> Core {
        Core(
            command("core", getpid())
                .current_dir(dir)
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        )
    }

    fn starts(dir: &Path, role: &str) -> Vec<Pid> {
        fs::read_dir(dir)
            .unwrap()
            .filter_map(|entry| {
                let name = entry.unwrap().file_name();
                Pid::from_raw(
                    name.to_str()?
                        .strip_prefix(&format!("{role}-"))?
                        .parse()
                        .ok()?,
                )
            })
            .collect()
    }

    fn ready(dir: &Path, role: &str, previous: Option<Pid>) -> Pid {
        let start = SystemClock.now();
        loop {
            assert!(!dir.join("duplicate").exists());
            if let Some(pid) = starts(dir, role)
                .into_iter()
                .find(|pid| Some(*pid) != previous)
            {
                return pid;
            }
            assert!(
                SystemClock.now().duration_since(start) < Duration::from_secs(15),
                "{role}"
            );
            std::thread::park_timeout(TICK);
        }
    }

    fn recover(signal: Signal) {
        let dir = private_dir(&format!("helper-{}", signal.as_raw()));
        let mut core = launch(&dir);
        let first = ready(&dir, "first", None);
        let second = ready(&dir, "second", None);
        kill_process(first, signal).unwrap();
        let next = ready(&dir, "first", Some(first));
        assert!(test_kill_process(first).is_err());
        test_kill_process(second).unwrap();
        assert_eq!(starts(&dir, "second"), [second]);
        assert_eq!(starts(&dir, "first").len(), 2);
        // Force one helper to miss graceful shutdown. Its sibling still
        // gets SIGTERM immediately and exits cleanly.
        kill_process(next, Signal::STOP).unwrap();
        kill_process(Pid::from_child(&core.0), Signal::TERM).unwrap();
        assert!(core.0.wait().unwrap().success());
        assert!(dir.join("second.stopped").exists());
        assert!(!dir.join("first.stopped").exists());
        for pid in [next, second] {
            assert!(test_kill_process(pid).is_err());
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    #[expect(
        clippy::disallowed_methods,
        reason = "isolated child for a simulated delayed SIGKILL"
    )]
    async fn stuck_exit_is_bounded_and_reported_for_its_role() {
        use crate::test_support::Captured;
        let mut watch = Watchdog::new("stuck");
        watch
            .poll(&SystemClock, &mut |_| {
                Command::new("sleep").arg("10").spawn()
            })
            .unwrap();
        let mut handle = watch.cancel().unwrap();
        let logs = Captured::default();
        let _guard = logs.install();
        let result = stop("stuck", &mut handle, |_, _| Ok(())).await;
        let child = handle.child_mut();
        child.kill().unwrap();
        child.wait().unwrap();
        assert_eq!(result.as_ref().unwrap_err().kind(), io::ErrorKind::TimedOut);
        report("stuck", "stop", result);
        let errors = logs.lines("helper supervision failed");
        assert_eq!(errors.len(), 1);
        assert!(errors[0].contains("stuck") && errors[0].contains("SIGKILL"));
    }

    #[tokio::test]
    async fn shutdown_cancels_retries_after_a_failed_launch() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static ATTEMPTS: AtomicUsize = AtomicUsize::new(0);
        let mut commands = Commands::new();
        commands.insert("missing", |parent| {
            ATTEMPTS.fetch_add(1, Ordering::SeqCst);
            let mut cmd = command("missing", parent);
            cmd.current_dir("/dev/null");
            cmd
        });
        let reason = supervise(commands, crate::HealthSource::default(), async {
            while ATTEMPTS.load(Ordering::SeqCst) < 2 {
                SystemClock.sleep(TICK).await;
            }
            ShutdownReason::Requested
        })
        .await;
        assert_eq!(reason, ShutdownReason::Requested);
        assert_eq!(ATTEMPTS.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn shutdown_already_requested_never_launches_a_helper() {
        let mut commands = Commands::new();
        commands.insert("unused", |_| panic!("shutdown must win"));
        let reason = supervise(
            commands,
            crate::HealthSource::default(),
            std::future::ready(ShutdownReason::Requested),
        )
        .await;
        assert_eq!(reason, ShutdownReason::Requested);
    }

    #[test]
    fn helper_crash_spares_sibling_and_shutdown_reaps_both() {
        recover(Signal::KILL);
    }

    #[test]
    fn silent_helper_restarts_while_healthy_heartbeats_continue() {
        recover(Signal::STOP);
    }

    #[test]
    fn a_second_copy_is_detected_before_it_can_report_ready() {
        let dir = private_dir("helper-duplicate");
        let mut core = launch(&dir);
        ready(&dir, "first", None);
        let output = command("first", getpid())
            .current_dir(&dir)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(dir.join("duplicate").exists());
        assert_eq!(starts(&dir, "first").len(), 1);
        kill_process(Pid::from_child(&core.0), Signal::TERM).unwrap();
        assert!(core.0.wait().unwrap().success());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn helpers_die_with_core_before_it_is_replaced() {
        use rustix::event::{PollFd, PollFlags, Timespec, poll};
        let dir = private_dir("helper-death");
        let mut core = launch(&dir);
        let roles = ["first", "second"];
        let old = roles.map(|role| ready(&dir, role, None));
        let handles = old.map(|pid| pidfd_open(pid, PidfdFlags::empty()).unwrap());
        core.0.kill().unwrap();
        core.0.wait().unwrap();
        let timeout = Timespec::try_from(Duration::from_secs(2)).unwrap();
        for handle in handles {
            let mut fds = [PollFd::new(&handle, PollFlags::IN)];
            assert_eq!(poll(&mut fds, Some(&timeout)).unwrap(), 1);
            assert!(fds[0].revents().contains(PollFlags::IN));
        }
        let mut replacement = launch(&dir);
        for (role, pid) in roles.into_iter().zip(old) {
            ready(&dir, role, Some(pid));
        }
        kill_process(Pid::from_child(&replacement.0), Signal::INT).unwrap();
        assert!(replacement.0.wait().unwrap().success());
        assert!(!dir.join("duplicate").exists());
        fs::remove_dir_all(dir).unwrap();
    }
}
