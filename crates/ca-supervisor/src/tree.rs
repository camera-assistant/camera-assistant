//! The synchronous container main loop. Only the two child runtimes own
//! listeners or produce heartbeats. The thread that spawns them stays alive
//! until both have stopped (prctl(2), `PR_SET_PDEATHSIG`).

use std::ffi::OsString;
use std::fs::File;
use std::io;
use std::os::unix::process::CommandExt as _;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use ca_core::clock::{Clock, SystemClock};
use nix::sys::wait::{Id, WaitPidFlag, WaitStatus, waitid, waitpid};
use rustix::process::{Pid, Signal, kill_process};
use signal_hook::consts::{SIGINT, SIGTERM};

use crate::watchdog::{Change, Reason, Watchdog};

/// Poll both children frequently enough to observe the first 500 ms retry.
const TICK: Duration = Duration::from_millis(50);

/// A child that explicitly rejects its initial configuration or sockets.
/// A crash or a later rejection still follows the restart schedule.
pub const STARTUP_REFUSED: u8 = 78;

/// A direct child's exit may race the previous watchdog poll. Leave it
/// pending for the watcher, just as when no descendant has exited.
fn orphan(
    status: nix::Result<WaitStatus>,
    owned: [Option<u32>; 2],
) -> io::Result<Option<nix::unistd::Pid>> {
    let status = match status {
        Ok(status) => status,
        Err(nix::errno::Errno::ECHILD) => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    Ok(status
        .pid()
        .filter(|pid| !owned.contains(&u32::try_from(pid.as_raw()).ok())))
}

/// The two owned child statuses belong to their watchers. Peek before
/// collecting adopted descendants (waitid(2), `WNOWAIT`), so an exit racing
/// the previous poll cannot be stolen by the orphan reaper.
fn reap(owned: [Option<u32>; 2]) -> io::Result<()> {
    let flags = WaitPidFlag::WEXITED | WaitPidFlag::WNOHANG | WaitPidFlag::WNOWAIT;
    while let Some(pid) = orphan(waitid(Id::All, flags), owned)? {
        let status = waitpid(pid, Some(WaitPidFlag::WNOHANG))?;
        tracing::info!(pid = pid.as_raw(), ?status, "reaped orphan");
    }
    Ok(())
}

/// A concurrent exit already accomplished the signal's purpose. Still
/// collect the exit status before proceeding to the next role.
fn delivered(result: rustix::io::Result<()>) -> io::Result<()> {
    match result {
        Ok(()) | Err(rustix::io::Errno::SRCH) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// One second after each forced exit and one for adopted workers.
/// With the two graceful stops this leaves a second of margin in the
/// container's ten-second stop window.
const REAP_LIMIT: Duration = Duration::from_secs(1);

/// Once both watchers have collected their statuses, ECHILD is the
/// only proof that no adopted worker is still exiting.
fn drain(clock: &dyn Clock, mut poll: impl FnMut() -> nix::Result<WaitStatus>) -> io::Result<()> {
    let start = clock.now();
    loop {
        match poll() {
            Err(nix::errno::Errno::ECHILD) => return Ok(()),
            Err(nix::errno::Errno::EINTR) => {}
            Err(error) => return Err(error.into()),
            Ok(WaitStatus::StillAlive) => std::thread::park_timeout(TICK),
            Ok(status) => tracing::info!(
                pid = status.pid().map(nix::unistd::Pid::as_raw),
                ?status,
                "reaped orphan"
            ),
        }
        if clock.now().saturating_duration_since(start) >= REAP_LIMIT {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "waiting for adopted workers",
            ));
        }
    }
}

/// Request a graceful stop, retaining the heartbeat pipe until exit. A
/// wedged runtime cannot hold up the rest of the shutdown indefinitely.
fn stop(watch: Watchdog, signal: Signal, role: &str, grace: Duration) -> io::Result<()> {
    let Some(mut handle) = watch.cancel() else {
        return Ok(());
    };
    let child = handle.child_mut();
    let pid = Pid::from_child(child);
    tracing::info!(role, pid = child.id(), "stopping child");
    delivered(kill_process(pid, signal))?;
    let mut start = SystemClock.now();
    let mut killed = false;
    while child.try_wait()?.is_none() {
        let elapsed = SystemClock.now().saturating_duration_since(start);
        if killed && elapsed >= REAP_LIMIT {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("waiting for {role} after SIGKILL"),
            ));
        }
        if !killed && elapsed >= grace {
            tracing::warn!(role, pid = child.id(), "shutdown deadline expired");
            delivered(kill_process(pid, Signal::KILL))?;
            killed = true;
            start = SystemClock.now();
        }
        std::thread::park_timeout(TICK);
    }
    tracing::info!(role, pid = child.id(), "child stopped");
    Ok(())
}

/// Only the supervisor consumes the original command-line settings and
/// environment. The core process starts with explicit arguments alone.
#[derive(Clone, Copy)]
enum Launch<'a> {
    /// Optional sealed TOML snapshot.
    Supervisor(Option<&'a File>),
    /// No inherited settings.
    Core,
}

/// One independently restarted role. Only the supervisor inherits server
/// settings. Core services start with an empty environment.
struct Slot {
    /// Includes the private heartbeat reader and the retry schedule.
    watch: Watchdog,
    /// A status the orphan reaper must leave for this watcher.
    pid: Option<u32>,
    /// Whether this attempt follows a previous successful spawn.
    restarted: bool,
}

impl Slot {
    /// Initially eligible to launch.
    const fn new(role: &'static str) -> Self {
        Self {
            watch: Watchdog::new(role),
            pid: None,
            restarted: false,
        }
    }

    /// Isolate the child's process group from terminal signals so main
    /// can stop both roles in order. Exec the same inode even after an update.
    #[expect(
        clippy::disallowed_methods,
        reason = "main launches its two supervised roles"
    )]
    fn poll(&mut self, args: &[OsString], launch: Launch<'_>) -> io::Result<()> {
        use std::io::Seek as _;
        let change = self.watch.poll(&SystemClock, &mut |writer| {
            let mut cmd = Command::new("/proc/self/exe");
            cmd.args(args)
                .process_group(0)
                .stdin(Stdio::null())
                .stdout(writer);
            if let Launch::Supervisor(snapshot) = launch {
                if let Some(file) = snapshot {
                    let mut input = file.try_clone()?;
                    input.rewind()?;
                    cmd.stdin(input);
                }
            } else {
                cmd.env_clear();
            }
            #[cfg(coverage)]
            if let Some(path) = test_profile(launch) {
                cmd.env("LLVM_PROFILE_FILE", path);
            }
            cmd.spawn()
        })?;
        match change {
            Some(Change::Started { pid, restarts }) => {
                self.pid = Some(pid);
                self.restarted = restarts > 0;
            }
            Some(Change::Waiting { reason, .. }) => {
                self.pid = None;
                if !self.restarted
                    && matches!(reason, Reason::Exit(status) if status.code() == Some(i32::from(STARTUP_REFUSED)))
                {
                    return Err(io::Error::other("child refused initial startup"));
                }
            }
            None => {}
        }
        Ok(())
    }
}

/// Only the coverage harness supplies separate pre-created profile files.
#[cfg(coverage)]
#[expect(
    clippy::disallowed_methods,
    reason = "test instrumentation, never service configuration"
)]
fn test_profile(launch: Launch<'_>) -> Option<OsString> {
    std::env::var_os(match launch {
        Launch::Supervisor(_) => "CA_TEST_SUPERVISOR_PROFILE",
        Launch::Core => "CA_TEST_CORE_PROFILE",
    })
}

/// Run on the original thread, before any runtime. The supervisor gets
/// the original configuration snapshot on stdin.
pub fn run(supervisor: &[OsString], core: &[OsString], config: Option<&File>) -> io::Result<()> {
    let requested = Arc::new(AtomicUsize::new(0));
    signal_hook::flag::register_usize(SIGTERM, requested.clone(), 1)?;
    signal_hook::flag::register_usize(SIGINT, requested.clone(), 2)?;
    nix::sys::prctl::set_child_subreaper(true)?;
    let mut media = Slot::new("supervisor");
    let mut services = Slot::new("core");
    let signal = loop {
        match requested.load(Ordering::Relaxed) {
            0 => {}
            2 => break Signal::INT,
            _ => break Signal::TERM,
        }
        media.poll(supervisor, Launch::Supervisor(config))?;
        services.poll(core, Launch::Core)?;
        reap([media.pid, services.pid])?;
        std::thread::park_timeout(TICK);
    };
    let core_result = stop(services.watch, signal, "core", Duration::from_secs(2));
    let supervisor_result = stop(media.watch, signal, "supervisor", Duration::from_secs(4));
    core_result?;
    supervisor_result?;
    drain(&SystemClock, || waitpid(None, Some(WaitPidFlag::WNOHANG)))
}

/// Run on a Tokio worker, never a separate timer thread or the synchronous
/// main loop. A runtime that stops scheduling tasks stops producing bytes.
async fn heartbeat(clock: &dyn Clock, mut output: Box<dyn io::Write + Send>) {
    loop {
        if let Err(error) = output.write_all(b"\n") {
            tracing::error!(%error, "heartbeat pipe failed");
            return;
        }
        clock.sleep(Duration::from_secs(1)).await;
    }
}

/// Spawn after installing signal handlers, inside the runtime being watched.
pub(crate) fn start_heartbeat() {
    let _task =
        ca_core::task::spawn_named("heartbeat", heartbeat(&SystemClock, Box::new(io::stdout())));
}

/// Core services start with just the runtime and its shutdown boundary.
/// The registry, recorder and API will attach their work here.
pub fn run_core() -> Result<(), crate::Error> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(crate::Error::Runtime)?;
    runtime.block_on(async {
        let shutdown = crate::signals()?;
        start_heartbeat();
        tracing::info!("core services ready");
        let reason = shutdown.await;
        tracing::info!(reason = reason.name(), "core services stopped");
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::arithmetic_side_effects,
        clippy::missing_docs_in_private_items,
        reason = "test code"
    )]

    use super::*;
    use ca_core::clock::FakeClock;

    #[test]
    fn waitid_leaves_both_direct_statuses_for_their_watchdogs() {
        let owned = [Some(123), Some(456)];
        for raw in [123, 456, 789] {
            let pid = nix::unistd::Pid::from_raw(raw);
            let status = WaitStatus::Exited(pid, 0);
            assert_eq!(
                orphan(Ok(status), owned).unwrap(),
                (raw == 789).then_some(pid)
            );
        }
        assert_eq!(orphan(Ok(WaitStatus::StillAlive), owned).unwrap(), None);
        assert_eq!(orphan(Err(nix::errno::Errno::ECHILD), owned).unwrap(), None);
        assert_eq!(
            orphan(Err(nix::errno::Errno::EINVAL), owned)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn drain_waits_for_delayed_exits_and_requires_echild() {
        use nix::errno::Errno;
        let clock = FakeClock::from_system();
        let mut events = [
            Err(Errno::EINTR),
            Ok(WaitStatus::StillAlive),
            Ok(WaitStatus::Exited(nix::unistd::Pid::from_raw(123), 0)),
            Err(Errno::ECHILD),
        ]
        .into_iter();
        drain(&clock, || events.next().unwrap()).unwrap();
        assert_eq!(events.len(), 0);
        assert_eq!(
            drain(&clock, || Err(Errno::EINVAL)).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        let error = drain(&clock, || {
            clock.advance(REAP_LIMIT);
            Ok(WaitStatus::StillAlive)
        })
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    }

    #[test]
    fn only_a_missing_process_is_a_successful_signal_race() {
        delivered(Ok(())).unwrap();
        delivered(Err(rustix::io::Errno::SRCH)).unwrap();
        assert_eq!(
            delivered(Err(rustix::io::Errno::PERM)).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_blocked_runtime_cannot_send_heartbeats_or_replay_missed_ticks() {
        let clock = Arc::new(FakeClock::from_system());
        let timer = clock.clone();
        let (reader, writer) = io::pipe().unwrap();
        let task = ca_core::task::spawn_named("heartbeat.test", async move {
            heartbeat(timer.as_ref(), Box::new(writer)).await;
        });
        tokio::task::yield_now().await;
        let count = || rustix::io::ioctl_fionread(&reader).unwrap();
        assert_eq!(count(), 1);
        clock.advance(Duration::from_millis(999));
        tokio::task::yield_now().await;
        assert_eq!(count(), 1);
        clock.advance(Duration::from_millis(1));
        tokio::task::yield_now().await;
        assert_eq!(count(), 2);
        // Occupy the only runtime thread without yielding for the deadline.
        clock.advance(crate::watchdog::SILENCE_LIMIT);
        assert_eq!(count(), 2);
        tokio::task::yield_now().await;
        assert_eq!(count(), 3);
        drop(reader);
        clock.advance(Duration::from_secs(1));
        task.await.unwrap();
    }
}
