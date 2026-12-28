//! Synchronous supervision for the main process and core services. Drive one
//! watcher per child from the parent's loop. No runtime or timer task is needed.
//! The child writes a byte each second from its runtime to a dedicated pipe.

use std::io::{self, PipeReader, PipeWriter, Read};
use std::process::{Child, ExitStatus};
use std::time::{Duration, Instant};

use ca_core::backoff::CrashBackoff;
use ca_core::clock::Clock;
use ca_core::connection::DEFAULT_STABLE_AFTER;
use rustix::process::{Pid, Signal};

/// Ten missing one-second heartbeats end a child, as for worker counters.
pub const SILENCE_LIMIT: Duration = Duration::from_secs(10);

/// Call in the child after changing credentials and before sandboxing. Pass
/// the spawning parent's PID, since it may already have died before exec.
/// Linux prctl(2) `PR_SET_PDEATHSIG` follows the spawning thread, which must
/// live as long as the child. Abort startup on any error.
pub fn end_with_parent(expected: Pid) -> io::Result<()> {
    rustix::process::set_parent_process_death_signal(Some(Signal::KILL))?;
    if rustix::process::getppid() != Some(expected) {
        return Err(io::Error::other("parent exited before watchdog startup"));
    }
    Ok(())
}

/// What prompted the next start, for logs and health.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    /// An unrequested exit, including a fatal signal.
    Exit(ExitStatus),
    /// The child stopped sending heartbeats.
    Silent,
    /// The parent could not create the pipe or start the process.
    StartFailed(io::ErrorKind),
}

/// Changes the owner forwards to health. A normal poll returns no change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Change {
    /// The initial start has zero restarts. Failed attempts do not count.
    Started {
        /// New process ID.
        pid: u32,
        /// Successful restarts over this watcher's lifetime.
        restarts: u64,
    },
    /// The process is down until at least the next retry.
    Waiting {
        /// Cause of the outage.
        reason: Reason,
        /// Time until the next attempt.
        delay: Duration,
    },
}

/// Signal only groups created with `process_group(0)`. The leader must
/// still be owned and unreaped so its numeric ID cannot be reused.
fn kill_group(child: &Child) -> io::Result<()> {
    match rustix::process::kill_process_group(Pid::from_child(child), Signal::KILL) {
        Ok(()) | Err(rustix::io::Errno::SRCH) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Peek with waitid(2) before reaping a group leader. A worker can be
/// stuck before setting `PR_SET_PDEATHSIG` when its supervisor exits.
pub(crate) fn try_wait_group(child: &mut Child) -> io::Result<Option<ExitStatus>> {
    use nix::sys::wait::{Id, WaitPidFlag, WaitStatus, waitid};
    let pid = nix::unistd::Pid::from_raw(Pid::from_child(child).as_raw_pid());
    let flags = WaitPidFlag::WEXITED | WaitPidFlag::WNOHANG | WaitPidFlag::WNOWAIT;
    if waitid(Id::Pid(pid), flags)? == WaitStatus::StillAlive {
        return Ok(None);
    }
    kill_group(child)?;
    child.wait().map(Some)
}

/// A single child and its private pipe. No writer survives in the parent.
#[derive(Debug)]
pub struct ChildHandle {
    /// Owned until reaped, including on cancellation.
    child: Child,
    /// Nonblocking so a silent child cannot stall its siblings.
    pipe: PipeReader,
    /// Start time for the stable-run reset.
    started: Instant,
    /// Receipt time of the most recent heartbeat, initially the start.
    last: Instant,
    /// A timeout sent SIGKILL. Poll for exit without blocking other children.
    timed_out: bool,
}

impl ChildHandle {
    /// Borrow the process for ordered shutdown without closing its heartbeat
    /// pipe. Keep the handle until the child has been reaped.
    pub fn child_mut(&mut self) -> &mut Child {
        &mut self.child
    }

    /// Check exit first so a closed pipe never hides the actual exit status.
    fn check(
        &mut self,
        now: Instant,
        role: &'static str,
        group: bool,
    ) -> io::Result<Option<Reason>> {
        let exit = if group {
            try_wait_group(&mut self.child)?
        } else {
            self.child.try_wait()?
        };
        if let Some(status) = exit {
            return Ok(Some(if self.timed_out {
                Reason::Silent
            } else {
                Reason::Exit(status)
            }));
        }
        if self.timed_out {
            return Ok(None);
        }
        // EOF alone leaves the deadline intact: a child can close its pipe and hang.
        match self.pipe.read(&mut [0]) {
            Ok(0) => {}
            Ok(_) => {
                // Count the whole backlog as one observation. Snapshot the
                // remaining bytes (pipe(7), FIONREAD) so a continuous writer
                // cannot keep this poll busy at the expense of siblings.
                let queued = rustix::io::ioctl_fionread(&self.pipe)?;
                io::copy(&mut self.pipe.by_ref().take(queued), &mut io::sink())?;
                self.last = now;
            }
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {}
            Err(err) => return Err(err),
        }
        if now.saturating_duration_since(self.last) >= SILENCE_LIMIT {
            self.child.kill()?;
            self.timed_out = true;
            tracing::warn!(
                %role,
                pid = self.child.id(),
                silence = ?now.saturating_duration_since(self.last),
                "heartbeat timeout, sent SIGKILL"
            );
        }
        Ok(None)
    }
}

impl Drop for Watchdog {
    fn drop(&mut self) {
        if let Some(running) = &mut self.running {
            if self.group {
                let _sent = kill_group(&running.child);
            }
            if running.child.kill().is_ok() {
                let _status = running.child.wait();
            }
        }
    }
}

/// One child slot. Dropping it cancels retries and kills and reaps any
/// remaining child. Use the same owner thread for every start.
#[derive(Debug)]
pub struct Watchdog {
    /// Static role for structured logs, never a command line.
    role: &'static str,
    /// The launcher creates a private process group led by this child.
    group: bool,
    /// Active process, absent before the first start and during backoff.
    running: Option<ChildHandle>,
    /// Start of the current wait and its duration.
    wait: Option<(Instant, Duration)>,
    /// Consecutive failures since the last stable run.
    backoff: CrashBackoff,
    /// Successful starts, including the initial one.
    starts: u64,
}

impl Watchdog {
    /// Ready to start on the first poll.
    pub const fn new(role: &'static str) -> Self {
        Self {
            role,
            group: false,
            running: None,
            wait: None,
            backoff: CrashBackoff::new(),
            starts: 0,
        }
    }

    /// For main's isolated roles only. Every launch must set `process_group(0)`.
    pub(crate) const fn new_group(role: &'static str) -> Self {
        let mut watch = Self::new(role);
        watch.group = true;
        watch
    }

    /// Cancel any retry and hand a live child back to its owner for ordered
    /// shutdown. The handle keeps the reader open so a heartbeat sent while
    /// siblings stop cannot trigger SIGPIPE. The owner must reap the child.
    pub fn cancel(mut self) -> Option<ChildHandle> {
        self.running.take()
    }

    /// Poll at least once a second. The launcher passes the writer to the
    /// child only. Launch failures use the same schedule as crashes. An I/O
    /// error monitoring a live child leaves ownership here for cleanup.
    pub fn poll(
        &mut self,
        clock: &dyn Clock,
        launch: &mut dyn FnMut(PipeWriter) -> io::Result<Child>,
    ) -> io::Result<Option<Change>> {
        let now = clock.now();
        if let Some(running) = &mut self.running {
            let Some(reason) = running.check(now, self.role, self.group)? else {
                return Ok(None);
            };
            if now.saturating_duration_since(running.started) >= DEFAULT_STABLE_AFTER {
                self.backoff.reset();
            }
            self.running = None;
            return Ok(Some(self.retry(clock.now(), reason)));
        }
        if self
            .wait
            .is_some_and(|(since, delay)| now.saturating_duration_since(since) < delay)
        {
            return Ok(None);
        }
        let result = io::pipe().and_then(|(pipe, writer)| {
            rustix::io::ioctl_fionbio(&pipe, true)?;
            Ok((pipe, launch(writer)?))
        });
        let (pipe, child) = match result {
            Ok(pair) => pair,
            Err(error) => {
                return Ok(Some(
                    self.retry(clock.now(), Reason::StartFailed(error.kind())),
                ));
            }
        };
        let pid = child.id();
        let restarts = self.starts;
        self.starts = self.starts.saturating_add(1);
        let started = clock.now();
        self.wait = None;
        self.running = Some(ChildHandle {
            child,
            pipe,
            started,
            last: started,
            timed_out: false,
        });
        tracing::info!(role = self.role, pid, restarts, "child started");
        Ok(Some(Change::Started { pid, restarts }))
    }

    /// Record a failure once and return the same information to health.
    fn retry(&mut self, now: Instant, reason: Reason) -> Change {
        let delay = self.backoff.next_delay();
        self.wait = Some((now, delay));
        tracing::warn!(role = self.role, ?reason, ?delay, "child restart scheduled");
        Change::Waiting { reason, delay }
    }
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
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::process::ExitStatusExt as _;
    use std::process::{Command, Stdio};

    #[expect(clippy::disallowed_methods, reason = "real watchdog test children")]
    fn command(path: impl AsRef<std::ffi::OsStr>) -> Command {
        Command::new(path)
    }

    fn sleeper(_: PipeWriter) -> io::Result<Child> {
        command("sleep").arg("30").spawn()
    }

    #[test]
    fn exit_and_crash_are_reaped_and_restart_on_schedule() {
        let clock = FakeClock::from_system();
        let mut watch = Watchdog::new("test");
        for (attempt, delay) in [500, 1000, 500].into_iter().enumerate() {
            let started = watch
                .poll(&clock, &mut |_| {
                    if attempt == 0 {
                        command("true").spawn()
                    } else {
                        command("sh").args(["-c", "kill -KILL $$"]).spawn()
                    }
                })
                .unwrap();
            let child = &mut watch.running.as_mut().unwrap().child;
            assert_eq!(
                started,
                Some(Change::Started {
                    pid: child.id(),
                    restarts: attempt as u64
                })
            );
            let status = child.wait().unwrap();
            assert_eq!(status.success(), attempt == 0);
            if attempt == 2 {
                clock.advance(DEFAULT_STABLE_AFTER);
            }
            assert_eq!(
                watch.poll(&clock, &mut sleeper).unwrap(),
                Some(Change::Waiting {
                    reason: Reason::Exit(status),
                    delay: Duration::from_millis(delay)
                })
            );
            clock.advance(Duration::from_millis(delay - 1));
            assert_eq!(watch.poll(&clock, &mut sleeper).unwrap(), None);
            clock.advance(Duration::from_millis(1));
        }
    }

    #[test]
    fn a_heartbeat_extends_the_deadline_but_eof_does_not() {
        let captured = crate::test_support::Captured::default();
        let _logs = captured.install();
        let clock = FakeClock::from_system();
        let mut watch = Watchdog::new("test");
        let mut writer = None;
        watch
            .poll(&clock, &mut |pipe| {
                writer = Some(pipe);
                command("sleep").arg("30").spawn()
            })
            .unwrap();
        let mut pipe = writer.unwrap();
        assert_eq!(watch.poll(&clock, &mut sleeper).unwrap(), None);
        clock.advance(Duration::from_secs(9));
        // A burst must count as one observation, even across read buffers.
        // A nonblocking write also works with a small kernel pipe capacity.
        rustix::io::ioctl_fionbio(&pipe, true).unwrap();
        let sent = pipe.write(&[b'.'; 8192]).unwrap();
        assert!(sent > 1);
        assert_eq!(watch.poll(&clock, &mut sleeper).unwrap(), None);
        assert_eq!(
            rustix::io::ioctl_fionread(&watch.running.as_ref().unwrap().pipe).unwrap(),
            0
        );
        drop(pipe);
        clock.advance(Duration::from_secs(9));
        assert_eq!(watch.poll(&clock, &mut sleeper).unwrap(), None);
        assert!(!watch.running.as_ref().unwrap().timed_out);
        assert_eq!(captured.lines("heartbeat timeout"), [""; 0]);
        clock.advance(Duration::from_secs(1));
        assert_eq!(watch.poll(&clock, &mut sleeper).unwrap(), None);
        let running = watch.running.as_mut().unwrap();
        assert!(running.timed_out);
        // The child might never become waitable. Report the action now.
        let warnings = captured.lines("heartbeat timeout");
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains(&format!("pid={}", running.child.id())));
        assert!(warnings[0].contains("role=test"));
        assert_eq!(running.child.wait().unwrap().signal(), Some(9));
        assert_eq!(
            watch.poll(&clock, &mut sleeper).unwrap(),
            Some(Change::Waiting {
                reason: Reason::Silent,
                delay: Duration::from_millis(500)
            })
        );
        clock.advance(Duration::from_millis(500));
        assert!(matches!(
            watch.poll(&clock, &mut sleeper).unwrap(),
            Some(Change::Started { restarts: 1, .. })
        ));
        let pid = Pid::from_raw(i32::try_from(watch.running.as_ref().unwrap().child.id()).unwrap())
            .unwrap();
        drop(watch);
        assert_eq!(
            rustix::process::waitpid(Some(pid), rustix::process::WaitOptions::NOHANG).unwrap_err(),
            rustix::io::Errno::CHILD
        );
    }

    #[test]
    fn a_read_error_is_reported_unless_already_waiting_for_exit() {
        use std::os::fd::OwnedFd;

        let clock = FakeClock::from_system();
        let mut watch = Watchdog::new("test");
        watch.poll(&clock, &mut sleeper).unwrap();
        // A directory descriptor deterministically fails read(2) with EISDIR.
        let dir = OwnedFd::from(std::fs::File::open(".").unwrap());
        watch.running.as_mut().unwrap().pipe = PipeReader::from(dir);
        assert_eq!(
            watch.poll(&clock, &mut sleeper).unwrap_err().kind(),
            io::ErrorKind::IsADirectory
        );
        // Model the interval after SIGKILL but before the kernel reports exit.
        watch.running.as_mut().unwrap().timed_out = true;
        assert_eq!(watch.poll(&clock, &mut sleeper).unwrap(), None);
    }

    #[test]
    fn prctl2_checks_the_original_parent_after_arming() {
        let original = rustix::process::parent_process_death_signal().unwrap();
        assert!(end_with_parent(rustix::process::getpid()).is_err());
        end_with_parent(rustix::process::getppid().unwrap()).unwrap();
        assert_eq!(
            rustix::process::parent_process_death_signal().unwrap(),
            Some(Signal::KILL)
        );
        rustix::process::set_parent_process_death_signal(original).unwrap();
    }

    #[test]
    fn cancellation_discards_a_pending_retry_or_returns_the_live_child() {
        let clock = FakeClock::from_system();
        let mut watch = Watchdog::new("test");
        assert_eq!(
            watch
                .poll(&clock, &mut |_| Err(io::ErrorKind::NotFound.into()))
                .unwrap(),
            Some(Change::Waiting {
                reason: Reason::StartFailed(io::ErrorKind::NotFound),
                delay: Duration::from_millis(500)
            })
        );
        assert_eq!(watch.poll(&clock, &mut sleeper).unwrap(), None);
        assert!(watch.cancel().is_none());
        clock.advance(Duration::from_secs(60));
        let mut replacement = Watchdog::new("test");
        assert!(matches!(
            replacement.poll(&clock, &mut sleeper).unwrap(),
            Some(Change::Started { restarts: 0, .. })
        ));
        let mut handle = replacement.cancel().unwrap();
        let child = handle.child_mut();
        assert!(child.try_wait().unwrap().is_none());
        child.kill().unwrap();
        child.wait().unwrap();
    }

    #[test]
    fn cancellation_keeps_the_heartbeat_pipe_open_until_shutdown() {
        let mut watch = Watchdog::new("test");
        // Gate the write on stdin so it cannot race ahead of cancellation.
        watch
            .poll(&FakeClock::from_system(), &mut |writer| {
                command("sh")
                    .args(["-c", "read -r go && printf ."])
                    .stdin(Stdio::piped())
                    .stdout(writer)
                    .spawn()
            })
            .unwrap();
        let mut handle = watch.cancel().unwrap();
        let child = handle.child_mut();
        child.stdin.take().unwrap().write_all(b"go\n").unwrap();
        assert!(child.wait().unwrap().success());
        let mut beat = [0];
        handle.pipe.read_exact(&mut beat).unwrap();
        assert_eq!(&beat, b".");
    }

    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "identify the isolated child test"
    )]
    fn prctl2_parent_death_ends_the_child() {
        const MARKER: &str = "CA_WATCHDOG_TEST_PARENT";
        if let Some(parent) = std::env::var_os(MARKER) {
            let expected = Pid::from_raw(parent.to_str().unwrap().parse().unwrap()).unwrap();
            end_with_parent(expected).unwrap();
            println!("armed");
            // The test holds stdin open while checking the death signal.
            let input = io::stdin();
            let mut fds = [rustix::event::PollFd::new(
                &input,
                rustix::event::PollFlags::IN,
            )];
            let timeout = rustix::event::Timespec::try_from(Duration::from_secs(5)).unwrap();
            assert_eq!(rustix::event::poll(&mut fds, Some(&timeout)).unwrap(), 1);
            return;
        }
        let launch = || {
            let mut child = command(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "watchdog::tests::prctl2_parent_death_ends_the_child",
                    "--nocapture",
                ])
                .env(MARKER, std::process::id().to_string())
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            let mut output = BufReader::new(child.stdout.take().unwrap());
            assert!(
                output
                    .by_ref()
                    .lines()
                    .any(|line| line.unwrap().ends_with("armed"))
            );
            child.stdout = Some(output.into_inner());
            child
        };
        // With a living parent the child can exit normally on EOF.
        assert!(launch().wait().unwrap().success());
        // Linux sends the signal when the spawning thread exits. Keep the
        // test process alive to collect the status without leaving an orphan.
        let mut child = std::thread::spawn(launch).join().unwrap();
        let _keep_open = child.stdin.take().unwrap();
        assert_eq!(child.wait().unwrap().signal(), Some(9));
    }
}
