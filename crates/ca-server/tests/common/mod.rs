//! Helpers shared by the subprocess tests: the binary with a clean
//! environment, a private socket directory, a running daemon with its log
//! lines, and JSON log parsing. The directory and the daemon clean up
//! after themselves when dropped, so a test that panics leaves neither a
//! running `ca-server serve` nor a temp directory behind.

#![allow(
    clippy::missing_docs_in_private_items,
    clippy::arithmetic_side_effects,
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    dead_code,
    reason = "test code shared by several test binaries; each uses a subset"
)]

pub(crate) mod mp4;
pub(crate) mod recording_body;

use std::io::{BufRead as _, BufReader};
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::Duration;

/// Check the child independently of its logs. Probe support by reapplying
/// the test process's current setting, leaving its policy unchanged.
pub(crate) fn assert_thp_disabled(pid: u32) {
    let Ok(current) = rustix::thread::transparent_huge_pages_are_disabled() else {
        return;
    };
    if rustix::thread::disable_transparent_huge_pages(current).is_err() {
        return;
    }
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    if let Some(value) = status
        .lines()
        .find_map(|line| line.strip_prefix("THP_enabled:"))
    {
        assert_eq!(
            value.trim(),
            "0",
            "transparent huge pages enabled for {pid}"
        );
    }
}

/// How long the daemon may stay silent between two log lines while a test
/// waits for one.
pub(crate) const STEP_TIMEOUT: Duration = Duration::from_secs(20);

/// The binary with a clean environment, so the host's `CA_*` and
/// `RUST_LOG` cannot leak into the test. Under a coverage run it gets one
/// variable, `LLVM_PROFILE_FILE` set to its own [`profile_file`].
pub(crate) fn ca_server() -> Command {
    server_at(Path::new(env!("CARGO_BIN_EXE_ca-server")))
}

/// Use a private installation when a test replaces the executable.
#[expect(
    clippy::disallowed_methods,
    reason = "the test drives the real binary; only the supervisor spawns processes in production"
)]
fn server_at(path: &Path) -> Command {
    let mut command = Command::new(path);
    command.env_clear();
    if let Some(profile) = profile_file() {
        command.env("LLVM_PROFILE_FILE", profile);
        // Each process writes its own counters. Sharing the file would let
        // main overwrite the supervisor and core profiles when it exits.
        for name in ["CA_TEST_SUPERVISOR_PROFILE", "CA_TEST_CORE_PROFILE"] {
            if let Some(child) = profile_file() {
                command.env(name, child);
            }
        }
    }
    command
}

/// The `LLVM_PROFILE_FILE` of one more process under test when the test
/// runs under `cargo llvm-cov`, `None` otherwise. Without one, an
/// instrumented binary started with an empty environment writes
/// `default.profraw` into its working directory, where `cargo llvm-cov`
/// never looks, and nothing it ran is counted.
///
/// The file goes beside the run's own profiles under a name of its own
/// ([`profile_prefix`]), created here writable by everyone: a process
/// started as root drops to an unprivileged uid
/// before it writes the profile at exit.
pub(crate) fn profile_file() -> Option<PathBuf> {
    use std::os::unix::fs::PermissionsExt as _;
    let mut file = profile_prefix()?.into_os_string();
    file.push(".profraw");
    let file = PathBuf::from(file);
    std::fs::File::create(&file).expect("profile file created");
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o666))
        .expect("profile file writable");
    Some(file)
}

/// A fresh path prefix for profiles of a coverage run: the run's directory,
/// the test's pid and a counter. Not the run's own pattern: its `%m` merges
/// profiles online, locking and mapping the file at exit, which the
/// sandbox's seccomp filter does not allow, so a sandboxed process would
/// die of `SIGSYS` instead of exiting 0. Instrumented children get write access only to the
/// profile the harness creates for them.
#[expect(
    clippy::disallowed_methods,
    reason = "the coverage run's profile path, not configuration of the binary under test"
)]
fn profile_prefix() -> Option<PathBuf> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let run = PathBuf::from(std::env::var_os("LLVM_PROFILE_FILE")?);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    Some(run.with_file_name(format!("ca-{}-{n}", std::process::id())))
}

/// The binary a test's worker manager starts. The manager starts workers
/// with an empty environment, as in production, so under a coverage run
/// this is a script that gives each worker a profile file as
/// [`profile_file`] does, named after its pid, and `exec`s the binary (same
/// pid, same exit status); otherwise the binary itself. Logging to a regular
/// file keeps the worker's file-size limit from blocking its profile write.
pub(crate) fn worker_binary() -> PathBuf {
    use std::os::unix::fs::PermissionsExt as _;
    let binary = Path::new(env!("CARGO_BIN_EXE_ca-server"));
    let Some(prefix) = profile_prefix() else {
        return binary.to_path_buf();
    };
    let (binary, prefix) = (binary.display().to_string(), prefix.display().to_string());
    assert!(
        !binary.contains('\'') && !prefix.contains('\''),
        "single-quotable paths: {binary} {prefix}"
    );
    let name = prefix.rsplit('/').next().unwrap_or(&prefix);
    let script = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{name}.sh"));
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\n\
             profile='{prefix}-'$$'.profraw'\n\
             : > \"$profile\" && chmod 666 \"$profile\"\n\
             LLVM_PROFILE_FILE=\"$profile\" exec '{binary}' \"$@\" 2>\"$profile.log\"\n"
        ),
    )
    .expect("worker script written");
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755))
        .expect("worker script executable");
    script
}

/// A private 0700 directory for the socket path of one test, as the
/// control socket's bind requires. It is removed when the guard drops,
/// whether the test passed or panicked.
pub(crate) fn socket_dir(test: &str) -> SocketDir {
    use std::os::unix::fs::DirBuilderExt as _;
    let dir = std::env::temp_dir().join(format!("ca-cli-{test}-{}", std::process::id()));
    let _stale = std::fs::remove_dir_all(&dir);
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&dir)
        .expect("temp dir");
    SocketDir(dir)
}

/// The directory [`socket_dir`] created, removed with everything in it on
/// drop. Declare it before the [`Daemon`] that binds a socket in it, so
/// the daemon is stopped first.
pub(crate) struct SocketDir(PathBuf);

impl Deref for SocketDir {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for SocketDir {
    fn drop(&mut self) {
        let _gone = std::fs::remove_dir_all(&self.0);
    }
}

/// A running `ca-server serve` with its stdout lines streamed to the test.
/// Dropping it before [`Daemon::terminate`], as a panicking test does,
/// kills the daemon: a dropped [`Child`] is never killed by `std`, and
/// nextest does not kill a test's process group when the test fails.
pub(crate) struct Daemon {
    child: Child,
    lines: Receiver<String>,
    seen: Vec<String>,
}

impl Daemon {
    pub(crate) fn start(args: &[&str], env: &[(&str, &str)]) -> Self {
        Self::start_at(Path::new(env!("CARGO_BIN_EXE_ca-server")), args, env)
    }

    pub(crate) fn start_at(path: &Path, args: &[&str], env: &[(&str, &str)]) -> Self {
        let mut command = server_at(path);
        command
            .arg("serve")
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        for (key, value) in env {
            command.env(key, value);
        }
        let mut child = command.spawn().expect("daemon starts");
        let stdout = child.stdout.take().expect("stdout piped");
        let (tx, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            lines,
            seen: Vec::new(),
        }
    }

    /// Main's PID, separate from the control socket owner.
    pub(crate) fn pid(&self) -> rustix::process::Pid {
        rustix::process::Pid::from_child(&self.child)
    }

    /// Lines already consumed by readiness waits.
    pub(crate) fn startup_logs(&self) -> &[String] {
        &self.seen
    }

    /// Startup events from the two runtimes can arrive in either order.
    pub(crate) fn first(&mut self, needle: &str) -> String {
        self.seen
            .iter()
            .find(|line| line.contains(needle))
            .cloned()
            .unwrap_or_else(|| self.wait_for(needle))
    }

    /// Reads lines until one contains `needle`, or fails once the daemon
    /// stays silent for the timeout.
    pub(crate) fn wait_for(&mut self, needle: &str) -> String {
        self.wait_for_any(&[needle])
    }

    /// Reads lines until one contains any of `needles`, or fails once the
    /// daemon stays silent for the timeout.
    pub(crate) fn wait_for_any(&mut self, needles: &[&str]) -> String {
        loop {
            match self.lines.recv_timeout(STEP_TIMEOUT) {
                Ok(line) => {
                    self.seen.push(line.clone());
                    if needles.iter().any(|needle| line.contains(needle)) {
                        return line;
                    }
                }
                Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected) => {
                    panic!(
                        "no line containing any of {needles:?}\nseen:\n{}",
                        self.seen.join("\n")
                    );
                }
            }
        }
    }

    /// Sends `SIGTERM`, waits for the exit and returns the code with every
    /// line logged after the last `wait_for`.
    pub(crate) fn terminate(self) -> (Option<i32>, Vec<String>) {
        self.stop(rustix::process::Signal::TERM)
    }

    /// Sends a shutdown signal and collects the exit code and remaining log lines.
    pub(crate) fn stop(self, signal: rustix::process::Signal) -> (Option<i32>, Vec<String>) {
        rustix::process::kill_process(rustix::process::Pid::from_child(&self.child), signal)
            .expect("shutdown signal delivered");
        self.exit()
    }

    /// Waits for a daemon that exits on its own, such as one refusing to
    /// start, and returns the code with every line logged after the last
    /// `wait_for`. No signal: a `SIGTERM` racing a refusal's exit would
    /// end it with the signal before its code.
    pub(crate) fn exit(mut self) -> (Option<i32>, Vec<String>) {
        let status = self.child.wait().expect("daemon exits");
        let mut rest = Vec::new();
        while let Ok(line) = self.lines.recv_timeout(Duration::from_secs(2)) {
            rest.push(line);
        }
        (status.code(), rest)
    }
}

impl Drop for Daemon {
    /// `SIGKILL` and reap, unless [`Daemon::terminate`] already reaped it
    /// (then `kill` sends nothing). The workers follow on their own: each
    /// stops once the supervisor's end of its control channel closes.
    fn drop(&mut self) {
        let _killed = self.child.kill();
        let _reaped = self.child.wait();
    }
}

/// The JSON object of one log line.
pub(crate) fn json(line: &str) -> serde_json::Value {
    serde_json::from_str(line).unwrap_or_else(|err| panic!("not a JSON log line: {line}: {err}"))
}
