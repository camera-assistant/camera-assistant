//! The synchronous container main loop. Only the two child runtimes own
//! listeners or produce heartbeats. The thread that spawns them stays alive
//! until both have stopped (prctl(2), `PR_SET_PDEATHSIG`).

use std::ffi::OsString;
use std::fs::File;
use std::io;
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::os::unix::net::UnixDatagram;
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
pub(crate) const TICK: Duration = Duration::from_millis(50);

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
pub(crate) fn delivered(result: rustix::io::Result<()>) -> io::Result<()> {
    match result {
        Ok(()) | Err(rustix::io::Errno::SRCH) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// One second after each forced exit and one for adopted workers.
const REAP_LIMIT: Duration = Duration::from_secs(1);

/// Helpers stop alongside the API. Reserve scheduling time after the
/// bridge notice and the last backpressured connection's close timer.
const CORE_GRACE: Duration = crate::bridge::SHUTDOWN_NOTICE
    .saturating_add(ca_api::CLOSE_TIMEOUT)
    .saturating_add(Duration::from_millis(700));

/// In the container's 15 seconds, reserve one second for scheduling and
/// two more for a forced supervisor exit and adopted workers. Time spent
/// reaping a forced core exit already counts against this shared deadline.
const ORDERED_STOPS: Duration =
    Duration::from_secs(14).saturating_sub(REAP_LIMIT.saturating_mul(2));

/// Worker shutdown (including driver grace), control shutdown and runtime
/// teardown can run in sequence. Leave time for the front door and polling.
const SUPERVISOR_GRACE: Duration = crate::SHUTDOWN_BUDGET
    .saturating_mul(3)
    .saturating_add(crate::handler::SHUTDOWN_GRACE)
    .saturating_add(Duration::from_millis(1500));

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
    while crate::watchdog::try_wait_group(child)?.is_none() {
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

/// Children share the sealed configuration. Core inherits only the
/// environment variables declared by the server CLI.
#[derive(Clone, Copy)]
enum Launch<'a> {
    /// Optional sealed TOML snapshot.
    Supervisor(Option<&'a File>),
    /// Same snapshot with an independent file offset.
    Core(Option<&'a File>, &'a [(OsString, OsString)]),
}

/// One independently restarted role.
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
            watch: Watchdog::new_group(role),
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
    fn poll(&mut self, args: &[OsString], launch: Launch<'_>, logs: &LogLink) -> io::Result<()> {
        let change = self.watch.poll(&SystemClock, &mut |writer| {
            let mut cmd = Command::new("/proc/self/exe");
            cmd.args(args)
                .process_group(0)
                .stdin(Stdio::null())
                .stdout(writer);
            let config = match launch {
                Launch::Supervisor(config) | Launch::Core(config, _) => config,
            };
            // Independent file offsets for concurrent boots.
            let input = match config {
                Some(file) => File::open(format!("/proc/self/fd/{}", file.as_raw_fd()))?,
                None => File::open("/dev/null")?,
            };
            let memory = matches!(launch, Launch::Core(..))
                .then(|| File::open(crate::memory::OWN).ok())
                .flatten();
            let mut descriptors = vec![input.as_fd(), logs.policy.as_fd(), logs.events.as_fd()];
            descriptors.extend(memory.iter().map(AsFd::as_fd));
            cmd.stdin(ca_ipc::channel::bootstrap(&descriptors)?);
            if let Launch::Core(_, environment) = launch {
                cmd.env_clear()
                    .envs(environment.iter().map(|(name, value)| (name, value)));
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
        Launch::Core(..) => "CA_TEST_CORE_PROFILE",
    })
}

/// The core owns the writable level policy and the log reader. Supervisor
/// and workers get read-only policy handles and nonblocking event senders.
#[derive(Debug)]
pub struct LogLink {
    /// One byte for all service levels.
    pub policy: File,
    /// Best-effort redacted events. Never used for commands or heartbeats.
    pub events: UnixDatagram,
}

/// Supervisor-only copies forwarded at worker exec.
static WORKER_LOGS: std::sync::OnceLock<LogLink> = std::sync::OnceLock::new();

impl LogLink {
    /// Consume the two handles in launch order.
    fn take(fds: &mut impl Iterator<Item = OwnedFd>) -> io::Result<Self> {
        let policy = fds.next().ok_or(io::ErrorKind::InvalidData)?.into();
        let events = fds.next().ok_or(io::ErrorKind::InvalidData)?.into();
        Ok(Self { policy, events })
    }

    /// A worker has its control socket on stdin. Use its otherwise unused
    /// stdout for a one-shot launch socket, leaving stderr for tracing.
    pub fn worker() -> io::Result<Self> {
        Self::take(&mut ca_ipc::channel::take_bootstrap(io::stdout().as_fd())?.into_iter())
    }
}

/// The child receives only its own sender. Dropping the process handle
/// aborts the relay even if the child has shut down its datagram socket.
pub(crate) struct WorkerLogs {
    /// One-shot bootstrap socket for the child.
    pub(crate) bootstrap: OwnedFd,
    /// Bounded by the lifetime of this worker process.
    pub(crate) relay: tokio_util::task::AbortOnDropHandle<()>,
}

/// Only these fields cross the worker boundary. Core independently checks
/// the level and message vocabulary before admitting a line to the ring.
#[derive(serde::Deserialize)]
struct WorkerRecord {
    /// Severity reported by the worker.
    level: String,
    /// Only known worker modules may retain a more specific target.
    target: String,
    /// Static message or numeric call site.
    message: String,
}

/// Rebuild the envelope so a worker cannot set its identity, pass arbitrary
/// target text through to the API, or smuggle extra fields into the ring.
fn worker_record(bytes: &[u8], camera_id: Option<&str>) -> Option<Vec<u8>> {
    let record = serde_json::from_slice::<WorkerRecord>(bytes).ok()?;
    let target = match record.target.as_str() {
        module @ ("ca_worker::derived"
        | "ca_worker::ice_tcp"
        | "ca_worker::live"
        | "ca_worker::recording"
        | "ca_worker::sessions"
        | "ca_worker::signaling"
        | "ca_worker::talkback") => module,
        _ => "ca_worker",
    };
    serde_json::to_vec(&serde_json::json!({
        "level": record.level, "message": record.message, "target": target, "camera_id": camera_id,
    }))
    .ok()
    .filter(|encoded| encoded.len() <= 1024)
}

impl LogLink {
    /// Never pass the supervisor's endpoint to a sandboxed worker.
    fn isolate(&self, camera: Option<&str>) -> io::Result<WorkerLogs> {
        // Private control clients may use arbitrary stream groups. Only
        // registry-format ids belong in public logs, without their revision.
        let camera_id = camera
            .map(crate::worker::log_camera)
            .filter(|id| id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()))
            .map(str::to_owned);
        let (reader, sender) = UnixDatagram::pair()?;
        reader.set_nonblocking(true)?;
        sender.set_nonblocking(true)?;
        let reader = tokio::net::UnixDatagram::from_std(reader)?;
        let bootstrap = ca_ipc::channel::bootstrap(&[self.policy.as_fd(), sender.as_fd()])?;
        let upstream = self.events.try_clone()?;
        let relay = ca_core::task::spawn_named("worker.logs", async move {
            // Reject truncated datagrams instead of forwarding a valid prefix.
            let mut bytes = [0; 1025];
            while let Ok(n) = reader.recv(&mut bytes).await {
                if n <= 1024
                    && let Some(payload) = bytes.get(..n)
                    && let Some(record) = worker_record(payload, camera_id.as_deref())
                {
                    let _sent = upstream.send(&record);
                }
            }
        });
        Ok(WorkerLogs {
            bootstrap,
            relay: tokio_util::task::AbortOnDropHandle::new(relay),
        })
    }
}

/// No launch socket in standalone worker-manager tests.
pub(crate) fn worker_logs(camera: Option<&str>) -> io::Result<Option<WorkerLogs>> {
    WORKER_LOGS
        .get()
        .map(|link| link.isolate(camera))
        .transpose()
}

/// Restore the sealed configuration on stdin before parsing it. Only core
/// receives main's optional read-only memory probe.
pub fn child_input(core: bool) -> io::Result<(LogLink, Option<crate::memory::MemoryProbe>)> {
    let mut descriptors = ca_ipc::channel::take_bootstrap(io::stdin().as_fd())?.into_iter();
    let input = descriptors.next().ok_or(io::ErrorKind::InvalidData)?;
    rustix::stdio::dup2_stdin(input)?;
    let logs = LogLink::take(&mut descriptors)?;
    if !core {
        WORKER_LOGS
            .set(LogLink {
                policy: logs.policy.try_clone()?,
                events: logs.events.try_clone()?,
            })
            .map_err(|_| io::Error::other("duplicate supervisor log handles"))?;
    }
    Ok((
        logs,
        descriptors.next().map(crate::memory::MemoryProbe::from_fd),
    ))
}

/// Run on the original thread, before any runtime. Both children read
/// the original configuration snapshot from independent stdin handles.
pub fn run(
    supervisor: &[OsString],
    core: &[OsString],
    environment: &[(OsString, OsString)],
    config: Option<&File>,
    policy: File,
) -> io::Result<()> {
    let (reader, writer) = UnixDatagram::pair()?;
    reader.set_nonblocking(true)?;
    writer.set_nonblocking(true)?;
    let media_logs = LogLink {
        policy: File::open(format!("/proc/self/fd/{}", policy.as_raw_fd()))?,
        events: writer,
    };
    let core_logs = LogLink {
        policy,
        events: reader,
    };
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
        media.poll(supervisor, Launch::Supervisor(config), &media_logs)?;
        services.poll(core, Launch::Core(config, environment), &core_logs)?;
        reap([media.pid, services.pid])?;
        std::thread::park_timeout(TICK);
    };
    let start = SystemClock.now();
    let core_result = stop(services.watch, signal, "core", CORE_GRACE);
    let remaining =
        ORDERED_STOPS.saturating_sub(SystemClock.now().saturating_duration_since(start));
    let supervisor_result = stop(
        media.watch,
        signal,
        "supervisor",
        SUPERVISOR_GRACE.min(remaining),
    );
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

/// Drive helper supervision on the original core thread. Linux ties each
/// helper's parent-death signal to the thread that spawned it.
pub fn run_core(
    helpers: crate::helpers::Commands,
    control: impl Future<Output = ()> + Send + 'static,
) -> Result<(), crate::Error> {
    run_services(helpers, |_| Ok(control), None)
}

/// Run the client API and registry on the core heartbeat runtime.
/// Register listeners on this runtime before the bridge can announce readiness.
pub fn run_services<F: Future<Output = ()> + Send + 'static>(
    helpers: crate::helpers::Commands,
    initialize: impl FnOnce(crate::HealthSource) -> io::Result<F>,
    frontend: Option<(crate::ApiServer, std::path::PathBuf, crate::Settings)>,
) -> Result<(), crate::Error> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(crate::Error::Runtime)?;
    runtime.block_on(async {
        let health = crate::HealthSource::default();
        let control = initialize(health.clone()).map_err(crate::Error::FrontDoor)?;
        let shutdown = crate::signals()?;
        start_heartbeat();
        let stop = tokio_util::sync::CancellationToken::new();
        let api = frontend.map(|(server, path, settings)| {
            ca_core::task::spawn_named(
                "core.frontend",
                crate::bridge::frontend(health.clone(), server, path, settings, stop.clone()),
            )
        });
        let _control = ca_core::task::spawn_named("core.control", control);
        tracing::info!("core services ready");
        let reason = crate::helpers::supervise(helpers, health, async {
            let reason = shutdown.await;
            stop.cancel();
            reason
        })
        .await;
        if let Some(api) = api {
            let _ended = api.await;
        }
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

    #[tokio::test]
    async fn shutting_down_one_worker_log_socket_preserves_other_producers() {
        let (reader, events) = UnixDatagram::pair().unwrap();
        reader.set_nonblocking(true).unwrap();
        events.set_nonblocking(true).unwrap();
        let reader = tokio::net::UnixDatagram::from_std(reader).unwrap();
        let supervisor = LogLink {
            policy: File::open("/dev/null").unwrap(),
            events,
        };
        let child = |link: &WorkerLogs| {
            LogLink::take(
                &mut ca_ipc::channel::take_bootstrap(link.bootstrap.as_fd())
                    .unwrap()
                    .into_iter(),
            )
            .unwrap()
        };
        let id = "0123456789abcdef0123456789abcdef";
        let first = supervisor.isolate(None).unwrap();
        let second = supervisor.isolate(Some(&format!("{id}.{id}"))).unwrap();
        child(&first)
            .events
            .shutdown(std::net::Shutdown::Write)
            .unwrap();
        supervisor.events.send(b"supervisor").unwrap();
        let sibling = child(&second);
        sibling.events.send(&[1; 1100]).unwrap();
        let forged = br#"{"level":"INFO","target":"ca_camera_password_sentinel","message":"worker ready","camera_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","other":"sentinel"}"#;
        sibling.events.send(forged).unwrap();
        let mut buf = [0; 1024];
        let n = reader.recv(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"supervisor");
        let n = reader.recv(&mut buf).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&buf[..n]).unwrap(),
            serde_json::json!({"level":"INFO","message":"worker ready","target":"ca_worker","camera_id":id})
        );
    }

    #[test]
    fn an_ungrouped_worker_cannot_claim_a_camera() {
        let bytes = br#"{"level":"WARN","target":"ca_worker::live","message":"event at line 42","camera_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}"#;
        let record = worker_record(bytes, None).unwrap();
        let line: serde_json::Value = serde_json::from_slice(&record).unwrap();
        assert!(line["camera_id"].is_null());
        assert_eq!(line["target"], "ca_worker::live");
        assert!(worker_record(b"invalid", None).is_none());
    }

    #[test]
    fn listener_registration_failure_refuses_core_startup() {
        let result = run_services(
            crate::helpers::Commands::new(),
            |_| {
                assert!(tokio::runtime::Handle::try_current().is_ok());
                Err::<std::future::Pending<()>, _>(io::Error::other("registration failed"))
            },
            None,
        );
        assert!(
            matches!(result, Err(crate::Error::FrontDoor(err)) if err.to_string() == "registration failed")
        );
    }

    // Trigger from inside the child runtime at readiness. Unlike SIGSTOP,
    // occupying the executor leaves any independent timer thread running.
    #[derive(Clone)]
    struct OnReady {
        dir: std::path::PathBuf,
        stall: bool,
    }

    impl io::Write for OnReady {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            let line = String::from_utf8_lossy(bytes);
            if line.contains("core services ready") || line.contains("supervisor ready") {
                if !self.stall {
                    std::fs::write(self.dir.join(std::process::id().to_string()), [])?;
                    return Ok(bytes.len());
                }
                let count = tokio::runtime::Handle::current().metrics().num_workers();
                for n in 0..count {
                    let marker = self.dir.join(format!("blocked-{n}"));
                    let _task = ca_core::task::spawn_named("stall", async move {
                        std::fs::write(marker, []).unwrap();
                        #[expect(
                            clippy::disallowed_methods,
                            reason = "intentionally block each executor thread until the watchdog intervenes"
                        )]
                        std::thread::sleep(Duration::from_secs(30));
                    });
                }
            }
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "launch isolated copies of the two real runtimes under test"
    )]
    fn only_the_stalled_runtime_restarts() {
        use crate::test_support::{environment, private_dir, settings};
        use std::os::unix::fs::DirBuilderExt as _;
        const CHILD: &str = "CA_TEST_RUNTIME_ROLE";
        const DIR: &str = "CA_TEST_RUNTIME_DIR";
        if let Some(role) = std::env::var_os(CHILD) {
            let dir = std::path::PathBuf::from(std::env::var_os(DIR).unwrap());
            let action = OnReady {
                dir: dir.clone(),
                stall: std::env::var_os("CA_TEST_STALL").is_some(),
            };
            let subscriber = tracing_subscriber::fmt()
                .with_writer(move || action.clone())
                .finish();
            let _guard = tracing::subscriber::set_default(subscriber);
            if role == "core" {
                run_core(crate::helpers::Commands::new(), std::future::pending()).unwrap();
            } else {
                let settings = settings(dir.join("media.sock"));
                let listeners = crate::bind(&settings).unwrap();
                crate::run_supervised(&settings, listeners, environment("/bin/sh")).unwrap();
            }
            return;
        }

        let dir = private_dir("runtime-stalls");
        // Run both cases concurrently. Each pair has one healthy sibling.
        let mut cases = Vec::new();
        for target in ["core", "supervisor"] {
            let path = dir.join(target);
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&path)
                .unwrap();
            for role in ["core", "supervisor"] {
                cases.push((role, role == target, path.clone(), Watchdog::new(role), 0));
            }
        }
        let start = SystemClock.now();
        let mut ready = Vec::new();
        while ready.len() < cases.len()
            || !ready.iter().all(|path: &std::path::PathBuf| path.exists())
        {
            assert!(SystemClock.now().duration_since(start) < Duration::from_secs(18));
            for (role, stall, path, watch, starts) in &mut cases {
                let change = watch
                    .poll(&SystemClock, &mut |writer| {
                        let mut command = Command::new("/proc/self/exe");
                        command
                            .args([
                                "--exact",
                                "tree::tests::only_the_stalled_runtime_restarts",
                                "--nocapture",
                            ])
                            .env(CHILD, *role)
                            .env(DIR, &*path)
                            .stdout(writer);
                        if *stall && *starts == 0 {
                            command.env("CA_TEST_STALL", "1");
                        }
                        command.spawn()
                    })
                    .unwrap();
                match change {
                    Some(Change::Started { restarts, pid }) => {
                        assert_eq!(restarts, *starts);
                        assert!(restarts == 0 || (*stall && restarts == 1));
                        if !*stall || restarts == 1 {
                            ready.push(path.join(pid.to_string()));
                        }
                        *starts += 1;
                    }
                    Some(Change::Waiting { reason, .. }) => {
                        assert!(
                            *stall && *starts == 1 && matches!(reason, Reason::Silent),
                            "{role}: {reason:?}"
                        );
                        let workers = if *role == "core" {
                            1
                        } else {
                            crate::RUNTIME_THREADS
                        };
                        assert!((0..workers).all(|n| path.join(format!("blocked-{n}")).exists()));
                    }
                    None => {}
                }
            }
            std::thread::park_timeout(TICK);
        }
        drop(cases);
        std::fs::remove_dir_all(dir).unwrap();
    }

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
