//! `ca-server`: a small, fast, memory-safe media daemon.
//!
//! One binary for main, supervisor, core services, workers and decoders, plus the
//! `ctl` client, dispatched from the
//! command line. The binary is the only
//! place that names concrete sources, outputs and transcoders: it registers
//! the ones its Cargo features enable and hands the registries to
//! `ca-supervisor` or `ca-worker`. It also reads the configuration
//! once and applies the sandbox before any runtime starts. `anyhow` lives
//! here and nowhere else.

use std::os::unix::fs::MetadataExt as _;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use ca_api_types::info::{BuildInfo, LandlockInfo, SandboxInfo};
use ca_codec::transcode::AacToOpus;
use ca_codec::transcode::uplink::ToG711Factory;
use ca_core::clock::SystemClock;
use ca_core::recording::RecordingPolicy;
use ca_core::registry::Registries;
use ca_core::runner::RunnerConfig;
use ca_core::track::TrackLimits;
use ca_sandbox::{Profile, SandboxConfig, SandboxReport};
use ca_supervisor::worker::WorkerConfig;
use ca_supervisor::{Environment, Identity};
use clap::{ArgMatches, CommandFactory as _, FromArgMatches as _};

use crate::cli::{Cli, Command, ServeArgs, WorkerArgs};

mod cli;
mod config;
mod ctl;
mod demand;
mod health;
mod live;
mod logging;

/// Parses the command line and dispatches. Exit code 0 on a clean stop, 1
/// on an error (logged), 2 on a usage error (printed by clap).
fn main() -> ExitCode {
    let matches = Cli::command().get_matches();
    let cli = match Cli::from_arg_matches(&matches) {
        Ok(cli) => cli,
        Err(err) => err.exit(),
    };
    match dispatch(&cli, &matches) {
        Ok(code) => code,
        Err(err) => {
            logging::ensure_fallback();
            tracing::error!(error = format!("{err:#}"), "ca-server failed");
            ExitCode::FAILURE
        }
    }
}

/// Protect the launch environment and configuration even when the host
/// pipes dumps to a collector that ignores `RLIMIT_CORE` (core(5)).
fn disable_core_dumps() -> anyhow::Result<()> {
    use rustix::process::{DumpableBehavior, Resource, Rlimit, set_dumpable_behavior, setrlimit};
    set_dumpable_behavior(DumpableBehavior::NotDumpable).context("PR_SET_DUMPABLE")?;
    setrlimit(
        Resource::Core,
        Rlimit {
            current: Some(0),
            maximum: Some(0),
        },
    )
    .context("RLIMIT_CORE")
}

/// Opts this process out of transparent huge pages (`PR_SET_THP_DISABLE(2)`)
/// before the worker's seccomp filter restricts prctl to thread names.
/// A kernel or container that lacks the option can still run the server.
fn disable_transparent_huge_pages(set_disabled: fn(bool) -> rustix::io::Result<()>) {
    if let Err(error) = set_disabled(true) {
        tracing::warn!(%error, "could not disable transparent huge pages");
    }
}

/// Runs the chosen subcommand.
fn dispatch(cli: &Cli, matches: &ArgMatches) -> anyhow::Result<ExitCode> {
    match &cli.command {
        Command::Serve(args) | Command::CoreServices(args) => {
            let (name, serve_matches) = matches.subcommand().context("serve arguments")?;
            let core = name == "core-services";
            anyhow::ensure!(!core || args.supervisor_parent.is_some(), "missing parent");
            if let Some(parent) = args.supervisor_parent {
                follow_parent(parent)?;
            }
            if let Err(error) = serve(args, serve_matches, core) {
                if args.supervisor_parent.is_some() {
                    logging::ensure_fallback();
                    if core {
                        tracing::error!(error = format!("{error:#}"), "core startup failed");
                    } else {
                        tracing::error!(error = format!("{error:#}"), "supervisor startup failed");
                    }
                    return Ok(ExitCode::from(ca_supervisor::tree::STARTUP_REFUSED));
                }
                return Err(error);
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Worker(args) => {
            worker(args)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Ctl(args) => ctl::run(args),
    }
}

/// The sources, outputs and transcoders this build carries: the only place
/// that names a concrete one. Sources and outputs sit behind their Cargo
/// feature; the transcoders are always there.
fn registries() -> Registries {
    let mut registries = Registries::default();
    // AAC-LC → Opus: pure computation on the side branch, in every build.
    registries
        .transcoders
        .register(Arc::new(AacToOpus::new(Arc::new(SystemClock))));
    // Talk-back to the camera's G.711, framed per backchannel: apart from
    // the downlink list, so no viewer is offered it.
    registries.uplink = Some(Arc::new(ToG711Factory::new(Arc::new(SystemClock))));
    #[cfg(feature = "output-webrtc")]
    registered(
        "webrtc output",
        registries
            .outputs
            .register(Arc::new(ca_webrtc::WebRtcFactory)),
    );
    // The event recordings' container: fragmented MP4.
    #[cfg(feature = "output-recording")]
    {
        registries.recording = Some(Arc::new(ca_mux::Factory));
    }
    // The live outputs' container: one fragment of fragmented MP4 per frame.
    #[cfg(feature = "output-live")]
    {
        registries.live = Some(Arc::new(ca_mux::LiveFactory));
    }
    #[cfg(feature = "source-rtsp")]
    registered(
        "rtsp source",
        registries.sources.register(Arc::new(ca_rtsp::RtspFactory)),
    );
    #[cfg(feature = "source-http")]
    registered(
        "http source",
        registries.sources.register(Arc::new(ca_http::HttpFactory)),
    );
    // WebRTC cameras (Nest, Ring, Matter through Home Assistant): the daemon
    // offers, the control-API client relays the signaling. No address, so
    // a signaled protocol, not a URL scheme.
    #[cfg(feature = "source-webrtc")]
    registered(
        "webrtc source",
        registries
            .sources
            .register_signaled(Arc::new(ca_webrtc::ingest::WebRtcSourceFactory)),
    );
    #[cfg(feature = "source-fake")]
    // With a backchannel, so the talk-back tests reach a worker's arbiter
    // through the control API.
    registered(
        "fake source",
        registries.sources.register(Arc::new(
            ca_core::test_util::FakeSourceFactory::with_backchannel(&["fake"]),
        )),
    );
    #[cfg(feature = "source-fake")]
    // Signaled, so the end-to-end tests reach a worker's signaling through
    // the supervisor.
    registered(
        "signaled fake source",
        registries.sources.register_signaled(Arc::new(
            ca_core::test_util::FakeSignaledSourceFactory::new("fake-signaled"),
        )),
    );
    registries
}

/// Logs a registration [`registries`] could not make: the daemon runs on
/// without `what`, which its `info` then does not list.
#[cfg(any(
    feature = "output-webrtc",
    feature = "source-rtsp",
    feature = "source-http",
    feature = "source-webrtc",
    feature = "source-fake"
))]
fn registered(what: &str, outcome: Result<(), ca_core::registry::RegistryError>) {
    if let Err(err) = outcome {
        tracing::error!(error = %err, "{what} not registered");
    }
}

/// The worker process: logging from its flags, the panic hook, the worker
/// sandbox, then the runtime on the channel it inherited as stdin.
fn worker(args: &WorkerArgs) -> anyhow::Result<()> {
    if args.log_link {
        logging::connect(
            ca_supervisor::tree::LogLink::worker()?,
            logging::Part::Worker,
            args.camera_id.clone(),
        )?;
    }
    logging::init(args.log_format, &args.log_level, Arc::new(SystemClock)).context("logging")?;
    let _process =
        tracing::info_span!("process", kind = "worker", pid = std::process::id()).entered();
    logging::install_panic_hook();
    disable_transparent_huge_pages(rustix::thread::disable_transparent_huge_pages);
    tracing::info!(version = env!("CARGO_PKG_VERSION"), "worker starting");
    let sandbox = SandboxConfig {
        #[cfg(coverage)]
        profile_file: config::profile_file(),
        uid: ca_sandbox::DEFAULT_UID,
        gid: ca_sandbox::DEFAULT_GID,
        worker_address_space: args.worker_address_space,
    };
    // Landlock allows `connect` only on the camera's ports, the ones the
    // supervisor passed; the worker binds no TCP port.
    let connect_ports = args.connect_ports.clone();
    // The supervisor reads the worker's memory through this descriptor:
    // once the worker is not dumpable, its `/proc` entries are closed to
    // the supervisor. There is no `/proc` on macOS.
    let memory = std::fs::File::open("/proc/self/smaps_rollup")
        .ok()
        .map(std::os::fd::OwnedFd::from);
    let profile = Profile::Worker { connect_ports };
    let report = ca_sandbox::apply(&profile, &sandbox).context("sandbox")?;
    logging::watch()?;
    let settings = ca_worker::Settings {
        sandbox: Some(serde_json::to_string(&sandbox_info(&report))?),
        live: live_settings(args),
        worker_threads: args.worker_threads,
        limits: track_limits(args),
        runner: RunnerConfig::default(),
        session: ca_core::session::SessionLimits::default(),
        max_sessions: args.max_sessions,
        // The filter keeps the shared socket to sending at this number; the
        // control channel stays on standard input, `WORKER_CONTROL_FD`.
        shared_udp_fd: Some(ca_sandbox::WORKER_SHARED_UDP_FD),
        recording: recording_settings(args),
    };
    let reason = ca_worker::run(&settings, registries(), memory).context("worker")?;
    tracing::info!(reason = ?reason, "worker exited");
    Ok(())
}

/// The worker's track limits: the pre-record ring's bound from the flag its
/// supervisor passed, the rest the defaults.
fn track_limits(args: &WorkerArgs) -> TrackLimits {
    TrackLimits {
        prerecord_bytes: args.max_prerecord_bytes,
        ..TrackLimits::default()
    }
}

/// The worker's live output limits from the flags its supervisor passed,
/// the values the supervisor checks live outputs against.
const fn live_settings(args: &WorkerArgs) -> ca_worker::LiveSettings {
    ca_worker::LiveSettings {
        start_timeout: Duration::from_millis(args.live_start_timeout_ms),
        max_outputs: args.max_live,
    }
}

/// The worker's recording limits from the flags its supervisor passed, the
/// values the supervisor checks recordings against.
fn recording_settings(args: &WorkerArgs) -> ca_worker::RecordingSettings {
    ca_worker::RecordingSettings {
        policy: RecordingPolicy {
            queue_bytes: args.recording_queue_bytes,
            ..RecordingPolicy::default()
        },
        max_duration: Duration::from_millis(args.max_recording_ms),
        start_timeout: Duration::from_millis(args.recording_start_timeout_ms),
        max_recordings: args.max_recordings,
    }
}

/// Linux clears the parent-death signal on credential changes. Re-arm it
/// and check for reparenting before entering either runtime.
fn follow_parent(parent: i32) -> anyhow::Result<()> {
    anyhow::ensure!(parent > 0, "invalid parent PID");
    let pid = rustix::process::Pid::from_raw(parent).context("invalid parent PID")?;
    ca_supervisor::watchdog::end_with_parent(pid)?;
    Ok(())
}

/// Preserve the original configuration across restarts without exposing it
/// in argv or allowing either child to modify the next child's input.
fn snapshot(text: &str) -> std::io::Result<std::fs::File> {
    use rustix::fs::{MemfdFlags, memfd_create};
    let flags = MemfdFlags::CLOEXEC.union(MemfdFlags::ALLOW_SEALING);
    seal_snapshot(text, memfd_create("ca-config", flags))
}

/// Never pass an incomplete or writable snapshot to a child. Propagate
/// allocation, write and sealing failures to the initial caller.
fn seal_snapshot(
    text: &str,
    descriptor: rustix::io::Result<std::os::fd::OwnedFd>,
) -> std::io::Result<std::fs::File> {
    use rustix::fs::{SealFlags, fcntl_add_seals};
    use std::io::Write as _;
    let mut file = std::fs::File::from(descriptor?);
    file.write_all(text.as_bytes())?;
    fcntl_add_seals(
        &file,
        SealFlags::WRITE
            .union(SealFlags::GROW)
            .union(SealFlags::SHRINK)
            .union(SealFlags::SEAL),
    )?;
    Ok(file)
}

/// A root launch must still be able to signal both children after setresuid(2).
fn check_signal_access(
    root: bool,
    effective: impl FnOnce() -> rustix::io::Result<rustix::thread::CapabilitySet>,
) -> anyhow::Result<()> {
    if root {
        anyhow::ensure!(
            effective()
                .context("reading effective capabilities")?
                .contains(rustix::thread::CapabilitySet::KILL),
            "root launch requires effective CAP_KILL to signal children after they drop privileges"
        );
    }
    Ok(())
}

/// The scratch image has a writable service directory beside the admin
/// socket. For a root-only parent, use a service-private directory in /tmp.
/// The main PID stays stable across either child's restart.
fn core_socket(
    socket: &std::path::Path,
    owners: ca_supervisor::Owners,
    parent: &str,
) -> std::path::PathBuf {
    use std::os::unix::fs::MetadataExt as _;
    if owners.starting != 0 {
        return socket.to_path_buf();
    }
    let uid = owners.drop_to;
    let directory = socket
        .parent()
        .filter(|dir| std::fs::metadata(dir).is_ok_and(|meta| meta.uid() == uid))
        .map_or_else(
            || std::path::PathBuf::from(format!("/tmp/ca-core-{uid}")),
            std::path::Path::to_path_buf,
        );
    let candidate = directory.join(format!("core-{parent}.sock"));
    if candidate == socket {
        directory.join(format!("private-{parent}.sock"))
    } else {
        candidate
    }
}

/// Both children derive the same private name, even if the configured
/// public socket already uses the default IPC name.
fn ipc_socket(
    admin: &std::path::Path,
    service: &std::path::Path,
    parent: i32,
) -> std::path::PathBuf {
    let candidate = service.with_file_name(format!("ipc-{parent}.sock"));
    if candidate == admin {
        service.with_file_name(format!("media-{parent}.sock"))
    } else {
        candidate
    }
}

/// A short control filename can fit in `sockaddr_un` while its generated
/// siblings do not. Address those through the same directory using Linux
/// `proc_pid_fd(5)`. Keep the descriptor alive through every reconnect.
fn socket_address(
    path: std::path::PathBuf,
) -> anyhow::Result<(std::path::PathBuf, Option<std::fs::File>)> {
    use std::os::fd::AsRawFd as _;
    if std::os::unix::net::SocketAddr::from_pathname(&path).is_ok() {
        return Ok((path, None));
    }
    let dir = std::fs::File::open(path.parent().context("missing private socket directory")?)?;
    let alias = std::path::PathBuf::from(format!("/proc/self/fd/{}", dir.as_raw_fd()))
        .join(path.file_name().context("missing private socket name")?);
    Ok((alias, Some(dir)))
}

/// Only the service account creates the fallback directory. Never follow
/// a planted symlink. The listener checks owner and mode before binding.
fn prepare_core_socket(
    path: &std::path::Path,
    owners: ca_supervisor::Owners,
) -> anyhow::Result<()> {
    use std::os::unix::fs::DirBuilderExt as _;
    // Non-root launches require an existing configured directory.
    if owners.starting != 0 {
        return Ok(());
    }
    let dir = path.parent().context("core socket directory")?;
    if let Err(error) = std::fs::DirBuilder::new().mode(0o700).create(dir)
        && error.kind() != std::io::ErrorKind::AlreadyExists
    {
        return Err(error.into());
    }
    anyhow::ensure!(
        dir.symlink_metadata()?.is_dir(),
        "invalid core socket directory"
    );
    Ok(())
}

/// Only environment keys declared by the serve command reach core.
fn core_uses_variable(serve: &clap::Command, key: &std::ffi::OsStr) -> bool {
    serve.get_arguments().any(|arg| arg.get_env() == Some(key))
}

/// Keep the original writer for core. Opening a new file description through
/// procfs must never grant write access, even without Landlock.
fn log_policy() -> std::io::Result<std::fs::File> {
    let policy = std::fs::File::from(rustix::fs::memfd_create(
        "ca-levels",
        rustix::fs::MemfdFlags::CLOEXEC | rustix::fs::MemfdFlags::ALLOW_SEALING,
    )?);
    policy.set_len(1)?;
    rustix::fs::fchmod(&policy, rustix::fs::Mode::RUSR)?;
    rustix::fs::fcntl_add_seals(
        &policy,
        rustix::fs::SealFlags::GROW | rustix::fs::SealFlags::SHRINK | rustix::fs::SealFlags::SEAL,
    )?;
    Ok(policy)
}

/// Only main keeps the launching credentials for future privileged binds.
/// It never opens a listener or starts a runtime.
fn start_tree(text: Option<&str>) -> anyhow::Result<()> {
    check_signal_access(rustix::process::geteuid().is_root(), || {
        rustix::thread::capabilities(None).map(|sets| sets.effective)
    })?;
    let parent = std::process::id().to_string();
    let supervisor = ["serve".into(), "--supervisor-parent".into(), parent.into()]
        .into_iter()
        .chain(std::env::args_os().skip(2))
        .collect::<Vec<_>>();
    let mut core = supervisor.clone();
    if let Some(name) = core.first_mut() {
        *name = "core-services".into();
    }
    // The core needs the same resolved listener and resource settings,
    // without inheriting unrelated credentials from main's environment.
    let cli = Cli::command();
    let serve = cli.find_subcommand("serve").context("serve arguments")?;
    let environment = std::env::vars_os()
        .filter(|(key, _)| core_uses_variable(serve, key))
        .collect::<Vec<_>>();
    ca_supervisor::tree::run(
        &supervisor,
        &core,
        &environment,
        text.map(snapshot).transpose()?.as_ref(),
        log_policy()?,
    )?;
    Ok(())
}

/// Only a root launch can initialize root-owned settings before the UID change.
/// Service-owned directories must be opened with the service account's rights.
fn root_owned_data(starting_uid: u32, data: Option<&std::path::Path>) -> bool {
    starting_uid == 0 && data.is_some_and(|dir| dir.metadata().is_ok_and(|meta| meta.uid() == 0))
}

/// Core owns the authenticated API and consumes worker pipes after dropping privileges.
fn run_core(
    main_memory: Option<ca_supervisor::memory::MemoryProbe>,
    settings: config::Settings,
    parent: i32,
    socket: std::path::PathBuf,
    private: std::path::PathBuf,
    #[cfg(feature = "source-fake")] test_demand: Option<&std::path::PathBuf>,
) -> anyhow::Result<()> {
    let _span = tracing::info_span!("process", kind = "core", pid = std::process::id()).entered();
    logging::install_panic_hook();
    disable_transparent_huge_pages(rustix::thread::disable_transparent_huge_pages);
    let data = settings.data_dir.as_deref();
    let privileged = root_owned_data(settings.supervisor.owners.starting, data);
    let mut store = data
        .filter(|_| privileged)
        .map(ca_store::Store::open)
        .transpose()
        .context("persistent settings")?;
    let public = settings
        .api_listen
        .map(std::net::TcpListener::bind)
        .transpose()
        .context("public API socket")?;
    let mut info = None;
    if let Some(listener) = &public {
        listener.set_nonblocking(true)?;
        ca_public::Logs::enable();
        if privileged {
            info = Some(ca_public::ServerInfo::load(store.as_mut())?);
        }
    }
    let mut server = ca_supervisor::bind_api(&settings.supervisor).context("sockets")?;
    let ids = ca_sandbox::drop_privileges(&settings.sandbox)?;
    disable_core_dumps()?;
    follow_parent(parent)?;
    if let Some(dir) = data.filter(|_| !privileged) {
        store = Some(ca_store::Store::open(dir).context("persistent settings")?);
    }
    if settings.supervisor.owners.starting == 0 {
        prepare_core_socket(&socket, settings.supervisor.owners)?;
    }
    let (socket, _service_dir) = socket_address(socket)?;
    let (private, _ipc_dir) = socket_address(private)?;
    if settings.supervisor.owners.starting == 0 {
        server.bind_core(&socket).context("core socket")?;
    }
    tracing::info!(
        uid = ids.0,
        gid = ids.1,
        target_uid = settings.sandbox.uid,
        target_gid = settings.sandbox.gid,
        "core credentials applied"
    );
    if public.is_some() && !privileged {
        info = Some(ca_public::ServerInfo::load(store.as_mut())?);
    }
    let (sender, demand) = tokio::sync::watch::channel(None);
    let registry = demand::registry(
        store,
        privileged,
        settings.supervisor.limits,
        sender.clone(),
    )?;
    #[cfg(feature = "source-fake")]
    if let Some(path) = test_demand {
        let snapshot = serde_json::from_slice(&std::fs::read(path)?)
            .map_err(|_| anyhow::anyhow!("invalid test demand snapshot"))?;
        sender.send_replace(Some(snapshot));
    }
    logging::watch()?;
    ca_supervisor::tree::run_services(
        ca_supervisor::helpers::Commands::new(),
        move |health| {
            logging::collect()?;
            let state = ca_public::Health::default();
            let (live, live_requests) = ca_public::Live::channel();
            let (api, retained) = match public.zip(info) {
                Some((listener, hello)) => (
                    Some(ca_public::prepare(
                        listener,
                        hello,
                        registry,
                        state.clone(),
                        live,
                        settings.ingress,
                    )?),
                    None,
                ),
                None => (None, Some(registry)),
            };
            Ok(async move {
                // Keep the demand publisher alive even without a TCP listener.
                let _registry = retained;
                let follow = demand::follow(socket.clone(), demand);
                if let Some(api) = api {
                    tokio::join!(
                        follow,
                        api,
                        health::run(state, health, main_memory, parent),
                        live::run(socket, live_requests)
                    );
                } else {
                    follow.await;
                }
            })
        },
        Some((server, private, settings.supervisor)),
    )?;
    Ok(())
}

/// The supervisor process, in the documented startup order: configuration,
/// logging, panic hook, the control socket, sandbox, runtime.
fn serve(args: &ServeArgs, matches: &ArgMatches, core: bool) -> anyhow::Result<()> {
    // Protect main before it reads the snapshot. The supervisor also
    // reapplies PR_SET_DUMPABLE in its sandbox after dropping privileges.
    disable_core_dumps()?;
    let main_memory = if args.supervisor_parent.is_some() {
        let (logs, memory) = ca_supervisor::tree::child_input(core)?;
        logging::connect(
            logs,
            if core {
                logging::Part::Core
            } else {
                logging::Part::Supervisor
            },
            None,
        )?;
        memory
    } else {
        None
    };
    let (settings, provenance, text) = config::load(args, matches).context("configuration")?;
    // Each child inherits this log sink as stderr; its own stdout carries
    // only private watchdog heartbeats. Early CLI errors still use stderr.
    if args.supervisor_parent.is_none() {
        rustix::stdio::dup2_stderr(std::io::stdout())?;
    }
    logging::init(
        settings.log.format,
        &settings.log.level,
        Arc::new(SystemClock),
    )
    .context("logging")?;
    let Some(parent) = args.supervisor_parent else {
        logging::install_panic_hook();
        disable_transparent_huge_pages(rustix::thread::disable_transparent_huge_pages);
        return start_tree(text.as_deref());
    };
    drop(text);
    let socket = core_socket(
        &settings.supervisor.socket,
        settings.supervisor.owners,
        &parent.to_string(),
    );
    let private = ipc_socket(&settings.supervisor.socket, &socket, parent);
    if core {
        return run_core(
            main_memory,
            settings,
            parent,
            socket,
            private,
            #[cfg(feature = "source-fake")]
            args.test_demand.as_ref(),
        );
    }
    let _process =
        tracing::info_span!("process", kind = "supervisor", pid = std::process::id()).entered();
    logging::install_panic_hook();
    disable_transparent_huge_pages(rustix::thread::disable_transparent_huge_pages);
    tracing::info!(version = env!("CARGO_PKG_VERSION"), "ca-server starting");
    config::log_effective(&provenance, &settings.log);

    let ports = ca_supervisor::bind_ports(&settings.supervisor).context("sockets")?;
    ca_sandbox::drop_privileges(&settings.sandbox)?;
    disable_core_dumps()?;
    follow_parent(parent)?;
    prepare_core_socket(&private, settings.supervisor.owners)?;
    let (private, directory) = socket_address(private)?;
    let listeners = ports.attach(&private).context("core IPC socket")?;
    drop(directory);
    let binary = std::path::PathBuf::from("/proc/self/exe");
    let profile = Profile::Supervisor {
        binary: binary.clone(),
        state_dir: None,
    };
    let report = ca_sandbox::apply(&profile, &settings.sandbox).context("sandbox")?;
    drop(profile);
    logging::watch()?;
    follow_parent(parent)?;

    let limits = &settings.supervisor.limits;
    let environment = Environment {
        registries: registries(),
        worker: WorkerConfig {
            binary,
            log_format: settings.log.format.name().to_owned(),
            // The effective filter, `RUST_LOG` included: workers start
            // with an empty environment and log exactly as the supervisor.
            log_level: settings.log.level.clone(),
            worker_threads: limits.worker_threads,
            worker_address_space: limits.worker_address_space,
            max_sessions: limits.max_sessions,
            recordings: limits.recordings,
            live: limits.live,
        },
        udp: None,
        front_door: None,
        identity: Identity {
            version: env!("CARGO_PKG_VERSION").to_owned(),
            build: BuildInfo {
                target: env!("CA_TARGET").to_owned(),
                rustc: env!("CA_RUSTC").to_owned(),
            },
            sandbox: sandbox_info(&report),
        },
    };
    let reason = ca_supervisor::run_supervised(&settings.supervisor, listeners, environment)
        .context("supervisor")?;
    tracing::info!(reason = reason.name(), "ca-server exited");
    Ok(())
}

/// Map only the two supported layer states onto the wire.
fn layer_status(status: ca_sandbox::LayerStatus) -> ca_api_types::info::LayerStatus {
    match status {
        ca_sandbox::LayerStatus::Enforced => ca_api_types::info::LayerStatus::Enforced,
        ca_sandbox::LayerStatus::Unavailable => ca_api_types::info::LayerStatus::Unavailable,
    }
}

/// The sandbox report as `info.sandbox` shows it.
fn sandbox_info(report: &SandboxReport) -> SandboxInfo {
    SandboxInfo {
        uid: report.uid,
        gid: report.gid,
        no_new_privs: report.no_new_privs,
        seccomp: layer_status(report.seccomp),
        landlock: LandlockInfo {
            fs: layer_status(report.landlock.fs),
            net: layer_status(report.landlock.net),
            abi: report.landlock.abi,
        },
        notes: report.notes.clone(),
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

    #[test]
    fn only_root_launches_with_root_owned_data_load_settings_before_dropping_privileges() {
        let root = Some(std::path::Path::new("/"));
        assert!(root_owned_data(0, root));
        assert!(!root_owned_data(65534, root));
        assert!(!root_owned_data(0, None));
    }

    #[test]
    fn core_inherits_only_environment_variables_declared_by_serve() {
        let cli = Cli::command();
        let serve = cli.find_subcommand("serve").unwrap();
        for name in ["CA_SOCKET", "CA_USER", "CA_API_LISTEN", "RUST_LOG"] {
            assert!(core_uses_variable(serve, name.as_ref()), "{name}");
        }
        for name in ["CA_UNRELATED", "CA_SOCKET_SUFFIX", "HOME", "PATH", ""] {
            assert!(!core_uses_variable(serve, name.as_ref()), "{name}");
        }
    }

    #[test]
    fn long_socket_directory_keeps_private_listeners_reachable() {
        use std::os::unix::net::{UnixListener, UnixStream};
        // unix(7) allows 107 pathname bytes plus the terminating NUL.
        let dir = std::path::PathBuf::from(format!("/tmp/ca-long-{:0>92}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let admin = dir.join("a");
        let _control = UnixListener::bind(&admin).unwrap();
        let service = dir.join("core-1234567.sock");
        for path in [ipc_socket(&admin, &service, 1_234_567), service] {
            let (bind, _server_dir) = socket_address(path.clone()).unwrap();
            assert_ne!(bind, path);
            let listener = UnixListener::bind(bind).unwrap();
            let (connect, _client_dir) = socket_address(path.clone()).unwrap();
            for _ in 0..2 {
                let _client = UnixStream::connect(&connect).unwrap();
                let _accepted = listener.accept().unwrap();
            }
            assert!(path.exists());
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn private_core_socket_uses_a_service_directory_only_for_root_launches() {
        use ca_supervisor::Owners;
        use std::os::unix::fs::MetadataExt as _;
        let dir = std::env::temp_dir().join(format!("ca-socket-test-{}", std::process::id()));
        let socket = dir.join("core-1.sock");
        let root = Owners::new(0, 1000);
        prepare_core_socket(&socket, Owners::only(1000)).unwrap();
        assert!(!dir.exists());
        prepare_core_socket(&socket, root).unwrap();
        prepare_core_socket(&socket, root).unwrap();
        let private = dir.join("ipc-1.sock");
        assert_eq!(ipc_socket(&socket, &socket, 1), private);
        assert_eq!(ipc_socket(&private, &private, 1), dir.join("media-1.sock"));
        assert_eq!(ipc_socket(&private, &socket, 2), dir.join("ipc-2.sock"));
        let meta = dir.metadata().unwrap();
        assert_eq!(meta.mode() & 0o777, 0o700);
        assert_eq!(core_socket(&socket, Owners::only(1000), "1"), socket);
        let service = Owners::new(0, meta.uid());
        assert_eq!(
            core_socket(&socket, service, "1"),
            dir.join("private-1.sock")
        );
        assert_eq!(core_socket(&socket, service, "2"), dir.join("core-2.sock"));
        let other = meta.uid() + 1;
        assert_eq!(
            core_socket(&socket, Owners::new(0, other), "1"),
            std::path::PathBuf::from(format!("/tmp/ca-core-{other}/core-1.sock"))
        );
        std::os::unix::fs::symlink(&dir, dir.join("link")).unwrap();
        assert!(prepare_core_socket(&dir.join("link/core.sock"), root).is_err());
        assert!(prepare_core_socket(&dir.join("missing/subdir/core.sock"), root).is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn root_must_be_able_to_signal_children_after_the_drop() {
        use rustix::thread::CapabilitySet;
        let drop_only = CapabilitySet::SETUID | CapabilitySet::SETGID;
        let error = check_signal_access(true, || Ok(drop_only)).unwrap_err();
        assert!(error.to_string().contains("CAP_KILL"));
        check_signal_access(true, || Ok(drop_only | CapabilitySet::KILL)).unwrap();
        check_signal_access(false, || panic!("non-root keeps its uid")).unwrap();
        assert!(check_signal_access(true, || Err(rustix::io::Errno::PERM)).is_err());
    }

    #[test]
    fn reopening_the_policy_cannot_upgrade_the_reader() {
        use std::os::{
            fd::AsRawFd as _,
            unix::fs::{FileExt as _, PermissionsExt as _},
        };
        let writer = log_policy().unwrap();
        assert_eq!(
            writer.metadata().unwrap().permissions().mode() & 0o777,
            0o400
        );
        let reader = std::fs::File::open(format!("/proc/self/fd/{}", writer.as_raw_fd())).unwrap();
        writer.write_all_at(&[42], 0).unwrap();
        let mut byte = [0];
        reader.read_exact_at(&mut byte, 0).unwrap();
        assert_eq!(byte, [42]);
        if !rustix::process::geteuid().is_root() {
            assert_eq!(
                std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(format!("/proc/self/fd/{}", reader.as_raw_fd()))
                    .unwrap_err()
                    .kind(),
                std::io::ErrorKind::PermissionDenied
            );
        }
    }

    #[test]
    fn a_missing_or_unsealable_snapshot_stops_startup() {
        use rustix::fs::{MemfdFlags, memfd_create};
        let error = seal_snapshot("settings", Err(rustix::io::Errno::MFILE)).unwrap_err();
        assert_eq!(
            error.raw_os_error(),
            Some(rustix::io::Errno::MFILE.raw_os_error())
        );
        let sealed = memfd_create("test", MemfdFlags::CLOEXEC);
        assert_eq!(
            seal_snapshot("settings", sealed).unwrap_err().kind(),
            std::io::ErrorKind::PermissionDenied
        );
        let read_only = std::fs::File::open("/dev/null").unwrap();
        assert!(seal_snapshot("settings", Ok(read_only.into())).is_err());
    }

    #[test]
    fn a_supervisor_cannot_modify_the_next_launch_configuration() {
        use std::io::{Read as _, Seek as _, Write as _};
        let mut file = snapshot("socket = 'original'").unwrap();
        assert!(file.set_len(0).is_err());
        assert!(file.write_all(b"extra").is_err());
        file.rewind().unwrap();
        assert!(file.write_all(b"replace").is_err());
        file.rewind().unwrap();
        let mut text = String::new();
        file.read_to_string(&mut text).unwrap();
        assert_eq!(text, "socket = 'original'");
    }

    #[test]
    fn pr_set_thp_disable_only_warns_on_failure() {
        let success = logging::capture_logs(|| {
            disable_transparent_huge_pages(|disabled| {
                assert!(disabled);
                Ok(())
            });
        });
        assert!(success.is_empty(), "{success}");

        let logs = logging::capture_logs(|| {
            disable_transparent_huge_pages(|disabled| {
                assert!(disabled);
                Err(rustix::io::Errno::PERM)
            });
        });
        assert!(logs.contains("WARN"), "{logs}");
        assert!(
            logs.contains("could not disable transparent huge pages"),
            "{logs}"
        );
    }

    #[test]
    fn the_sandbox_report_maps_onto_the_api_shape() {
        use ca_api_types::info::LayerStatus as Status;
        use ca_sandbox::{LandlockReport, LayerStatus};
        let report = SandboxReport {
            uid: 65534,
            gid: 65534,
            no_new_privs: true,
            seccomp: LayerStatus::Unavailable,
            landlock: LandlockReport {
                fs: LayerStatus::Enforced,
                net: LayerStatus::Unavailable,
                abi: 3,
            },
            notes: vec!["seccomp: unavailable on this platform".into()],
        };
        let info = sandbox_info(&report);
        assert_eq!((info.uid, info.gid), (65534, 65534));
        assert!(info.no_new_privs);
        assert_eq!(info.seccomp, Status::Unavailable);
        assert_eq!(
            (info.landlock.fs, info.landlock.net, info.landlock.abi),
            (Status::Enforced, Status::Unavailable, 3)
        );
        assert_eq!(info.notes.len(), 1);
        assert_ne!(env!("CA_TARGET"), "");
        assert!(env!("CA_RUSTC").starts_with('1'), "{}", env!("CA_RUSTC"));
    }

    #[test]
    fn a_worker_runs_its_live_outputs_under_the_limits_its_flags_pass() {
        let matches = Cli::command()
            .try_get_matches_from([
                "ca-server",
                "worker",
                "--live-start-timeout-ms",
                "2500",
                "--max-live",
                "3",
            ])
            .unwrap();
        let args = WorkerArgs::from_arg_matches(
            matches
                .subcommand_matches("worker")
                .expect("the worker subcommand"),
        )
        .unwrap();
        assert_eq!(
            live_settings(&args),
            ca_worker::LiveSettings {
                start_timeout: Duration::from_millis(2_500),
                max_outputs: 3,
            }
        );
    }

    #[test]
    fn a_worker_runs_its_recordings_under_the_limits_its_flags_pass() {
        let matches = Cli::command()
            .try_get_matches_from([
                "ca-server",
                "worker",
                "--max-prerecord-bytes",
                "1048576",
                "--max-recording-ms",
                "45000",
                "--recording-queue-bytes",
                "65536",
                "--recording-start-timeout-ms",
                "2500",
                "--max-recordings",
                "3",
            ])
            .unwrap();
        let args =
            WorkerArgs::from_arg_matches(matches.subcommand_matches("worker").unwrap()).unwrap();
        assert_eq!(
            recording_settings(&args),
            ca_worker::RecordingSettings {
                policy: RecordingPolicy {
                    queue_bytes: 1 << 16,
                    ..RecordingPolicy::default()
                },
                max_duration: Duration::from_secs(45),
                start_timeout: Duration::from_millis(2_500),
                max_recordings: 3,
            }
        );
        assert_eq!(track_limits(&args).prerecord_bytes, 1 << 20);
    }

    /// The registries of a build with every feature hold the live container.
    #[cfg(feature = "output-live")]
    #[test]
    fn the_live_output_is_registered_behind_its_feature() {
        let registries = registries();
        let live = registries.live.expect("a live output");
        assert!(live.accepts(&ca_core::codec::Codec::Opus { channels: 2 }));
        assert!(
            !live.accepts(&ca_core::codec::Codec::Pcmu),
            "no G.711 in MP4"
        );
    }

    /// The registries of a build with every feature hold the recording container.
    #[cfg(feature = "output-recording")]
    #[test]
    fn the_recording_output_is_registered_behind_its_feature() {
        let registries = registries();
        let recording = registries.recording.expect("a recording output");
        let h264 = ca_core::codec::Codec::H264 {
            profile_level_id: None,
            sps: None,
            pps: None,
        };
        assert!(!recording.accepts(&h264), "fMP4 needs the parameter sets");
    }

    /// The registries of a build with the WebRTC source hold it as the
    /// signaled protocol `webrtc`, no URL protocol.
    #[cfg(feature = "source-webrtc")]
    #[test]
    fn the_webrtc_source_is_registered_behind_its_feature() {
        let registries = registries();
        assert!(registries.sources.protocols().contains(&"webrtc"));
        assert!(registries.sources.get("webrtc").is_none());
        let webrtc = registries
            .sources
            .signaled("webrtc")
            .expect("the webrtc factory");
        assert_eq!(webrtc.protocol(), "webrtc");
    }

    #[cfg(any(
        feature = "output-webrtc",
        feature = "source-rtsp",
        feature = "source-http",
        feature = "source-webrtc",
        feature = "source-fake"
    ))]
    #[test]
    fn a_refused_registration_is_logged_and_an_accepted_one_is_not() {
        use ca_core::registry::RegistryError;
        let logs = logging::capture_logs(|| {
            registered("fake source", Ok(()));
            registered("fake source", Err(RegistryError::DuplicateProtocol("fake")));
        });
        assert_eq!(logs.lines().count(), 1, "{logs}");
        assert!(logs.contains("ERROR"), "{logs}");
        assert!(logs.contains("fake source not registered"), "{logs}");
        assert!(
            logs.contains("protocol fake is already registered"),
            "{logs}"
        );
    }
}
