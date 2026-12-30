//! The log subscriber and panic hook. Serve routes inherited stderr to stdout,
//! filtered by the effective level the configuration resolved (`RUST_LOG`
//! when valid, else `log.level`; workers get it as `--log-level`).
//!
//! Every process kind inherits stderr and tags its lines with the
//! `process` span (`kind`, `pid`). A panic is logged with its message and
//! location before `panic = "abort"` ends the process.
//!
//! The crates that log through the `log` facade instead of `tracing`
//! (dimpl, sctp-proto, mpeg2ts-reader, symphonia) reach the
//! same subscriber through tracing-log, under the same filter, each call
//! site throttled like the daemon's own repeating media-path conditions.
//!
//! retina logs through `tracing` itself: its events reach the lines
//! throttled per call site the same way, scrubbed of URLs and capped, and
//! its spans, which carry the request's URL, are never created
//! ([`retina`], and the global filter of [`subscriber`]).

use std::sync::Arc;

use ca_core::clock::Clock;
use ca_core::throttle::{CallSites, summary};
use tracing_log::{AsLog as _, LogTracer};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

use crate::config::LogFormat;

/// Service-specific digit in the shared policy. Main has no runtime role.
#[derive(Clone, Copy)]
pub(crate) enum Part {
    /// Public API and registry.
    Core,
    /// Camera manager.
    Supervisor,
    /// One camera and all its sources.
    Worker,
}

/// Set once before installing the subscriber.
struct Runtime {
    /// The policy is never interpreted as a free-form filter.
    policy: std::fs::File,
    /// Which level applies to this process.
    part: Part,
    /// Only core holds the event reader.
    reader: Option<std::os::unix::net::UnixDatagram>,
    /// One camera for the worker's entire lifetime.
    camera: Option<String>,
}

/// Child-only logging state.
static RUNTIME: std::sync::OnceLock<Runtime> = std::sync::OnceLock::new();
/// Subscriber handle and the policy byte applied at startup.
static RELOAD: std::sync::OnceLock<(
    tracing_subscriber::reload::Handle<EnvFilter, tracing_subscriber::Registry>,
    u8,
)> = std::sync::OnceLock::new();

/// Install inherited handles before the first log line.
pub(crate) fn connect(
    link: ca_supervisor::tree::LogLink,
    part: Part,
    camera: Option<String>,
) -> std::io::Result<()> {
    let reader = if matches!(part, Part::Core) {
        ca_public::Logs::configure(link.policy.try_clone()?);
        Some(link.events)
    } else {
        ca_public::Logs::forward(link.events, camera.clone());
        None
    };
    RUNTIME
        .set(Runtime {
            policy: link.policy,
            part,
            reader,
            camera,
        })
        .map_err(|_| std::io::Error::other("logging already connected"))
}

/// Register the nonblocking event reader on core's runtime.
pub(crate) fn collect() -> std::io::Result<()> {
    if let Some(reader) = RUNTIME.get().and_then(|runtime| runtime.reader.as_ref()) {
        let socket = tokio::net::UnixDatagram::from_std(reader.try_clone()?)?;
        ca_core::task::spawn_named("logs.collect", ca_public::Logs::collect(socket));
    }
    Ok(())
}

/// Read all overrides in one positional read without sharing file offsets.
fn current(runtime: &Runtime) -> Option<u8> {
    use std::os::unix::fs::FileExt as _;
    let mut value = [0];
    runtime.policy.read_exact_at(&mut value, 0).ok()?;
    let [byte] = value;
    Some(byte)
}

/// Decode the three base-six digits emitted by the public command.
fn level(byte: u8, part: Part) -> Option<&'static str> {
    let value = byte.checked_sub(1)?;
    let digit = match part {
        Part::Core => value % 6,
        Part::Supervisor => (value / 6) % 6,
        Part::Worker => value / 36,
    };
    ["off", "error", "warn", "info", "debug", "trace"]
        .get(usize::from(digit))
        .copied()
}

/// Preserve camera context across reloads, including spans created while
/// output is off. This target is reserved for spans and emits no events.
fn service_filter(level: &str) -> Result<EnvFilter, tracing_subscriber::filter::ParseError> {
    Ok(EnvFilter::try_new(level)?.add_directive("ca_camera_context=error".parse()?))
}

/// Poll the shared byte off the media path. Start only after credentials
/// and sandbox installation, so the watcher inherits every restriction.
pub(crate) fn watch() -> std::io::Result<()> {
    let (Some(runtime), Some((handle, initial))) = (RUNTIME.get(), RELOAD.get()) else {
        return Ok(());
    };
    std::thread::Builder::new()
        .name("log-level".into())
        .stack_size(256 * 1024)
        .spawn(move || {
            let mut applied = *initial;
            loop {
                std::thread::park_timeout(std::time::Duration::from_millis(200));
                if let Some(byte) = current(runtime)
                    && byte != applied
                    && let Some(next) = level(byte, runtime.part)
                {
                    if level(applied, runtime.part) != Some(next) {
                        let Ok(filter) = service_filter(next) else {
                            break;
                        };
                        if handle.reload(filter).is_err() {
                            break;
                        }
                        log::set_max_level(tracing::level_filters::LevelFilter::current().as_log());
                        tracing::info!(level = next, "log level changed");
                    }
                    applied = byte;
                }
            }
        })?;
    Ok(())
}

/// The worker's identity also applies to events emitted outside a task span.
struct Writer(LogFormat);
/// A complete line is emitted in a single write to the inherited log sink.
struct Record(LogFormat);

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Writer {
    type Writer = Record;
    fn make_writer(&'a self) -> Record {
        Record(self.0)
    }
}
impl std::io::Write for Record {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let mut sink = std::io::stderr().lock();
        if let Some(id) = RUNTIME.get().and_then(|r| r.camera.as_ref()) {
            let mut line = Vec::new();
            match self.0 {
                LogFormat::Json => {
                    if let Some(rest) = bytes.strip_prefix(b"{") {
                        write!(line, "{{\"camera_id\":{},", serde_json::to_string(id)?)?;
                        line.extend_from_slice(rest);
                    } else {
                        line.extend_from_slice(bytes);
                    }
                }
                LogFormat::Text => {
                    write!(line, "camera_id={id:?} ")?;
                    line.extend_from_slice(bytes);
                }
            }
            sink.write_all(&line)?;
        } else {
            sink.write_all(bytes)?;
        }
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        std::io::stderr().flush()
    }
}

/// Why logging could not start.
#[derive(Debug, thiserror::Error)]
pub(crate) enum LoggingError {
    /// `log.level` is not a level or filter directive.
    #[error("log level {level:?} is not a level or filter directive: {source}")]
    Level {
        /// The offending text.
        level: String,
        /// The parser's error.
        #[source]
        source: tracing_subscriber::filter::ParseError,
    },
    /// A subscriber was already installed.
    #[error("a log subscriber is already installed")]
    AlreadySet,
    /// A `log` logger was already installed.
    #[error("a `log` logger is already installed")]
    LogAlreadySet,
}

/// Where a `log` record was logged: its module, file and line, `'static`
/// when the `log` macros made the record. Records built at run time without
/// them share one key.
type CallSite = (Option<&'static str>, Option<&'static str>, Option<u32>);

/// The `log` logger: forwards each record through tracing-log as a
/// `tracing` event with its target, module, file and line, so the filter
/// and output of the daemon's own events apply to it. Several of these crates
/// log once per packet a camera, server or browser sent (an unknown RTCP
/// SSRC, an SCTP packet that does not parse, a damaged MPEG-TS packet), so
/// every call site is throttled ([`CallSites`]): its first record is
/// logged, then at most one per [`ca_core::throttle::SUMMARY_INTERVAL`]
/// with the count.
struct Bridge {
    /// Applies the subscriber's filter to a record and forwards it.
    tracer: LogTracer,
    /// One throttle per call site.
    sites: CallSites<CallSite>,
}

impl Bridge {
    /// A bridge counting time on `clock`, with no call site seen yet.
    fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            tracer: LogTracer::new(),
            sites: CallSites::new(clock),
        }
    }
}

impl log::Log for Bridge {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        // Frame and handshake traces can include passwords, bearer
        // tokens or signed request targets before application redaction.
        !metadata.target().starts_with("tungstenite") && self.tracer.enabled(metadata)
    }

    /// Forwards `record` when the filter takes it and its call site's
    /// throttle lets it through; a record the filter drops is not counted.
    fn log(&self, record: &log::Record<'_>) {
        if !self.enabled(record.metadata()) {
            return;
        }
        let site = (
            record.module_path_static(),
            record.file_static(),
            record.line(),
        );
        match self.sites.hit(site) {
            None => {}
            Some(1) => self.tracer.log(record),
            Some(count) => {
                let text = summary(record.args(), count);
                self.tracer.log(
                    &log::Record::builder()
                        .metadata(record.metadata().clone())
                        .module_path(record.module_path())
                        .file(record.file())
                        .line(record.line())
                        .args(format_args!("{text}"))
                        .build(),
                );
            }
        }
    }

    fn flush(&self) {}
}

/// The subscriber [`init`] installs: `filter` as a layer of its own, with
/// the RTSP source the global filter that keeps retina's spans, which
/// carry the request's URL, from being created
/// (`ca_rtsp::retina_log::no_retina_spans`), then JSON or text lines
/// to `writer`, retina's through [`retina`] on `clock`. As its own layer the filter answers `enabled`, which the
/// [`Bridge`] asks with a record's target before it counts the record; a
/// per-layer filter would answer `true` there and drop the event only
/// later, so a filtered-out `log` record would still count.
fn subscriber<W>(
    format: LogFormat,
    filter: impl tracing_subscriber::Layer<tracing_subscriber::Registry> + Send + Sync + 'static,
    writer: W,
    clock: Arc<dyn Clock>,
) -> Box<dyn tracing::Subscriber + Send + Sync>
where
    W: for<'w> tracing_subscriber::fmt::MakeWriter<'w> + Send + Sync + 'static,
{
    let lines = tracing_subscriber::fmt::layer()
        .with_writer(writer)
        .with_target(false);
    let registry = tracing_subscriber::registry()
        .with(filter)
        .with(ca_public::Logs);
    #[cfg(feature = "source-rtsp")]
    let registry = registry.with(tracing_subscriber::filter::filter_fn(
        ca_rtsp::retina_log::no_retina_spans,
    ));
    match format {
        LogFormat::Json => Box::new(
            registry.with(retina(
                lines
                    .json()
                    .flatten_event(true)
                    .with_current_span(false)
                    .with_span_list(true),
                clock,
            )),
        ),
        LogFormat::Text => Box::new(registry.with(retina(lines, clock))),
    }
}

/// With the RTSP source, `lines` with retina's events throttled on
/// `clock`, scrubbed and capped on their way to it
/// ([`ca_rtsp::retina_log::RetinaLog`]).
#[cfg(feature = "source-rtsp")]
fn retina<L>(lines: L, clock: Arc<dyn Clock>) -> ca_rtsp::retina_log::RetinaLog<L> {
    ca_rtsp::retina_log::RetinaLog::new(lines, clock)
}

/// Without the RTSP source retina is not in the build: `lines` as they are.
#[cfg(not(feature = "source-rtsp"))]
fn retina<L>(lines: L, _clock: Arc<dyn Clock>) -> L {
    lines
}

/// Installs the global subscriber: log lines filtered by `level`, and the
/// [`Bridge`] that brings the `log` records to it, throttled on `clock`.
/// Reads no environment: `RUST_LOG` is already folded into `level` by
/// [`crate::config`].
pub(crate) fn init(
    format: LogFormat,
    level: &str,
    clock: Arc<dyn Clock>,
) -> Result<(), LoggingError> {
    let initial = RUNTIME.get().and_then(current).unwrap_or_default();
    let level = RUNTIME
        .get()
        .and_then(|runtime| self::level(initial, runtime.part))
        .unwrap_or(level);
    let filter = service_filter(level).map_err(|source| LoggingError::Level {
        level: level.to_owned(),
        source,
    })?;
    let (filter, handle) = tracing_subscriber::reload::Layer::new(filter);
    subscriber(format, filter, Writer(format), Arc::clone(&clock))
        .try_init()
        .map_err(|_already| LoggingError::AlreadySet)?;
    let _installed = RELOAD.set((handle, initial));
    log::set_boxed_logger(Box::new(Bridge::new(clock)))
        .map_err(|_already| LoggingError::LogAlreadySet)?;
    // `log` skips a record above this before asking the bridge, as cheap
    // as a disabled `tracing` event.
    log::set_max_level(tracing::level_filters::LevelFilter::current().as_log());
    Ok(())
}

/// A plain text subscriber for errors raised before [`init`] ran, or when
/// it failed. Does nothing if a subscriber exists.
pub(crate) fn ensure_fallback() {
    let _already_installed = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_target(false)
        .try_init();
}

/// Logs a panic's message and location before the process aborts.
pub(crate) fn install_panic_hook() {
    std::panic::set_hook(Box::new(|info| {
        let message = info
            .payload()
            .downcast_ref::<&str>()
            .map(|s| (*s).to_owned())
            .or_else(|| info.payload().downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "non-string panic payload".to_owned());
        let location = info
            .location()
            .map(|l| format!("{}:{}", l.file(), l.line()));
        tracing::error!(
            panic.message = %message,
            panic.location = location.as_deref().unwrap_or("unknown"),
            "panic; the process aborts"
        );
    }));
}

/// Runs `f` under a text subscriber of its own and returns the lines it
/// logged. They go through a pipe, whose read end sees the end once the
/// subscriber, holding every write end, is dropped with `f` done; a pipe
/// holds far more than a test logs.
#[cfg(test)]
pub(crate) fn capture_logs(f: impl FnOnce()) -> String {
    use std::io::Read as _;
    let (mut reader, writer) = std::io::pipe().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.try_clone().unwrap())
        .with_ansi(false)
        .finish();
    tracing::subscriber::with_default(subscriber, f);
    let mut logs = String::new();
    reader.read_to_string(&mut logs).unwrap();
    logs
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::arithmetic_side_effects,
        clippy::missing_docs_in_private_items,
        reason = "test code"
    )]

    use std::time::Duration;

    use ca_core::clock::FakeClock;
    use ca_core::throttle::SUMMARY_INTERVAL;
    use log::{Level, Log as _};

    use super::*;

    #[test]
    fn each_part_reads_its_own_digit_and_zero_preserves_startup_filters() {
        use ca_public::{LogLevel::*, LogOverrides};
        let levels = [
            (Off, "off"),
            (Error, "error"),
            (Warn, "warn"),
            (Info, "info"),
            (Debug, "debug"),
            (Trace, "trace"),
        ];
        for (core, c) in levels {
            for (supervisor, s) in levels {
                for (worker, w) in levels {
                    let byte = LogOverrides {
                        core: Some(core),
                        supervisor: Some(supervisor),
                        worker: Some(worker),
                    }
                    .encode(Off);
                    assert_eq!(level(byte, Part::Core), Some(c));
                    assert_eq!(level(byte, Part::Supervisor), Some(s));
                    assert_eq!(level(byte, Part::Worker), Some(w));
                }
            }
            for part in [Part::Core, Part::Supervisor, Part::Worker] {
                assert_eq!(level(0, part), None);
                assert_eq!(level(LogOverrides::default().encode(core), part), Some(c));
            }
        }
    }

    #[tokio::test]
    async fn named_tasks_keep_the_camera_at_info_level() {
        let sub = subscriber(
            LogFormat::Json,
            service_filter("info").unwrap(),
            std::io::sink,
            clock(),
        );
        let _guard = tracing::subscriber::set_default(sub);
        let camera =
            tracing::error_span!(target: "ca_camera_context", "camera", camera_id = "front");
        let task = camera.in_scope(|| {
            ca_core::task::spawn_named("recording.fetch", async { tracing::Span::current().id() })
        });
        assert!(camera.id().is_some());
        assert_eq!(task.await.unwrap(), camera.id());
    }

    #[test]
    fn spans_created_while_off_retain_their_camera_after_reload() {
        use std::io::Read as _;
        let (mut reader, writer) = std::io::pipe().unwrap();
        let (filter, handle) =
            tracing_subscriber::reload::Layer::new(service_filter("off").unwrap());
        let sub = subscriber(
            LogFormat::Json,
            filter,
            move || writer.try_clone().unwrap(),
            clock(),
        );
        tracing::subscriber::with_default(sub, || {
            let span = tracing::error_span!(target:"ca_camera_context","camera", camera_id="front");
            let _entered = span.enter();
            tracing::error!("hidden");
            handle.reload(service_filter("info").unwrap()).unwrap();
            tracing::info!("visible");
        });
        let mut output = String::new();
        reader.read_to_string(&mut output).unwrap();
        assert!(!output.contains("hidden"));
        assert!(
            output.contains("visible") && output.contains("front"),
            "{output}"
        );
    }

    /// A fake clock, shared with the bridge that counts on it.
    fn clock() -> Arc<FakeClock> {
        Arc::new(FakeClock::from_system())
    }

    /// The metadata of a `level` record of `target`.
    fn metadata(level: Level, target: &str) -> log::Metadata<'_> {
        log::Metadata::builder().level(level).target(target).build()
    }

    /// Logs `message` at `level` through `bridge`, from `line` of a stand-in
    /// module (retina's RTP module, as it logged through `log` before 0.5),
    /// the way the `log` macros build a record.
    fn log_at(bridge: &Bridge, level: Level, line: u32, message: &str) {
        bridge.log(
            &log::Record::builder()
                .level(level)
                .target("retina::client::rtp")
                .module_path_static(Some("retina::client::rtp"))
                .file_static(Some("src/client/rtp.rs"))
                .line(Some(line))
                .args(format_args!("{message}"))
                .build(),
        );
    }

    #[test]
    fn a_log_call_site_is_logged_once_then_once_per_interval_with_the_count() {
        let clock = clock();
        let bridge = Bridge::new(clock.clone());
        let logs = capture_logs(|| {
            log_at(&bridge, Level::Warn, 312, "saw unknown rtcp ssrc");
            clock.advance(Duration::from_secs(1));
            log_at(&bridge, Level::Warn, 312, "saw unknown rtcp ssrc");
            // Another call site has a throttle of its own.
            log_at(&bridge, Level::Info, 187, "skipping out-of-order seq");
            clock.advance(SUMMARY_INTERVAL);
            log_at(&bridge, Level::Warn, 312, "saw unknown rtcp ssrc");
        });
        let lines: Vec<&str> = logs.lines().collect();
        assert_eq!(lines.len(), 3, "{logs}");
        assert!(lines[0].contains("WARN"), "{logs}");
        assert!(lines[0].contains("saw unknown rtcp ssrc"), "{logs}");
        assert!(!lines[0].contains("occurrences"), "{logs}");
        assert!(lines[0].contains("retina::client::rtp"), "{logs}");
        assert!(lines[1].contains("INFO"), "{logs}");
        assert!(lines[1].contains("skipping out-of-order seq"), "{logs}");
        assert!(
            lines[2].contains("saw unknown rtcp ssrc (2 occurrences since the last line)"),
            "{logs}"
        );
    }

    #[test]
    fn the_filter_applies_to_log_records_and_a_dropped_one_is_not_counted() {
        let bridge = Bridge::new(clock());
        let filtered = subscriber(
            LogFormat::Text,
            EnvFilter::new("trace,retina=error"),
            std::io::sink,
            clock(),
        );
        tracing::subscriber::with_default(filtered, || {
            assert!(!bridge.enabled(&metadata(Level::Warn, "retina::client")));
            assert!(bridge.enabled(&metadata(Level::Error, "retina::client")));
            assert!(bridge.enabled(&metadata(Level::Warn, "sctp_proto")));
            assert!(!bridge.enabled(&metadata(Level::Trace, "tungstenite::protocol")));
        });
        let logs = capture_logs(|| {
            log_at(&bridge, Level::Debug, 312, "below the level");
            log_at(&bridge, Level::Warn, 312, "first at the level");
        });
        assert!(!logs.contains("below the level"), "{logs}");
        assert!(logs.contains("first at the level"), "{logs}");
        assert!(!logs.contains("occurrences"), "{logs}");
    }

    #[test]
    fn a_log_logger_already_installed_is_refused() {
        // Under nextest every test is its own process, so the global
        // `log` logger is ours to install.
        log::set_boxed_logger(Box::new(Bridge::new(clock()))).unwrap();
        let err = init(LogFormat::Text, "info", clock()).err().unwrap();
        assert!(matches!(err, LoggingError::LogAlreadySet), "{err}");
        assert_eq!(err.to_string(), "a `log` logger is already installed");
    }

    #[test]
    fn a_bad_level_is_an_error_and_a_second_init_is_refused() {
        // Under nextest every test is its own process, so the global
        // subscriber is ours to install exactly once.
        // A bare word is a target filter; a bad level after `=` is the error.
        let err = init(LogFormat::Json, "ca_server=loudest", clock())
            .err()
            .unwrap();
        assert!(matches!(err, LoggingError::Level { .. }), "{err}");
        assert!(err.to_string().contains("loudest"));
        init(LogFormat::Text, "debug", clock()).unwrap();
        // The bridge is the `log` logger, and `log` skips what the filter
        // would drop before asking it.
        assert_eq!(log::max_level(), log::LevelFilter::Debug);
        assert!(log::logger().enabled(&metadata(Level::Debug, "retina")));
        assert!(!log::logger().enabled(&metadata(Level::Trace, "retina")));
        log::logger().flush();
        let err = init(LogFormat::Json, "info", clock()).err().unwrap();
        assert!(matches!(err, LoggingError::AlreadySet), "{err}");
        assert_eq!(err.to_string(), "a log subscriber is already installed");
        ensure_fallback();
        install_panic_hook();
        tracing::info!("still logs after the hook is installed");
    }

    /// In either format, retina's events reach the lines through the RTSP
    /// source's layer: scrubbed of URLs, without their `url` field, with
    /// their target in `retina`, inside the daemon's spans but never retina's,
    /// which are not created. Another crate's `url` is its own business.
    #[cfg(feature = "source-rtsp")]
    #[test]
    fn retinas_events_reach_the_lines_scrubbed_and_its_spans_never() {
        for format in [LogFormat::Text, LogFormat::Json] {
            let (mut reader, writer) = std::io::pipe().unwrap();
            let lines = subscriber(
                format,
                EnvFilter::new("trace"),
                move || writer.try_clone().unwrap(),
                clock(),
            );
            tracing::subscriber::with_default(lines, || {
                let attempt = tracing::info_span!("attempt", stream = "door");
                let _attempt = attempt.enter();
                let span = tracing::info_span!(
                    target: "retina::client::session_core",
                    "rtsp_request",
                    method = "DESCRIBE",
                    url = "rtsp://127.0.0.1:41000/camkey7f3a?token=tok9d2e"
                );
                let _entered = span.enter();
                tracing::warn!(
                    target: "retina::client::parse",
                    url = "rtsp://127.0.0.1:41000/camkey7f3a?token=tok9d2e",
                    "DESCRIBE response at rtsp://127.0.0.1:41000/camkey7f3a has no content type"
                );
                tracing::info!(target: "retinal", url = "rtsp://cam/****", "not retina's");
            });
            let mut logs = String::new();
            std::io::Read::read_to_string(&mut reader, &mut logs).unwrap();
            assert!(!logs.contains("camkey7f3a"), "{logs}");
            assert!(!logs.contains("rtsp_request"), "{logs}");
            assert!(
                logs.contains(
                    "DESCRIBE response at rtsp://127.0.0.1:41000/**** has no content type"
                ),
                "{logs}"
            );
            assert!(logs.contains("retina::client::parse"), "{logs}");
            assert!(logs.contains("door"), "the daemon's span: {logs}");
            assert!(logs.contains("rtsp://cam/****"), "{logs}");
        }
    }

    #[test]
    fn the_panic_hook_logs_the_message_and_location_of_every_payload() {
        // Tests unwind (Cargo ignores `panic = "abort"` for them), so the
        // hook runs and the panic is caught here.
        install_panic_hook();
        let logs = capture_logs(|| {
            let caught = [
                std::panic::catch_unwind(|| panic!("a static message")),
                std::panic::catch_unwind(|| panic!("a formatted message {}", 7)),
                std::panic::catch_unwind(|| std::panic::panic_any(7_u32)),
            ];
            assert!(caught.iter().all(Result::is_err));
        });
        drop(std::panic::take_hook());
        assert_eq!(
            logs.matches("panic; the process aborts").count(),
            3,
            "{logs}"
        );
        for message in [
            "panic.message=a static message",
            "panic.message=a formatted message 7",
            "panic.message=non-string panic payload",
        ] {
            assert!(logs.contains(message), "{message}: {logs}");
        }
        // Each line points at its `panic!` here.
        assert_eq!(logs.matches(file!()).count(), 3, "{logs}");
    }
}
