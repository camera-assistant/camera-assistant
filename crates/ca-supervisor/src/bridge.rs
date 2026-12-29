//! Private control link. One ordered command stream per core incarnation,
//! one reply socketpair per call. A subscription keeps its reply channel
//! for events. Only pipe descriptors and completion metadata cross this
//! link (unix(7) `SCM_RIGHTS`), never the media they describe.

use std::collections::{BTreeMap, BTreeSet};
use std::os::fd::{AsFd as _, OwnedFd};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use ca_api::{
    ConnectionId, Event, Handler, HlsAnswer, HlsRequest, LiveBody, LiveBodyError, Outcome,
    RecordingBody, RecordingBodyError,
};
use ca_api_types::command::Command;
use ca_api_types::error::{ApiError, ErrorCode};
use ca_api_types::frame::Hello;
use ca_api_types::hls::HlsCloseReason;
use ca_core::clock::{Clock, SystemClock};
use ca_core::id::{HlsId, LiveId, RecordingId};
use ca_core::task::spawn_named;
use ca_ipc::{Channel, IpcError, Receiver, Sender};
use futures_util::{FutureExt as _, StreamExt as _};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;

use crate::{Settings, Supervisor, hls::Windows};

/// Each request with a reply carries the other end of its socketpair.
#[derive(Serialize, Deserialize)]
enum Request {
    /// Dispatch on behalf of this client.
    Command(u64, Box<Command>),
    /// Drop a subscription, returning any final event.
    Cancel(u64, u64),
    /// Session cleanup, including during a pending create.
    Closed(u64),
    /// Fetch a recording and the final byte count.
    Recording(String),
    /// Fetch unframed live video.
    Live(String),
    /// Fetch one shared framed live output.
    Window(String),
    /// The pipe ended. Stop admitting joins until the worker reports closure.
    Retire(String),
    /// End an invalid or overflowing window.
    Failed(String, HlsCloseReason),
    /// Touch an HLS session and name its window.
    Touch(String),
    /// Core health snapshot.
    Health,
    /// HTTP metrics.
    Metrics,
    /// Close all clients before orderly shutdown.
    Shutdown,
}

/// The first reply to a command. Subscriptions then receive events to EOF.
#[derive(Serialize, Deserialize)]
enum Reply {
    /// Failed command.
    Error(ApiError),
    /// Payload and subscription flag.
    Result(Value, bool),
}

/// Encode trusted API values as JSON since command options include arbitrary
/// JSON objects. Split large list results at the IPC frame cap.
async fn send<T: Serialize + Sync>(tx: &mut Sender, value: &T) -> Result<(), IpcError> {
    let bytes = serde_json::to_vec(value).map_err(|e| IpcError::Encode(e.to_string()))?;
    for chunk in bytes.chunks(ca_ipc::MAX_MESSAGE_BYTES) {
        tx.send(chunk, &[]).await?;
    }
    tx.send(&[], &[]).await
}

/// End of channel before the empty delimiter discards the whole reply.
async fn receive<T: serde::de::DeserializeOwned>(rx: &mut Receiver) -> Option<T> {
    let mut data = Vec::new();
    loop {
        let frame = rx.recv().await.ok()??;
        if frame.payload.is_empty() {
            return serde_json::from_slice(&data).ok();
        }
        data.extend_from_slice(&frame.payload);
        if data.len() > ca_api::OUTBOUND_BUDGET_BYTES {
            return None;
        }
    }
}

/// Deliver a command result before its events. A slow consumer blocks
/// only this subscription and remains subject to its existing queue cap.
async fn respond(mut tx: Sender, result: Outcome) -> Result<(), IpcError> {
    let (reply, events) = match result {
        Outcome::Error(error) => (Reply::Error(error), None),
        Outcome::Result(value) => (Reply::Result(value, false), None),
        Outcome::Subscribed(events) => (Reply::Result(serde_json::json!({}), true), Some(events)),
        Outcome::SubscribedWith { result, events } => (Reply::Result(result, true), Some(events)),
    };
    send(&mut tx, &reply).await?;
    if let Some(mut events) = events {
        while let Some(event) = events.recv().await {
            send(&mut tx, &event).await?;
        }
    }
    Ok(())
}

/// Start the operation before reading another request. A waiting live create
/// thus registers its subscription before the next cancel can arrive.
async fn dispatch(s: &Supervisor, request: Request, mut tx: Sender) -> Result<(), IpcError> {
    match request {
        Request::Command(id, command) => {
            respond(tx, s.handle(ConnectionId(id), *command).await).await
        }
        Request::Cancel(id, sub) => send(&mut tx, &s.unsubscribed(ConnectionId(id), sub)).await,
        Request::Recording(id) => {
            let body = s.shared.lock().take_recording_body(&id);
            tx.send_msg(&body.as_ref().err().copied(), &[]).await?;
            if let Ok(pipe) = body {
                tx.send_reader(&(), pipe.reader).await?;
                tracing::info!(event = "recording_fetched", recording.id = %id, "recording pipe handed to core");
                if let Ok(count) = pipe.written.await {
                    tx.send_msg(&count, &[]).await?;
                }
            }
            Ok(())
        }
        Request::Live(id) => {
            let body = s.shared.lock().take_live_body(&id);
            tx.send_msg(&body.as_ref().err().copied(), &[]).await?;
            if let Ok(pipe) = body {
                tx.send_reader(&pipe.mime, pipe.reader).await?;
            }
            Ok(())
        }
        Request::Touch(id) => {
            let output = s.shared.lock().touch(&id, s.shared.clock.now());
            tx.send_msg(&output, &[]).await
        }
        Request::Window(id) => {
            let reader = s.shared.lock().take_window(&id);
            if let Some((pipe, ended)) = reader {
                tx.send_reader(&(), pipe).await?;
                // Closing this reply socket stops core even if the worker
                // retains the write end after reporting closure.
                ended.await;
                drop(tx);
            }
            Ok(())
        }
        Request::Health => {
            let workers = s
                .shared
                .lock()
                .connections
                .values()
                .filter_map(|connection| {
                    let worker = connection.snapshot.worker.as_ref()?;
                    Some((worker.pid, worker.sandbox.as_deref()?.clone()))
                })
                .collect();
            let Some(metrics) = s.metrics_snapshot().await else {
                return Ok(());
            };
            HealthSnapshot {
                metrics,
                workers,
                sandbox: s.info().sandbox,
            }
            .write(&mut tx)
            .await
        }
        Request::Metrics => send(&mut tx, &s.metrics_snapshot().await).await,
        Request::Shutdown => {
            s.close_sessions();
            tx.send_msg(&(), &[]).await
        }
        Request::Retire(_) | Request::Failed(..) | Request::Closed(..) => Ok(()),
    }
}

/// One core lifetime. Cancellation drops every pending call before orphaning
/// its sessions. In particular, no create can run after connection cleanup.
async fn connected(
    s: &Arc<Supervisor>,
    socket: UnixStream,
    ready: &mut Option<oneshot::Sender<()>>,
) -> Result<(), IpcError> {
    let (mut tx, mut rx) = Channel::from_fd(socket.into_std()?.into())?.split();
    let mut clients = BTreeSet::new();
    let mut pending = futures_util::stream::FuturesUnordered::new();
    send(&mut tx, &s.hello()).await?;
    if rx.recv_msg::<()>().await?.is_none() {
        return Ok(());
    }
    if let Some(ready) = ready.take() {
        let _sent = ready.send(());
    }
    let result = loop {
        let frame = tokio::select! {
            Some(()) = pending.next() => continue,
            frame = rx.recv() => match frame {
                Ok(Some(frame)) => frame,
                Ok(None) => break Ok(()),
                Err(error) => break Err(error),
            },
        };
        let Ok(request) = serde_json::from_slice::<Request>(&frame.payload) else {
            break Err(IpcError::Decode("core request".into()));
        };
        match request {
            Request::Closed(id) => {
                clients.remove(&id);
                s.connection_closed(ConnectionId(id));
                continue;
            }
            Request::Retire(id) => {
                s.shared.lock().retire_window(&id);
                continue;
            }
            Request::Failed(id, reason) => {
                s.shared.lock().close_hls_output(&id, reason);
                continue;
            }
            Request::Command(id, _) => {
                clients.insert(id);
            }
            _ => {}
        }
        let Ok([fd]): Result<[OwnedFd; 1], _> = frame.fds.try_into() else {
            break Err(IpcError::FdsTruncated);
        };
        let channel = match Channel::from_fd(fd) {
            Ok(channel) => channel,
            Err(e) => break Err(e.into()),
        };
        let (reply, mut closed) = channel.split();
        let mut work = Box::pin(async move {
            tokio::select! {
                biased;
                _ = dispatch(s, request, reply) => {}
                _ = closed.recv() => {}
            }
        });
        if work.as_mut().now_or_never().is_none() {
            pending.push(work);
        }
    };
    drop(pending);
    for id in clients {
        s.connection_closed(ConnectionId(id));
    }
    let mut state = s.shared.lock();
    state.core_writer = None;
    drop(state);
    result
}

/// Supervisor accepts one authenticated core at a time.
pub(crate) async fn listen(
    listener: UnixListener,
    s: Arc<Supervisor>,
    stop: CancellationToken,
    ready: oneshot::Sender<()>,
) -> Result<(), ca_api::ServeError> {
    let mut ready = Some(ready);
    s.shared.lock().hls.remote = true;
    loop {
        let stream = tokio::select! {
            () = stop.cancelled() => return Ok(()),
            result = listener.accept() => match result {
                Ok((stream, _)) => stream,
                Err(error) => {
                    tracing::warn!(%error, "core accept failed");
                    SystemClock.sleep(Duration::from_millis(100)).await;
                    continue;
                }
            },
        };
        if !same_user(&stream) {
            continue;
        }
        tokio::select! {
            () = stop.cancelled() => return Ok(()),
            result = connected(&s, stream, &mut ready) => if let Err(error) = result {
                tracing::warn!(%error, "core disconnected");
            }
        }
    }
}

/// Both endpoints run with the service UID.
fn same_user(socket: &UnixStream) -> bool {
    socket
        .peer_cred()
        .is_ok_and(|cred| cred.uid() == rustix::process::geteuid().as_raw())
}

/// Ordered, bounded queue to the current supervisor. Abandon an overloaded
/// link rather than lose cleanup messages or leak subscriptions.
#[derive(Clone, Debug)]
pub(crate) struct Link {
    /// Request and optional reply socket.
    requests: mpsc::Sender<(Request, Option<OwnedFd>)>,
    /// End every connection on loss of this generation.
    gone: CancellationToken,
}

impl Link {
    /// Losing an ordered request invalidates the generation.
    fn push(&self, request: Request, fd: Option<OwnedFd>) -> Option<()> {
        if self.requests.try_send((request, fd)).is_err() {
            self.gone.cancel();
            return None;
        }
        Some(())
    }

    /// Dropping the receiver cancels the corresponding remote operation.
    fn call(&self, request: Request) -> Option<Receiver> {
        let (channel, fd) = match Channel::pair() {
            Ok(pair) => pair,
            Err(error) => {
                // Cleanup must reach the supervisor or it must see a
                // disconnect and release everything owned by this link.
                let cleanup = matches!(request, Request::Cancel(..));
                tracing::warn!(%error, cleanup, "could not open supervisor reply socket");
                if cleanup {
                    self.gone.cancel();
                }
                return None;
            }
        };
        self.push(request, Some(fd))?;
        Some(channel.split().1)
    }

    /// Stop window readers when their supervisor disappears.
    pub(crate) async fn disconnected(&self) {
        self.gone.cancelled().await;
    }

    /// The pipe carries media. The reply socket stays open until the
    /// supervisor closes the output, independently of pipe EOF.
    pub(crate) async fn window(
        &self,
        id: &str,
    ) -> Option<(tokio::net::unix::pipe::Receiver, Receiver)> {
        let mut reply = self.call(Request::Window(id.to_owned()))?;
        let ((), reader) = reply.recv_reader().await.ok()??;
        Some((reader, reply))
    }

    /// EOF stops joins but the worker still supplies the close reason.
    pub(crate) fn retire(&self, id: String) {
        let _queued = self.push(Request::Retire(id), None);
    }

    /// End the output at its owner when parsing fails.
    pub(crate) fn failed(&self, id: String, reason: HlsCloseReason) {
        let _queued = self.push(Request::Failed(id, reason), None);
    }

    /// Refresh the idle clock on session creation and admitted requests.
    pub(crate) async fn touch(&self, id: &str) -> Option<String> {
        self.call(Request::Touch(id.to_owned()))?
            .recv_msg::<Option<String>>()
            .await
            .ok()??
            .0
    }
}

/// Authenticate the supervisor before forwarding any client input.
async fn connect(path: &Path) -> Option<(Hello, Sender, Receiver)> {
    let socket = UnixStream::connect(path).await.ok()?;
    if !same_user(&socket) {
        return None;
    }
    let (tx, mut rx) = Channel::from_fd(socket.into_std().ok()?.into())
        .ok()?
        .split();
    Some((receive(&mut rx).await?, tx, rx))
}

/// One channel writer per generation. No other task can interrupt a frame.
async fn pump(
    mut tx: Sender,
    mut rx: Receiver,
    mut queue: mpsc::Receiver<(Request, Option<OwnedFd>)>,
    gone: &CancellationToken,
) {
    let writing = async {
        while let Some((request, fd)) = queue.recv().await {
            let Ok(payload) = serde_json::to_vec(&request) else {
                break;
            };
            let fds = fd.as_ref().map(|fd| [fd.as_fd()]);
            if tx
                .send(&payload, fds.as_ref().map_or(&[], |fds| fds.as_slice()))
                .await
                .is_err()
            {
                break;
            }
        }
    };
    tokio::select! {
        () = writing => {},
        _ = rx.recv() => {},
        () = gone.cancelled() => {}
    }
    gone.cancel();
}

/// Core's handler keeps transport concerns and all media consumption local.
struct Core {
    /// Both children are the same executable and use the same build features.
    hello: Hello,
    /// Published anew after a supervisor restart.
    current: watch::Receiver<Link>,
    /// Local LL-HLS windows.
    windows: Arc<Windows>,
}

impl Core {
    /// Clone before awaiting so no watch lock crosses a suspension.
    fn link(&self) -> Link {
        self.current.borrow().clone()
    }

    /// Forward calls and retain subscription sockets until cancellation.
    async fn command(&self, id: ConnectionId, command: Command) -> Option<Outcome> {
        let link = self.link();
        let subscription = command.id();
        let mut rx = link.call(Request::Command(id.0, Box::new(command)))?;
        let (result, sub) = match receive(&mut rx).await? {
            Reply::Error(e) => return Some(Outcome::Error(e)),
            Reply::Result(result, sub) => (result, sub),
        };
        if !sub {
            return Some(Outcome::Result(result));
        }
        let session = result
            .get("hls_id")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let windows = self.windows.clone();
        if let Some(key) = &session {
            let output = link.touch(key).await?;
            if !windows.join(key.clone(), output, link.clone()) {
                // The supervisor accepted this create just before it saw EOF.
                // Release only its subscription, preserving the original sessions.
                drop(link.call(Request::Cancel(id.0, subscription)));
                return Some(Outcome::Error(ApiError::new(
                    ErrorCode::SourceNotLive,
                    "the LL-HLS output ended during creation",
                )));
            }
        }
        let (events, receiver) = mpsc::channel(32);
        let _task = spawn_named("core.events", async move {
            loop {
                tokio::select! {
                    () = events.closed() => break,
                    () = link.gone.cancelled() => break,
                    event = receive::<Event>(&mut rx) => {
                        let Some(event) = event else { break };
                        if events.send(event).await.is_err() {
                            break;
                        }
                    }
                }
            }
            if let Some(key) = session {
                windows.remove(&key);
            }
        });
        Some(Outcome::SubscribedWith {
            result,
            events: receiver,
        })
    }
}

impl Handler for Core {
    fn hello(&self) -> Hello {
        self.hello.clone()
    }
    fn disconnected(&self) -> impl Future<Output = ()> + Send + 'static {
        self.link().gone.cancelled_owned()
    }
    async fn handle(&self, id: ConnectionId, command: Command) -> Outcome {
        self.command(id, command).await.unwrap_or_else(|| {
            Outcome::Error(ApiError::new(
                ErrorCode::InternalError,
                "supervisor unavailable",
            ))
        })
    }
    async fn cancel_subscription(&self, id: ConnectionId, sub: u64) -> Option<Event> {
        receive(&mut self.link().call(Request::Cancel(id.0, sub))?).await?
    }
    fn connection_closed(&self, id: ConnectionId) {
        let _queued = self.link().push(Request::Closed(id.0), None);
    }
    async fn metrics_snapshot(&self) -> Option<ca_api_types::Metrics> {
        receive(&mut self.link().call(Request::Metrics)?).await?
    }
    async fn fetch_recording(&self, id: RecordingId) -> Result<RecordingBody, RecordingBodyError> {
        let missing = RecordingBodyError::NotFound;
        let mut rx = self
            .link()
            .call(Request::Recording(id.to_string()))
            .ok_or(missing)?;
        if let Some(error) = rx
            .recv_msg::<Option<RecordingBodyError>>()
            .await
            .ok()
            .flatten()
            .ok_or(missing)?
            .0
        {
            return Err(error);
        }
        let ((), reader) = rx.recv_reader::<()>().await.ok().flatten().ok_or(missing)?;
        let (mut report, written) = oneshot::channel();
        let _task = spawn_named("core.written", async move {
            tokio::select! {
                () = report.closed() => {}
                result = rx.recv_msg::<u64>() => if let Ok(Some((count, _))) = result {
                    let _sent = report.send(count);
                }
            }
        });
        Ok(RecordingBody {
            reader: Box::new(reader),
            written,
        })
    }
    async fn fetch_live(&self, id: LiveId) -> Result<LiveBody, LiveBodyError> {
        let missing = LiveBodyError::NotFound;
        let mut rx = self
            .link()
            .call(Request::Live(id.to_string()))
            .ok_or(missing)?;
        if let Some(error) = rx
            .recv_msg::<Option<LiveBodyError>>()
            .await
            .ok()
            .flatten()
            .ok_or(missing)?
            .0
        {
            return Err(error);
        }
        let (mime, reader) = rx.recv_reader().await.ok().flatten().ok_or(missing)?;
        Ok(LiveBody {
            reader: Box::new(reader),
            mime,
        })
    }
    async fn hls(&self, id: &HlsId, request: HlsRequest) -> HlsAnswer {
        self.windows.serve(id, request, &self.link()).await
    }
}

/// Limit the supervisor notification before starting the API close timer.
pub(crate) const SHUTDOWN_NOTICE: Duration = Duration::from_millis(300);

/// Reconnect without replacing the API listeners or accepting queued
/// commands from a previous generation.
pub(crate) async fn frontend(
    health: HealthSource,
    server: ca_api::Server,
    path: PathBuf,
    settings: Settings,
    shutdown: CancellationToken,
) {
    let close = CancellationToken::new();
    let mut server = Some(server);
    let (mut publish, mut api) = (None::<watch::Sender<Link>>, None);
    loop {
        let connected = tokio::select! {
            () = shutdown.cancelled() => break,
            value = connect(&path) => value,
        };
        let Some((hello, mut tx, rx)) = connected else {
            SystemClock.sleep(Duration::from_millis(50)).await;
            continue;
        };
        let (requests, queue) = mpsc::channel(256);
        let gone = CancellationToken::new();
        let link = Link {
            requests,
            gone: gone.clone(),
        };
        if let Ok(mut current) = health.link.lock() {
            *current = Some((link.clone(), settings.limits.max_streams));
        }
        if let Some(sender) = &mut publish {
            sender.send_replace(link.clone());
        } else {
            let (sender, current) = watch::channel(link.clone());
            publish = Some(sender);
            let windows = Arc::new(Windows::new(
                settings.limits.hls.unwrap_or(crate::HlsLimits::DEFAULT),
                settings.limits.live.start_timeout,
            ));
            let handler = Arc::new(Core {
                hello,
                current,
                windows,
            });
            let Some(listener) = server.take() else {
                break;
            };
            api = Some(spawn_named(
                "core.api",
                listener.serve(handler, Arc::new(SystemClock), close.clone()),
            ));
        }
        if tx.send_msg(&(), &[]).await.is_err() {
            gone.cancel();
            continue;
        }
        let task = spawn_named("core.link", async move {
            pump(tx, rx, queue, &gone).await;
        });
        tokio::select! {
            () = shutdown.cancelled() => {
                if let Some(mut reply) = link.call(Request::Shutdown) {
                    tokio::select! {
                        _ = reply.recv() => {},
                        () = SystemClock.sleep(SHUTDOWN_NOTICE) => {}
                    }
                }
                break;
            }
            _ = task => {}
        }
    }
    close.cancel();
    if let Some(task) = api {
        let _ended = task.await;
    }
}

/// Drive one real window handoff in the supervisor's output lifecycle tests.
#[cfg(test)]
pub(crate) fn window_link(s: Arc<Supervisor>) -> (Link, impl Future<Output = ()>) {
    let (requests, mut queue) = mpsc::channel(2);
    let link = Link {
        requests,
        gone: CancellationToken::new(),
    };
    (link, async move {
        let (request, fd) = queue.recv().await.unwrap();
        assert!(matches!(request, Request::Window(_)));
        let (reply, _) = Channel::from_fd(fd.unwrap()).unwrap().split();
        dispatch(&s, request, reply).await.unwrap();
        assert!(queue.recv().await.is_none());
    })
}

/// The fixed portion of a health reply, followed by exactly the declared
/// worker and stream records. Each record has its own bridge reply budget.
#[derive(Serialize, Deserialize)]
struct HealthHeader {
    /// Supervisor counters.
    supervisor: ca_api_types::info::SupervisorMetrics,
    /// Supervisor protections.
    sandbox: ca_api_types::info::SandboxInfo,
    /// Total worker restarts.
    worker_restarts: u64,
    /// Current viewer sessions.
    sessions: u32,
    /// Number of worker records including their sandbox reports.
    workers: usize,
    /// Number of stream counters following the workers.
    streams: usize,
}

/// One generation's private health data. No camera addresses or credentials.
#[derive(Debug)]
pub struct HealthSnapshot {
    /// Existing process and stream counters.
    pub metrics: ca_api_types::Metrics,
    /// Supervisor startup report.
    pub sandbox: ca_api_types::info::SandboxInfo,
    /// Startup reports keyed by the PID known to the supervisor.
    pub workers: BTreeMap<u32, ca_api_types::info::SandboxInfo>,
}

impl HealthSnapshot {
    /// Additional worker series must share the control exporter's limit.
    pub const MAX_EXPORTED_WORKERS: usize = ca_api::exporter::MAX_EXPORTED_WORKERS;

    /// Avoid encoding the entire deployment into one bounded JSON reply.
    async fn write(self, tx: &mut Sender) -> Result<(), IpcError> {
        let metrics = self.metrics;
        let header = HealthHeader {
            supervisor: metrics.supervisor,
            sandbox: self.sandbox,
            worker_restarts: metrics.worker_restarts,
            sessions: metrics.sessions,
            workers: metrics.workers.len(),
            streams: metrics.streams.len(),
        };
        send(tx, &header).await?;
        for (id, mut worker) in metrics.workers {
            // Neither health nor Prometheus uses this unbounded list of aliases.
            worker.streams.clear();
            let sandbox = self.workers.get(&worker.process.pid);
            send(tx, &(id, worker, sandbox)).await?;
        }
        for stream in metrics.streams {
            send(tx, &stream).await?;
        }
        Ok(())
    }

    /// One worker at most per configured source. Reject incomplete or
    /// duplicate records before publishing any part of a generation.
    async fn read(rx: &mut Receiver, max_streams: u32) -> Option<Self> {
        let header: HealthHeader = receive(rx).await?;
        let limit = usize::try_from(max_streams).ok()?;
        if header.streams > limit
            || header.workers > limit.saturating_mul(ca_api_types::limits::MAX_SOURCES)
        {
            return None;
        }
        let mut metrics = ca_api_types::Metrics {
            supervisor: header.supervisor,
            worker_restarts: header.worker_restarts,
            sessions: header.sessions,
            workers: BTreeMap::new(),
            streams: BTreeMap::new(),
        };
        let mut workers = BTreeMap::new();
        for _ in 0..header.workers {
            let (id, worker, report): (
                String,
                ca_api_types::info::WorkerMetrics,
                Option<ca_api_types::info::SandboxInfo>,
            ) = receive(rx).await?;
            if let Some(report) = report {
                workers.insert(worker.process.pid, report);
            }
            if metrics.workers.insert(id, worker).is_some() {
                return None;
            }
        }
        for _ in 0..header.streams {
            let (id, stats) = receive(rx).await?;
            if metrics.streams.insert(id, stats).is_some() {
                return None;
            }
        }
        Some(Self {
            metrics,
            workers,
            sandbox: header.sandbox,
        })
    }

    /// Render the same capped exposition as the control listener.
    pub fn prometheus(&self) -> Option<String> {
        ca_api::exporter::prometheus(&self.metrics).ok()
    }
}

/// Helpers retain their role while waiting for restart.
type Helpers = BTreeMap<&'static str, Option<u32>>;

/// Core's view of the current supervisor link and supervised helper PIDs.
#[derive(Debug, Clone, Default)]
pub struct HealthSource {
    /// Replaced on each reconnect.
    link: Arc<std::sync::Mutex<Option<(Link, u32)>>>,
    /// Updated only on watchdog transitions.
    helpers: Arc<std::sync::Mutex<Helpers>>,
}

impl HealthSource {
    /// Best-effort telemetry must never cancel a busy control link.
    pub async fn snapshot(&self) -> Option<HealthSnapshot> {
        let (link, max_streams) = self.link.lock().ok()?.clone()?;
        if link.gone.is_cancelled() {
            return None;
        }
        let (channel, fd) = Channel::pair().ok()?;
        link.requests.try_send((Request::Health, Some(fd))).ok()?;
        HealthSnapshot::read(&mut channel.split().1, max_streams).await
    }

    /// Record a helper transition in the core process.
    pub(crate) fn helper(&self, role: &'static str, change: &crate::watchdog::Change) {
        if let Ok(mut helpers) = self.helpers.lock() {
            let pid = match change {
                crate::watchdog::Change::Started { pid, .. } => Some(*pid),
                crate::watchdog::Change::Waiting { .. } => None,
            };
            helpers.insert(role, pid);
        }
    }

    /// Copy the current helper set without holding a lock over procfs I/O.
    pub fn helpers(&self) -> Helpers {
        self.helpers
            .lock()
            .map(|helpers| helpers.clone())
            .unwrap_or_default()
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
    use crate::test_support::{environment, settings};
    use ca_api::HlsError;

    fn pair() -> (Sender, Receiver) {
        let (left, right) = Channel::pair().unwrap();
        (left.split().0, Channel::from_fd(right).unwrap().split().1)
    }

    #[tokio::test]
    async fn replies_cross_frame_boundaries_without_consuming_the_next_event() {
        let (tx, mut rx) = pair();
        let (events, stream) = mpsc::channel(1);
        let event = Event {
            class: ca_api::EventClass::Signaling,
            payload: serde_json::json!({"type":"closed"}),
        };
        events.send(event.clone()).await.unwrap();
        drop(events);
        let value = Value::String("x".repeat(ca_ipc::MAX_MESSAGE_BYTES));
        let sending = respond(
            tx,
            Outcome::SubscribedWith {
                result: value.clone(),
                events: stream,
            },
        );
        let reading = async {
            assert!(matches!(receive(&mut rx).await,Some(Reply::Result(v,true)) if v==value));
            assert_eq!(receive::<Event>(&mut rx).await, Some(event));
            assert!(rx.recv().await.unwrap().is_none());
        };
        let (result, ()) = tokio::join!(sending, reading);
        result.unwrap();
    }

    // Each half must close when it finishes, including on early refusal
    // while the sender is still blocked on a full socket.
    async fn round_trip(value: &str) -> (Result<(), IpcError>, Option<String>) {
        let (mut tx, mut rx) = pair();
        tokio::join!(async move { send(&mut tx, &value).await }, async move {
            receive(&mut rx).await
        })
    }

    #[tokio::test]
    async fn a_reply_at_the_exact_outbound_budget_is_accepted() {
        // Two JSON quotes complete the payload.
        let value = "x".repeat(ca_api::OUTBOUND_BUDGET_BYTES - 2);
        let (sent, result) = round_trip(&value).await;
        sent.unwrap();
        assert_eq!(result, Some(value));
    }

    #[tokio::test]
    async fn health_larger_than_one_reply_keeps_all_workers_and_caps_the_scrape() {
        let s = Supervisor::new(
            settings("api.sock".into()),
            environment("/bin/false"),
            Arc::new(SystemClock),
        );
        let mut metrics = s.metrics_snapshot().await.unwrap();
        let sandbox = s.info().sandbox;
        let mut report = sandbox.clone();
        report.notes.push("x".repeat(1024));
        let mut workers = BTreeMap::new();
        for pid in 1..=1025 {
            let mut process = metrics.supervisor.process.clone();
            process.pid = pid;
            workers.insert(pid, report.clone());
            metrics.workers.insert(
                format!("c{pid:04}"),
                ca_api_types::info::WorkerMetrics {
                    process,
                    streams: vec![],
                    restarts: 0,
                    sessions: 0,
                    send_failures: 0,
                    relay_unbound: 0,
                },
            );
            metrics.streams.insert(
                format!("s{pid:04}"),
                ca_api_types::stream::StreamStats::default(),
            );
        }
        assert!(serde_json::to_vec(&workers).unwrap().len() > ca_api::OUTBOUND_BUDGET_BYTES);
        let snapshot = HealthSnapshot {
            metrics,
            sandbox,
            workers,
        };
        let (mut tx, mut rx) = pair();
        let (sent, received) =
            tokio::join!(snapshot.write(&mut tx), HealthSnapshot::read(&mut rx, 1025));
        sent.unwrap();
        let received = received.unwrap();
        assert_eq!(received.workers.len(), 1025);
        assert_eq!(received.workers[&1025], report);
        assert_eq!(received.metrics.streams.len(), 1025);
        assert_eq!(received.metrics.workers.len(), 1025);
        let text = received.prometheus().unwrap();
        assert_eq!(
            text.matches("ca_worker_sessions{").count(),
            HealthSnapshot::MAX_EXPORTED_WORKERS
        );
        assert_eq!(
            text.matches("ca_stream_packets_lost_total{").count(),
            ca_api::exporter::MAX_EXPORTED_STREAMS
        );
    }

    #[tokio::test]
    async fn health_rejects_incomplete_and_excessive_counts() {
        let s = Supervisor::new(
            settings("api.sock".into()),
            environment("/bin/false"),
            Arc::new(SystemClock),
        );
        let mut header = HealthHeader {
            supervisor: s.metrics_snapshot().await.unwrap().supervisor,
            sandbox: s.info().sandbox,
            worker_restarts: 0,
            sessions: 0,
            workers: 0,
            streams: 1,
        };
        let (mut tx, mut rx) = pair();
        send(&mut tx, &header).await.unwrap();
        drop(tx);
        assert!(HealthSnapshot::read(&mut rx, 1).await.is_none());
        let (mut tx, mut rx) = pair();
        send(&mut tx, &header).await.unwrap();
        header.streams = 0;
        header.workers = ca_api_types::limits::MAX_SOURCES + 1;
        send(&mut tx, &header).await.unwrap();
        assert!(HealthSnapshot::read(&mut rx, 0).await.is_none());
        assert!(HealthSnapshot::read(&mut rx, 1).await.is_none());
    }

    #[tokio::test]
    async fn frontend_acknowledges_the_private_listener_before_shutdown() {
        let dir = crate::test_support::private_dir("bridge-start");
        let path = dir.join("private.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let config = settings(dir.join("api.sock"));
        let api = crate::bind_api(&config).unwrap();
        let supervisor = Arc::new(Supervisor::new(
            config.clone(),
            environment("/bin/false"),
            Arc::new(SystemClock),
        ));
        let stop = CancellationToken::new();
        let shutdown = CancellationToken::new();
        let (ready, acknowledged) = oneshot::channel();
        let server = listen(listener, supervisor, stop.clone(), ready);
        let health = HealthSource::default();
        assert!(health.snapshot().await.is_none());
        let client = async {
            frontend(health.clone(), api, path, config, shutdown.clone()).await;
            assert!(shutdown.is_cancelled());
            stop.cancel();
        };
        let control = async {
            tokio::select! {
                result = acknowledged => result.unwrap(),
                () = SystemClock.sleep(Duration::from_secs(5)) => panic!("missing core acknowledgement"),
            }
            let snapshot = health.snapshot().await.unwrap();
            assert_eq!(snapshot.metrics.supervisor.process.pid, std::process::id());
            assert!(snapshot.workers.is_empty());
            assert!(
                snapshot
                    .prometheus()
                    .unwrap()
                    .contains("ca_supervisor_uptime_seconds ")
            );
            shutdown.cancel();
        };
        let (result, (), ()) = tokio::join!(server, client, control);
        result.unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn truncated_and_over_budget_replies_never_publish_a_result() {
        let (mut tx, mut rx) = pair();
        tx.send(b"true", &[]).await.unwrap();
        drop(tx);
        assert_eq!(receive::<bool>(&mut rx).await, None);
        let too_large = "x".repeat(ca_api::OUTBOUND_BUDGET_BYTES - 1);
        let (_, result) = round_trip(&too_large).await;
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn losing_a_cleanup_message_retires_the_link_and_drops_reply_sockets() {
        let (requests, queue) = mpsc::channel(1);
        let link = Link {
            requests,
            gone: CancellationToken::new(),
        };
        let mut response = link.call(Request::Metrics).unwrap();
        assert!(!link.gone.is_cancelled());
        assert!(link.push(Request::Closed(1), None).is_none());
        assert!(link.gone.is_cancelled());
        drop(queue);
        assert!(response.recv().await.unwrap().is_none());
    }

    /// nextest isolates descriptor limits per test. Restore the limit
    /// before yielding to the pump or asserting the results.
    fn exhaust_reply_sockets(core: &Core, gone: &CancellationToken) {
        use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

        let limit = getrlimit(Resource::Nofile);
        setrlimit(
            Resource::Nofile,
            Rlimit {
                current: Some(0),
                ..limit
            },
        )
        .unwrap();
        let metrics = core.metrics_snapshot().now_or_never();
        let disconnected = gone.is_cancelled();
        let cancel = core.cancel_subscription(ConnectionId(2), 1).now_or_never();
        setrlimit(Resource::Nofile, limit).unwrap();
        assert!(matches!(metrics, Some(None)));
        assert!(!disconnected, "a failed read does not require cleanup");
        assert!(matches!(cancel, Some(None)));
    }

    #[tokio::test]
    async fn missing_outputs_and_cancelled_calls_leave_the_next_request_usable() {
        let supervisor = Arc::new(Supervisor::new(
            settings("test.sock".into()),
            environment("/bin/false"),
            Arc::new(SystemClock),
        ));
        let (left, right) = UnixStream::pair().unwrap();
        let (mut tx, mut rx) = Channel::from_fd(right.into_std().unwrap().into())
            .unwrap()
            .split();
        let mut signal = None;
        let client = async {
            let hello = receive::<Hello>(&mut rx).await.unwrap();
            tx.send_msg(&(), &[]).await.unwrap();
            let (requests, queue) = mpsc::channel(8);
            let gone = CancellationToken::new();
            let link = Link {
                requests,
                gone: gone.clone(),
            };
            let (_sender, current) = watch::channel(link.clone());
            let core = Core {
                hello,
                current,
                windows: Arc::new(Windows::new(
                    crate::HlsLimits::DEFAULT,
                    Duration::from_secs(1),
                )),
            };
            let actions = async {
                // Each staged transaction belongs to one control connection.
                for id in [1, 2] {
                    let part = serde_json::from_value(serde_json::json!({
                        "id":1,"type":"stream/reconcile","stream_ids":["front"],"more":true
                    }))
                    .unwrap();
                    assert!(matches!(
                        core.handle(ConnectionId(id), part).await,
                        Outcome::Result(_)
                    ));
                }
                assert_eq!(supervisor.shared.lock().core_parts.len(), 2);
                core.connection_closed(ConnectionId(1));
                // The supervisor processes the close before replying to metrics.
                assert!(core.metrics_snapshot().await.is_some());
                assert_eq!(
                    supervisor
                        .shared
                        .lock()
                        .core_parts
                        .keys()
                        .copied()
                        .collect::<Vec<_>>(),
                    vec![ConnectionId(2)]
                );
                drop(link.call(Request::Metrics));
                assert!(matches!(
                    core.fetch_live(LiveId::new("unknown").unwrap()).await,
                    Err(LiveBodyError::NotFound)
                ));
                assert!(matches!(
                    core.fetch_recording(RecordingId::new("unknown").unwrap())
                        .await,
                    Err(RecordingBodyError::NotFound)
                ));
                assert!(link.window("missing").await.is_none());
                link.retire("missing".into());
                link.failed("missing".into(), HlsCloseReason::InternalError);
                assert!(core.cancel_subscription(ConnectionId(1), 2).await.is_none());
                assert!(core.metrics_snapshot().await.is_some());
                assert!(!gone.is_cancelled());
                exhaust_reply_sockets(&core, &gone);
                assert!(gone.is_cancelled());
            };
            tokio::join!(pump(tx, rx, queue, &gone), actions);
            core.disconnected().await;
            let info = serde_json::from_value(serde_json::json!({"type":"info","id":1})).unwrap();
            assert!(
                matches!(core.handle(ConnectionId(1),info).await,Outcome::Error(error) if error.code==ErrorCode::InternalError)
            );
        };
        let (result, ()) = tokio::join!(connected(&supervisor, left, &mut signal), client);
        result.unwrap();
        assert!(supervisor.shared.lock().core_parts.is_empty());
    }

    #[tokio::test]
    async fn invalid_requests_and_missing_descriptors_end_only_the_current_link() {
        let supervisor = Arc::new(Supervisor::new(
            settings("test.sock".into()),
            environment("/bin/false"),
            Arc::new(SystemClock),
        ));
        for request in [
            b"?".to_vec(),
            serde_json::to_vec(&Request::Metrics).unwrap(),
        ] {
            let (left, right) = UnixStream::pair().unwrap();
            let (mut tx, mut rx) = Channel::from_fd(right.into_std().unwrap().into())
                .unwrap()
                .split();
            let (ready, wait) = oneshot::channel();
            let mut signal = Some(ready);
            let client = async {
                assert!(receive::<Hello>(&mut rx).await.is_some());
                tx.send_msg(&(), &[]).await.unwrap();
                wait.await.unwrap();
                tx.send(&request, &[]).await.unwrap();
            };
            let (result, ()) = tokio::join!(connected(&supervisor, left, &mut signal), client);
            if request == b"?" {
                assert!(matches!(result, Err(IpcError::Decode(_))));
            } else {
                assert!(matches!(result, Err(IpcError::FdsTruncated)));
            }
        }
    }

    #[tokio::test]
    async fn a_create_racing_pipe_eof_cancels_only_its_own_subscription() {
        use crate::handler::tests::within;

        let (requests, mut queue) = mpsc::channel(8);
        let link = Link {
            requests,
            gone: CancellationToken::new(),
        };
        let supervisor = Supervisor::new(
            settings("test.sock".into()),
            environment("/bin/false"),
            Arc::new(SystemClock),
        );
        let (publish, current) = watch::channel(link.clone());
        let core = Core {
            hello: supervisor.hello(),
            current,
            windows: Arc::new(Windows::new(
                crate::HlsLimits::DEFAULT,
                Duration::from_secs(1),
            )),
        };
        assert!(
            core.windows
                .join("first".into(), "output".into(), link.clone())
        );
        let (request, fd) = within(queue.recv()).await.unwrap();
        assert!(matches!(request, Request::Window(key) if key == "output"));
        let (mut tx, _) = Channel::from_fd(fd.unwrap()).unwrap().split();
        let (reader, writer) = std::io::pipe().unwrap();
        tx.send_reader(&(), reader).await.unwrap();
        drop(writer);
        let (request, held) = within(queue.recv()).await.unwrap();
        assert!(matches!(request, Request::Retire(key) if key == "output"));
        let create = serde_json::from_value(serde_json::json!({
            "type":"hls/create", "id":7, "stream_id":"front"
        }))
        .unwrap();
        let replies = async {
            let (request, fd) = within(queue.recv()).await.unwrap();
            assert!(matches!(request, Request::Command(4, _)));
            let (mut tx, _) = Channel::from_fd(fd.unwrap()).unwrap().split();
            send(
                &mut tx,
                &Reply::Result(serde_json::json!({"hls_id":"late"}), true),
            )
            .await
            .unwrap();
            let (request, fd) = within(queue.recv()).await.unwrap();
            assert!(matches!(request, Request::Touch(key) if key == "late"));
            let (mut tx, _) = Channel::from_fd(fd.unwrap()).unwrap().split();
            tx.send_msg(&Some("output"), &[]).await.unwrap();
        };
        let (outcome, ()) = tokio::join!(core.handle(ConnectionId(4), create), replies);
        assert!(matches!(outcome, Outcome::Error(error) if error.code == ErrorCode::SourceNotLive));
        assert!(matches!(
            queue.try_recv(),
            Ok((Request::Cancel(4, 7), Some(_)))
        ));
        assert!(queue.try_recv().is_err());
        assert!(held.is_none());
        drop(tx);
        drop(core);
        drop(publish);
        drop(link);
        assert!(within(queue.recv()).await.is_none());
    }

    #[tokio::test]
    async fn a_failed_window_handoff_ends_the_output_and_releases_its_reader() {
        let (requests, mut queue) = mpsc::channel(2);
        let link = Link {
            requests,
            gone: CancellationToken::new(),
        };
        let limits = crate::HlsLimits {
            max_requests_per_session: 0,
            ..crate::HlsLimits::DEFAULT
        };
        let windows = Windows::new(limits, Duration::from_secs(1));
        let id = HlsId::new("session").unwrap();
        windows.join(id.to_string(), "output".into(), link.clone());
        let request = HlsRequest::Media(ca_hls::Resource::Init);
        assert!(matches!(
            windows.serve(&id, request, &link).await,
            Err((HlsError::TooManyRequests { .. }, _))
        ));
        let (request, fd) = queue.recv().await.unwrap();
        assert!(matches!(request,Request::Window(key) if key=="output"));
        drop(fd.unwrap());
        assert!(
            matches!(queue.recv().await,Some((Request::Failed(key,HlsCloseReason::InternalError),None)) if key=="output")
        );
        windows.remove(id.as_str());
        assert!(matches!(
            windows
                .serve(&id, HlsRequest::Media(ca_hls::Resource::Init), &link)
                .await,
            Err((HlsError::NotFound, _))
        ));
        drop(link);
        assert!(queue.recv().await.is_none());
    }

    /// RFC 6585 §4. While one admitted GET is stuck on the supervisor,
    /// reject excess requests locally and keep charging error responses.
    #[tokio::test]
    async fn hls_admission_precedes_touch_and_lasts_until_the_response_is_dropped() {
        let (requests, mut queue) = mpsc::channel(8);
        let link = Link {
            requests,
            gone: CancellationToken::new(),
        };
        let limits = crate::HlsLimits {
            max_requests: 1,
            max_requests_per_session: 1,
            ..crate::HlsLimits::DEFAULT
        };
        let supervisor = Supervisor::new(
            settings("test.sock".into()),
            environment("/bin/false"),
            Arc::new(SystemClock),
        );
        let (_publish, current) = watch::channel(link.clone());
        let core = Core {
            hello: supervisor.hello(),
            current,
            windows: Arc::new(Windows::new(limits, Duration::from_secs(1))),
        };
        let first = HlsId::new("first").unwrap();
        let second = HlsId::new("second").unwrap();
        let request = HlsRequest::Media(ca_hls::Resource::Init);
        let get = |id| core.hls(id, request);
        assert!(
            matches!(get(&first).now_or_never(), Some(Err((HlsError::NotFound, flight))) if flight.is_empty())
        );
        assert!(queue.try_recv().is_err());
        for id in [&first, &second] {
            core.windows
                .join(id.to_string(), "output".into(), link.clone());
        }
        let mut pending = std::pin::pin!(get(&first));
        assert!(pending.as_mut().now_or_never().is_none());
        let (touch, reply) = queue.try_recv().unwrap();
        assert!(matches!(touch, Request::Touch(key) if key == "first"));
        let check_limits = || {
            for (id, expected) in [
                (&first, "max_hls_requests_per_session"),
                (&second, "max_hls_requests"),
            ] {
                assert!(matches!(
                    get(id).now_or_never(),
                    Some(Err((HlsError::TooManyRequests { limit }, flight)))
                        if limit == expected && flight.is_empty()
                ));
            }
        };
        check_limits();
        assert!(queue.try_recv().is_err());
        drop(reply.unwrap());
        let (error, flight) = pending.await.unwrap_err();
        assert_eq!(error, HlsError::NotFound);
        assert!(!flight.is_empty());
        check_limits();
        drop(flight);
        let mut next = std::pin::pin!(get(&second));
        assert!(next.as_mut().now_or_never().is_none());
        core.windows.remove(second.as_str());
        let (error, flight) = next.await.unwrap_err();
        assert_eq!(error, HlsError::NotFound);
        assert!(!flight.is_empty());
    }

    #[tokio::test]
    async fn a_core_that_leaves_before_acknowledging_never_signals_readiness() {
        let supervisor = Arc::new(Supervisor::new(
            settings("test.sock".into()),
            environment("/bin/false"),
            Arc::new(SystemClock),
        ));
        let (left, right) = UnixStream::pair().unwrap();
        let (_, mut rx) = Channel::from_fd(right.into_std().unwrap().into())
            .unwrap()
            .split();
        let (ready, mut wait) = oneshot::channel();
        let mut signal = Some(ready);
        let client = async move {
            assert!(receive::<Hello>(&mut rx).await.is_some());
        };
        let (result, ()) = tokio::join!(connected(&supervisor, left, &mut signal), client);
        result.unwrap();
        assert_eq!(wait.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    }

    #[tokio::test]
    async fn a_partial_request_or_a_device_instead_of_a_reply_socket_ends_the_link() {
        use tokio::io::AsyncWriteExt as _;
        let supervisor = Arc::new(Supervisor::new(
            settings("test.sock".into()),
            environment("/bin/false"),
            Arc::new(SystemClock),
        ));
        for truncated in [true, false] {
            let (left, mut right) = UnixStream::pair().unwrap();
            let mut signal = None;
            let client = async move {
                // Acknowledge hello with the empty postcard unit frame.
                right.write_all(&0u32.to_le_bytes()).await.unwrap();
                if truncated {
                    right.write_all(&[1, 0]).await.unwrap();
                    right.shutdown().await.unwrap();
                    let mut rx = Channel::from_fd(right.into_std().unwrap().into())
                        .unwrap()
                        .split()
                        .1;
                    assert!(receive::<Hello>(&mut rx).await.is_some());
                } else {
                    let (mut tx, mut rx) = Channel::from_fd(right.into_std().unwrap().into())
                        .unwrap()
                        .split();
                    assert!(receive::<Hello>(&mut rx).await.is_some());
                    let file = std::fs::File::open("/dev/null").unwrap();
                    tx.send(
                        &serde_json::to_vec(&Request::Metrics).unwrap(),
                        &[file.as_fd()],
                    )
                    .await
                    .unwrap();
                }
            };
            let (result, ()) = tokio::join!(connected(&supervisor, left, &mut signal), client);
            if truncated {
                assert!(matches!(result, Err(IpcError::Truncated { .. })));
            } else {
                assert!(matches!(result, Err(IpcError::Io(_))));
            }
        }
    }
}
