//! One process owner per camera. Its inherited channel carries only process
//! control. Drivers hold a lease and an independent socket for each source.
//! Dropping the last lease closes the request queue and stops the process.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Instant;

use crate::registry::Shared;
use ca_core::task::spawn_named;
use ca_ipc::{Channel, SourceSpec, ToWorker};
use tokio::sync::{Notify, mpsc, oneshot, watch};

use super::{SpawnError, Worker, WorkerEvent, WorkerManager};
use tracing::Instrument as _;

/// Weak entries never keep an idle process alive.
#[derive(Debug, Default)]
pub(super) struct Pool {
    /// Active generations keyed by configured camera id.
    entries: Mutex<BTreeMap<String, Weak<Camera>>>,
    /// All generations, including those still starting, share one deadline.
    shutdown: watch::Sender<Option<Instant>>,
}

/// The lifetime of one worker generation, shared by its active drivers.
#[derive(Debug)]
pub(super) struct Camera {
    /// Each waiting or active driver holds a lease.
    requests: mpsc::Sender<Open>,
    /// A silent worker must be killed by its process owner.
    kill: Arc<Notify>,
    /// Last demand disappeared while waiting for readiness.
    idle: Arc<Notify>,
    /// Shared by all attachments, even after the first driver leaves.
    started: Instant,
    /// Ports allowed at sandbox installation.
    ports: Vec<u16>,
}

/// A resolved connection and the driver waiting for its private channel.
struct Open {
    /// The camera generation to which this request belongs.
    camera: Weak<Camera>,
    /// The source and its reconnect position.
    spec: SourceSpec,
    /// The new driver handle.
    reply: oneshot::Sender<Result<Worker, SpawnError>>,
}

impl WorkerManager {
    /// Start process shutdown concurrently with the per-stream drains.
    pub(crate) fn shutdown_cameras(&self, budget: std::time::Duration) {
        let now = self.clock.now();
        self.cameras
            .shutdown
            .send_replace(Some(now.checked_add(budget).unwrap_or(now)));
    }

    /// Join the camera generation or start it with all configured ports.
    pub(crate) async fn camera_stream(
        &self,
        id: &str,
        ports: Vec<u16>,
        spec: SourceSpec,
        shared: &Arc<Shared>,
    ) -> Result<Worker, SpawnError> {
        let camera = {
            let mut pool = self
                .cameras
                .entries
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if self.cameras.shutdown.borrow().is_some() {
                return Err(SpawnError::Gone);
            }
            pool.retain(|_, entry| entry.strong_count() != 0);
            if let Some(camera) = pool
                .get(id)
                .and_then(Weak::upgrade)
                .filter(|c| !c.requests.is_closed())
            {
                if !ports.iter().all(|port| camera.ports.contains(port)) {
                    // A sandbox cannot widen its port set. Restart this camera only.
                    tracing::info!(
                        camera_id = super::log_camera(id),
                        "camera ports changed, replacing worker"
                    );
                    camera.kill.notify_one();
                    return Err(SpawnError::Gone);
                }
                camera
            } else {
                let worker = self.spawn_for(&ports, Some(id))?;
                let (requests, rx) = mpsc::channel(16);
                let camera = Arc::new(Camera {
                    requests,
                    kill: Arc::default(),
                    idle: Arc::default(),
                    started: worker.clock.now(),
                    ports,
                });
                pool.insert(id.to_owned(), Arc::downgrade(&camera));
                drop(pool);
                tracing::info!(
                    camera_id = super::log_camera(id),
                    pid = worker.pid,
                    "camera worker started"
                );
                let _task = spawn_named(
                    "camera.owner",
                    shared.tracker.track_future(
                        own(
                            worker,
                            rx,
                            Arc::clone(&camera.kill),
                            Arc::clone(&camera.idle),
                            Arc::clone(shared),
                            id.to_owned(),
                        )
                        .instrument(
                            tracing::error_span!(target: "ca_camera_context",
                                "camera",
                                camera_id = super::log_camera(id)
                            ),
                        ),
                    ),
                );
                camera
            }
        };
        let (reply, ready) = oneshot::channel();
        camera
            .requests
            .send(Open {
                camera: Arc::downgrade(&camera),
                spec,
                reply,
            })
            .await
            .map_err(|_| SpawnError::Gone)?;
        let result = ready.await.map_err(|_| SpawnError::Gone)?;
        drop(camera);
        result
    }
}

impl Camera {
    /// Interrupt a hung process even if a stream still has an open socket.
    pub(super) fn kill(&self) {
        self.kill.notify_one();
    }
}

impl Drop for Camera {
    fn drop(&mut self) {
        self.idle.notify_one();
    }
}

/// Drain process events separately from the per-stream report readers.
async fn own(
    mut worker: Worker,
    mut requests: mpsc::Receiver<Open>,
    kill: Arc<Notify>,
    idle: Arc<Notify>,
    shared: Arc<Shared>,
    id: String,
) {
    let mut shutdown = shared.manager.cameras.shutdown.subscribe();
    // A shutdown can also interrupt a blocked Attach write. ControlWrite
    // retires the socket if the frame was only partially sent.
    let failed = tokio::select! {
        biased;
        _ = shutdown.wait_for(Option::is_some) => false,
        failed = serve_camera(&mut worker, &mut requests, &kill, &idle) => failed,
    };
    requests.close();
    if failed {
        shared.count_crash(Some(&id));
    }
    let budget = shutdown
        .borrow()
        .map_or(shared.shutdown_budget, |deadline| {
            deadline.saturating_duration_since(worker.clock.now())
        });
    let (status, killed) = worker.stop_with_cause(budget).await;
    // Private sockets can report EOF before the process control socket.
    // Losing every lease then looks like ordinary idle shutdown until reap.
    if !failed && !killed && !status.success() && shutdown.borrow().is_none() {
        tracing::warn!(%status, "camera worker failed after its last stream disconnected");
        shared.count_crash(Some(&id));
    }
}

/// Run the inherited channel until demand ends or the process fails.
/// Returns whether the owner should record a crash.
async fn serve_camera(
    worker: &mut Worker,
    requests: &mut mpsc::Receiver<Open>,
    kill: &Notify,
    idle: &Notify,
) -> bool {
    let clock = Arc::clone(&worker.clock);
    let ready = tokio::select! {
        biased;
        () = idle.notified() => {
            worker.kill("camera demand ended before readiness");
            return false;
        }
        event = worker.next_event() => Some(event),
        () = clock.sleep(crate::driver::WORKER_SILENCE_LIMIT) => None,
    };
    if let Some(WorkerEvent::Ready {
        memory, sandbox, ..
    }) = ready
        && worker.send_pending_sockets().await.is_ok()
        && worker.send(&ToWorker::Camera, &[]).await.is_ok()
    {
        loop {
            tokio::select! {
                biased;
                () = kill.notified() => {
                    worker.kill("camera worker unresponsive or reconfigured");
                    break;
                }
                event = worker.next_event() => {
                    tracing::warn!(pid = worker.pid, ?event, "camera control channel ended");
                    break;
                }
                request = requests.recv() => {
                    let Some(Open {camera, spec, reply}) = request else { return false };
                    let Some(camera) = camera.upgrade() else { continue };
                    if reply.is_closed() { continue; }
                    let result = worker.stream_handle(camera, &spec, memory.clone(), sandbox.clone()).await;
                    let _sent = reply.send(result);
                }
            }
        }
    } else {
        worker.kill("camera worker failed startup");
    }
    true
}

impl Worker {
    /// The process start, independent of source attachment time.
    pub(crate) fn started(&self) -> Instant {
        match &self.child {
            super::Lifetime::Stream(camera) => camera.started,
            super::Lifetime::Process(_) => self.clock.now(),
        }
    }

    /// Adapt a source socket to the same command and report path used by
    /// standalone drivers. Only the owner above can reap the actual child.
    async fn stream_handle(
        &mut self,
        camera: Arc<Camera>,
        spec: &SourceSpec,
        memory: Option<super::MemoryProbe>,
        sandbox: Option<Box<ca_api_types::info::SandboxInfo>>,
    ) -> Result<Self, SpawnError> {
        let (channel, remote) = Channel::pair().map_err(SpawnError::Channel)?;
        self.send(
            &ToWorker::Attach(spec.clone()),
            &[std::os::fd::AsFd::as_fd(&remote)],
        )
        .await
        .map_err(|_| SpawnError::Gone)?;
        let (control, rx) = channel.split();
        let (tx, events) = mpsc::channel(64);
        let pid = self.pid;
        tx.try_send(WorkerEvent::Ready {
            pid,
            memory,
            sandbox,
        })
        .map_err(|_| SpawnError::Gone)?;
        let reader = spawn_named("camera.relay", super::relay(rx, tx));
        Ok(Self {
            pid,
            child: super::Lifetime::Stream(camera),
            control,
            stalled: false,
            clock: Arc::clone(&self.clock),
            events,
            reader,
            _logs: None,
            _uplink: None,
            relay_owner: self.relay_owner,
            datagrams: Arc::clone(&self.datagrams),
            pending_sockets: None,
            killed: false,
        })
    }
}
