//! One process owner per camera. Its inherited channel carries only process
//! control. Drivers hold a lease and an independent socket for each source.
//! Dropping the last lease closes the request queue and stops the process.

use std::collections::BTreeMap;
use std::sync::{
    Arc, Mutex, PoisonError, Weak,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use ca_core::task::spawn_named;
use ca_ipc::{Channel, SourceSpec, ToWorker};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio_util::task::TaskTracker;

use super::{SpawnError, Worker, WorkerEvent, WorkerManager};

/// Weak entries never keep an idle process alive.
#[derive(Debug, Default)]
pub(super) struct Pool(Mutex<BTreeMap<String, Weak<Camera>>>);

/// The lifetime of one worker generation, shared by its active drivers.
#[derive(Debug)]
pub(super) struct Camera {
    /// Each driver's request carries the lease into its reply.
    requests: mpsc::Sender<Open>,
    /// A silent worker must be killed by its process owner.
    kill: Arc<Notify>,
    /// Report a single crash even when all streams observe EOF.
    counted: AtomicBool,
    /// Ports allowed at sandbox installation.
    ports: Vec<u16>,
}

/// A resolved connection and the driver waiting for its private channel.
struct Open {
    /// The camera generation to which this request belongs.
    camera: Arc<Camera>,
    /// The source and its reconnect position.
    spec: SourceSpec,
    /// The new driver handle.
    reply: oneshot::Sender<Result<Worker, SpawnError>>,
}

impl WorkerManager {
    /// Join the camera generation or start it with all configured ports.
    pub(crate) async fn camera_stream(
        &self,
        id: &str,
        ports: Vec<u16>,
        spec: SourceSpec,
        tracker: &TaskTracker,
        budget: Duration,
    ) -> Result<Worker, SpawnError> {
        let camera = {
            let mut pool = self
                .cameras
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            pool.retain(|_, entry| entry.strong_count() != 0);
            if let Some(camera) = pool
                .get(id)
                .and_then(Weak::upgrade)
                .filter(|c| !c.requests.is_closed())
            {
                if !ports.iter().all(|port| camera.ports.contains(port)) {
                    // A sandbox cannot widen its port set. Restart this camera only.
                    tracing::info!(camera.id = id, "camera ports changed, replacing worker");
                    camera.kill.notify_one();
                    return Err(SpawnError::Gone);
                }
                camera
            } else {
                let worker = self.spawn(&ports)?;
                let (requests, rx) = mpsc::channel(16);
                let camera = Arc::new(Camera {
                    requests,
                    kill: Arc::default(),
                    counted: AtomicBool::new(false),
                    ports,
                });
                pool.insert(id.to_owned(), Arc::downgrade(&camera));
                drop(pool);
                tracing::info!(camera.id = id, pid = worker.pid, "camera worker started");
                let _task = spawn_named(
                    "camera.owner",
                    tracker.track_future(own(worker, rx, Arc::clone(&camera.kill), budget)),
                );
                camera
            }
        };
        let (reply, ready) = oneshot::channel();
        camera
            .requests
            .send(Open {
                camera: Arc::clone(&camera),
                spec,
                reply,
            })
            .await
            .map_err(|_| SpawnError::Gone)?;
        ready.await.map_err(|_| SpawnError::Gone)?
    }
}

impl Camera {
    /// Interrupt a hung process even if a stream still has an open socket.
    pub(super) fn kill(&self) {
        self.kill.notify_one();
    }

    /// The first driver observing this generation's exit reports it.
    pub(super) fn first_exit(&self) -> bool {
        !self.counted.swap(true, Ordering::SeqCst)
    }
}

/// Drain process events separately from the per-stream report readers.
async fn own(
    mut worker: Worker,
    mut requests: mpsc::Receiver<Open>,
    kill: Arc<Notify>,
    budget: Duration,
) {
    let clock = Arc::clone(&worker.clock);
    let ready = tokio::select! {
        event = worker.next_event() => Some(event),
        () = clock.sleep(crate::driver::WORKER_SILENCE_LIMIT) => None,
    };
    if let Some(WorkerEvent::Ready { memory, .. }) = ready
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
                    let Some(Open {camera, spec, reply}) = request else { break };
                    let result = worker.stream_handle(camera, &spec, memory.clone()).await;
                    let _sent = reply.send(result);
                }
            }
        }
    } else {
        worker.kill("camera worker failed startup");
    }
    requests.close();
    let _status = worker.stop(budget).await;
}

impl Worker {
    /// Adapt a source socket to the same command and report path used by
    /// standalone drivers. Only the owner above can reap the actual child.
    async fn stream_handle(
        &mut self,
        camera: Arc<Camera>,
        spec: &SourceSpec,
        memory: Option<super::MemoryProbe>,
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
        tx.try_send(WorkerEvent::Ready { pid, memory })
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
            _uplink: None,
            relay_owner: self.relay_owner,
            datagrams: Arc::clone(&self.datagrams),
            pending_sockets: None,
            killed: false,
        })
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

    #[tokio::test]
    async fn a_process_exiting_before_ready_releases_its_waiting_driver() {
        let manager = WorkerManager::new(
            crate::test_support::environment("/usr/bin/true").worker,
            None,
            Arc::new(ca_core::clock::SystemClock),
        );
        let tracker = TaskTracker::new();
        let spec = SourceSpec {
            connection_id: "c1".into(),
            target: ca_ipc::SourceTarget::Url("fake://cam/".into()),
            options: "{}".into(),
            peer_host: "cam".into(),
            peer_addrs: vec![],
            backoff: ca_ipc::BackoffPosition::default(),
            prerecord_ms: 0,
        };
        let result = manager
            .camera_stream("front", vec![], spec, &tracker, Duration::from_secs(1))
            .await;
        assert!(matches!(result, Err(SpawnError::Gone)));
        tracker.close();
        tracker.wait().await;
    }
}
