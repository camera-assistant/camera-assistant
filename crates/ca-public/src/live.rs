//! Live sessions as one socket sees them. The service that runs them receives
//! [`LiveRequest`]s and answers with [`Event`]s, so this crate needs no
//! knowledge of the supervisor protocol.
use std::collections::BTreeSet;
use std::time::Duration;

use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::time::timeout;

use crate::{Code, Event, IceServer, auth};

/// What a socket asks of the service that runs the live sessions. Dropping a
/// `reply` tells the client that the stream is unavailable.
pub enum LiveRequest {
    /// Open a session on a stream. Send its events only after the reply.
    Offer {
        session_id: String,
        stream_id: String,
        sdp: String,
        ice_servers: Option<Vec<IceServer>>,
        events: broadcast::Sender<Event>,
        reply: oneshot::Sender<Result<(), Code>>,
    },
    Candidate {
        session_id: String,
        candidate: String,
        sdp_mid: Option<String>,
        sdp_mline_index: Option<u32>,
        reply: oneshot::Sender<Result<(), Code>>,
    },
    /// End a session, if it is still open.
    Close { session_id: String },
}

/// The way from the sockets to the service that runs the live sessions.
// Unbounded so that closing never fails. A socket waits for each reply, so it
// queues at most one request and, when it ends, one close per session.
#[derive(Clone)]
pub struct Live(mpsc::UnboundedSender<LiveRequest>);

impl Live {
    /// The receiver goes to the service that runs the sessions.
    pub fn channel() -> (Self, mpsc::UnboundedReceiver<LiveRequest>) {
        let (requests, service) = mpsc::unbounded_channel();
        (Self(requests), service)
    }
}

/// Events waiting for one socket: room for the answers and candidates of a
/// page full of cameras.
const QUEUE: usize = 256;

/// The longest a socket waits for the service's reply. Meanwhile it sees
/// neither its client leave nor its token revoked.
const REPLY_TIMEOUT: Duration = Duration::from_secs(10);

/// The live sessions that one socket opened. Dropping it closes them.
pub(crate) struct Viewer {
    live: Live,
    sessions: BTreeSet<String>,
    events: broadcast::Sender<Event>,
    queue: broadcast::Receiver<Event>,
}

impl Viewer {
    pub fn new(live: Live) -> Self {
        let (events, queue) = broadcast::channel(QUEUE);
        Self {
            live,
            sessions: BTreeSet::new(),
            events,
            queue,
        }
    }

    /// Returns the ID of the new session.
    pub async fn offer(
        &mut self,
        stream_id: String,
        sdp: String,
        ice_servers: Option<Vec<IceServer>>,
    ) -> Result<String, Code> {
        let session_id = auth::hex(&auth::random::<16>()?);
        // Owned before it is open, so that it closes even if the socket ends
        // while this waits.
        self.sessions.insert(session_id.clone());
        let events = self.events.clone();
        let opened = self
            .ask(|reply| LiveRequest::Offer {
                session_id: session_id.clone(),
                stream_id,
                sdp,
                ice_servers,
                events,
                reply,
            })
            .await;
        match opened {
            Some(Ok(())) => Ok(session_id),
            Some(Err(code)) => {
                self.sessions.remove(&session_id);
                Err(code)
            }
            None => {
                // It may still open.
                let _ = self.close(session_id);
                Err(Code::StreamUnavailable)
            }
        }
    }

    pub async fn candidate(
        &self,
        session_id: String,
        candidate: String,
        sdp_mid: Option<String>,
        sdp_mline_index: Option<u32>,
    ) -> Result<(), Code> {
        if !self.sessions.contains(&session_id) {
            return Err(Code::NotFound);
        }
        self.ask(|reply| LiveRequest::Candidate {
            session_id,
            candidate,
            sdp_mid,
            sdp_mline_index,
            reply,
        })
        .await
        .unwrap_or(Err(Code::StreamUnavailable))
    }

    pub fn close(&mut self, session_id: String) -> Result<(), Code> {
        if !self.sessions.remove(&session_id) {
            return Err(Code::NotFound);
        }
        let _ = self.live.0.send(LiveRequest::Close { session_id });
        Ok(())
    }

    /// The next event of an open session. `None` when the socket fell too far
    /// behind to follow its sessions.
    pub async fn next(&mut self) -> Option<Event> {
        loop {
            let event = self.queue.recv().await.ok()?;
            let open = match &event {
                Event::LiveClosed { session_id, .. } => self.sessions.remove(session_id),
                Event::LiveAnswer { session_id, .. } | Event::LiveCandidate { session_id, .. } => {
                    self.sessions.contains(session_id)
                }
                _ => false,
            };
            if open {
                return Some(event);
            }
        }
    }

    /// The service's reply. `None` when it took too long.
    async fn ask(
        &self,
        request: impl FnOnce(oneshot::Sender<Result<(), Code>>) -> LiveRequest,
    ) -> Option<Result<(), Code>> {
        let (reply, answer) = oneshot::channel();
        let _ = self.live.0.send(request(reply));
        let answer = timeout(REPLY_TIMEOUT, answer).await.ok()?;
        Some(answer.unwrap_or(Err(Code::StreamUnavailable)))
    }
}

impl Drop for Viewer {
    fn drop(&mut self) {
        for session_id in std::mem::take(&mut self.sessions) {
            let _ = self.live.0.send(LiveRequest::Close { session_id });
        }
    }
}
