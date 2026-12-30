//! A bounded projection of service tracing events. Never copy formatted arguments,
//! spans, third-party records or arbitrary field values into the public API.
use std::{
    collections::VecDeque,
    fs::File,
    os::unix::{fs::FileExt, net::UnixDatagram},
    sync::{Mutex, OnceLock},
};
use tracing_subscriber::Layer;

#[derive(Default, Clone, serde::Deserialize, serde::Serialize, schemars::JsonSchema)]
pub struct Line {
    level: String,
    target: String,
    pub(crate) message: String,
    pub(crate) camera_id: Option<String>,
}

const CAPACITY: usize = 256;
static BUFFER: OnceLock<Mutex<VecDeque<Line>>> = OnceLock::new();

static POLICY: OnceLock<File> = OnceLock::new();
static FORWARD: OnceLock<UnixDatagram> = OnceLock::new();
static CAMERA: OnceLock<String> = OnceLock::new();

pub struct Logs;

impl Logs {
    pub fn configure(file: File) {
        let _ = POLICY.set(file);
        Self::enable();
    }

    pub(crate) fn set_level(policy: u8) -> bool {
        POLICY
            .get()
            .is_some_and(|file| matches!(file.write_at(&[policy], 0), Ok(1)))
    }

    pub fn forward(socket: UnixDatagram, camera: Option<String>) {
        if let Some(id) = camera {
            let _ = CAMERA.set(id);
        }
        let _ = FORWARD.set(socket);
    }

    /// Treat every forwarded datagram as untrusted. Only static messages,
    /// Rust targets and registry-generated camera ids may enter the ring.
    pub async fn collect(socket: tokio::net::UnixDatagram) {
        let mut bytes = [0; 1025];
        while let Ok(n) = socket.recv(&mut bytes).await {
            if n > 1024 {
                continue;
            }
            if let Ok(line) = serde_json::from_slice::<Line>(&bytes[..n])
                && line.valid()
            {
                Self::push(line);
            }
        }
    }

    fn push(line: Line) {
        if let Some(buffer) = BUFFER.get()
            && let Ok(mut lines) = buffer.lock()
        {
            if lines.len() == CAPACITY {
                lines.pop_front();
            }
            lines.push_back(line);
        }
    }

    pub fn enable() {
        BUFFER.get_or_init(Default::default);
    }
    pub(crate) fn recent() -> Vec<Line> {
        BUFFER
            .get()
            .and_then(|lines| {
                lines
                    .lock()
                    .ok()
                    .map(|lines| lines.iter().cloned().collect())
            })
            .unwrap_or_default()
    }
}

fn safe_message(text: &str) -> bool {
    matches!(
        text,
        "camera registry changed"
            | "obsolete camera credentials pending cleanup"
            | "core services ready"
            | "public API listening"
            | "public API accept failed, retrying"
            | "core credentials applied"
            | "camera registry is read-only because the data directory is root-owned"
            | "ca-server starting"
            | "worker starting"
            | "camera worker started"
            | "worker spawned"
            | "worker ready"
            | "worker exited"
            | "connection created"
            | "supervisor ready"
            | "sandbox applied"
            | "core demand reconciled"
            | "log level changed"
            | "worker scheduling priority lowered"
            | "camera control channel ended"
            | "connection released"
            | "connection demand changed"
            | "stream desired state set"
            | "stream deleted"
            | "session closed"
            | "camera ports changed, replacing worker"
            | "worker killed"
    )
}

fn camera_id(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit())
}

// A duplicate descriptor can change O_NONBLOCK for every sender. Set the
// flag on each syscall so logging never waits for space in core's queue.
fn forward_record(socket: &UnixDatagram, bytes: &[u8]) -> rustix::io::Result<usize> {
    rustix::net::send(socket, bytes, rustix::net::SendFlags::DONTWAIT)
}

impl Line {
    fn valid(&self) -> bool {
        matches!(
            self.level.as_str(),
            "ERROR" | "WARN" | "INFO" | "DEBUG" | "TRACE"
        ) && self.target.starts_with("ca_")
            && self.target.len() <= 128
            && self
                .target
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b':'))
            && self.camera_id.as_deref().is_none_or(camera_id)
            && (safe_message(&self.message)
                || self
                    .message
                    .strip_prefix("event at line ")
                    .is_some_and(|line| line.parse::<u32>().is_ok_and(|n| n.to_string() == line)))
    }
}

impl tracing::field::Visit for Line {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if matches!(field.name(), "camera_id" | "camera.id") && camera_id(value) {
            self.camera_id = Some(value.into());
        }
    }
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            let text = format!("{value:?}");
            if safe_message(&text) {
                self.message = text;
            }
        }
    }
}

struct CameraId(String);

impl<S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>> Layer<S>
    for Logs
{
    fn on_new_span(
        &self,
        attrs: &tracing::span::Attributes<'_>,
        id: &tracing::span::Id,
        ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if attrs.metadata().fields().field("camera_id").is_none() {
            return;
        }
        let mut fields = Line::default();
        attrs.record(&mut fields);
        if let Some(camera) = fields.camera_id
            && let Some(span) = ctx.span(id)
        {
            span.extensions_mut().insert(CameraId(camera));
        }
    }

    fn on_event(&self, event: &tracing::Event<'_>, ctx: tracing_subscriber::layer::Context<'_, S>) {
        if BUFFER.get().is_none() && FORWARD.get().is_none() {
            return;
        }
        let meta = event.metadata();
        if !meta.target().starts_with("ca_") {
            return;
        }
        let mut line = Line {
            level: meta.level().to_string(),
            target: meta.target().into(),
            message: meta.name().into(),
            camera_id: CAMERA.get().filter(|id| camera_id(id)).cloned(),
        };
        event.record(&mut line);
        if line.camera_id.is_none()
            && let Some(mut scope) = ctx.event_scope(event)
        {
            line.camera_id =
                scope.find_map(|span| span.extensions().get::<CameraId>().map(|id| id.0.clone()));
        }
        if let Some(socket) = FORWARD.get() {
            if !safe_message(&line.message) {
                // The module target plus a static source line identifies this
                // call site without sending a path or formatted arguments.
                line.message = format!("event at line {}", meta.line().unwrap_or_default());
            }
            if let Ok(bytes) = serde_json::to_vec(&line)
                && bytes.len() <= 1024
            {
                let _ = forward_record(socket, &bytes);
            }
        } else {
            Logs::push(line);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_log_queue_never_blocks_after_a_sibling_changes_flags() {
        let (sender, _reader) = UnixDatagram::pair().unwrap();
        sender.set_nonblocking(true).unwrap();
        let bytes = [0; 1024];
        while sender.send(&bytes).is_ok() {}
        sender.try_clone().unwrap().set_nonblocking(false).unwrap();
        // A blocking regression must fail the test rather than hang it.
        sender
            .set_write_timeout(Some(std::time::Duration::from_millis(100)))
            .unwrap();
        let start = std::time::Instant::now();
        assert_eq!(
            forward_record(&sender, &bytes),
            Err(rustix::io::Errno::AGAIN)
        );
        assert!(start.elapsed() < std::time::Duration::from_millis(80));
    }

    #[test]
    fn forwarded_records_reject_secret_bearing_fields() {
        let line = Line {
            level: "INFO".into(),
            target: "ca_supervisor::driver".into(),
            message: "worker ready".into(),
            camera_id: Some("0123456789abcdef0123456789abcdef".into()),
        };
        assert!(line.valid());
        for message in ["event at line 17", "event at line 42"] {
            assert!(
                Line {
                    message: message.into(),
                    ..line.clone()
                }
                .valid()
            );
        }
        assert!(
            !Line {
                message: "event at line 17 sentinel".into(),
                ..line.clone()
            }
            .valid()
        );
        for field in ["level", "target", "message", "camera_id"] {
            let mut record = serde_json::to_value(&line).unwrap();
            record[field] = "ca_test://reader:sentinel@host".into();
            assert!(!serde_json::from_value::<Line>(record).unwrap().valid());
        }
        assert!(
            !Line {
                target: "third_party".into(),
                ..line.clone()
            }
            .valid()
        );
        assert!(
            !Line {
                camera_id: Some("x".repeat(32)),
                ..line.clone()
            }
            .valid()
        );
        assert!(
            !Line {
                target: format!("ca_{}", "x".repeat(126)),
                ..line.clone()
            }
            .valid()
        );
        assert!(
            Line {
                target: format!("ca_{}", "x".repeat(125)),
                camera_id: None,
                ..line
            }
            .valid()
        );
    }
}
