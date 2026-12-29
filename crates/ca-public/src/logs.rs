//! A bounded projection of core tracing events. Never copy formatted arguments,
//! spans, third-party records or arbitrary field values into the public API.
use std::{
    collections::VecDeque,
    sync::{Mutex, OnceLock},
};
use tracing_subscriber::Layer;

#[derive(Clone, serde::Serialize, schemars::JsonSchema)]
pub struct Line {
    level: String,
    target: String,
    pub(crate) message: String,
    pub(crate) camera_id: Option<String>,
}

const CAPACITY: usize = 256;
static BUFFER: OnceLock<Mutex<VecDeque<Line>>> = OnceLock::new();

pub struct Logs;

impl Logs {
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

impl tracing::field::Visit for Line {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "camera_id"
            && value.len() == 32
            && value.bytes().all(|b| b.is_ascii_hexdigit())
        {
            self.camera_id = Some(value.into());
        }
    }
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            let text = format!("{value:?}");
            if matches!(
                text.as_str(),
                "camera registry changed"
                    | "obsolete camera credentials pending cleanup"
                    | "core services ready"
                    | "public API listening"
                    | "public API accept failed, retrying"
                    | "public API stopped"
                    | "core credentials applied"
                    | "camera registry is read-only because the data directory is root-owned"
            ) {
                self.message = text;
            }
        }
    }
}

impl<S: tracing::Subscriber> Layer<S> for Logs {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let Some(buffer) = BUFFER.get() else { return };
        let meta = event.metadata();
        if !meta.target().starts_with("ca_") {
            return;
        }
        let mut line = Line {
            level: meta.level().to_string(),
            target: meta.target().into(),
            message: meta.name().into(),
            camera_id: None,
        };
        event.record(&mut line);
        if let Ok(mut lines) = buffer.lock() {
            if lines.len() == CAPACITY {
                lines.pop_front();
            }
            lines.push_back(line);
        }
    }
}
