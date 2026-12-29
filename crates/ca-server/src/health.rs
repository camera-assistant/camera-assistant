//! Core's latest health snapshot. Kernel counters are sampled off the
//! runtime thread. API calls never wait on procfs, a worker or the bridge.
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::time::Duration;

use ca_api_types::info::{LayerStatus, SandboxInfo};
use ca_core::clock::{Clock, SystemClock};
use ca_public::{Health, HealthItem, HealthState};
use ca_supervisor::{
    HealthSnapshot, HealthSource,
    memory::{Memory, MemoryProbe},
};

/// One counter set per process incarnation, including Linux start ticks
/// to avoid comparing two processes that reused the same PID.
type Previous = BTreeMap<(u32, u64), (Duration, Duration)>;

/// Convert procfs clock ticks to a duration without losing subsecond time.
fn duration(ticks: u64) -> Option<Duration> {
    let hz = rustix::param::clock_ticks_per_second();
    let seconds = ticks.checked_div(hz)?;
    let nanos = ticks
        .checked_rem(hz)?
        .checked_mul(1_000_000_000)?
        .checked_div(hz)?;
    Some(Duration::new(seconds, u32::try_from(nanos).ok()?))
}

/// `proc_pid_stat(5)`, fields 14, 15 and 22. The command can include ')'.
fn counters(stat: &str) -> Option<(Duration, u64)> {
    let mut fields = stat.rsplit_once(')')?.1.split_ascii_whitespace().skip(11);
    let user: u64 = fields.next()?.parse().ok()?;
    let system = fields.next()?.parse().ok()?;
    Some((
        duration(user.checked_add(system)?)?,
        fields.nth(6)?.parse().ok()?,
    ))
}

/// New items have no fabricated counters.
fn item(key: String, state: HealthState, message: String) -> HealthItem {
    HealthItem {
        key,
        state,
        message,
        numbers: BTreeMap::new(),
    }
}

/// A single sample. Retain previous CPU readings only for live processes.
#[derive(Default)]
struct Sample {
    /// Health items for authenticated clients.
    items: Vec<HealthItem>,
    /// Current CPU baselines.
    current: Previous,
    /// Linux boot time including suspended time, like field 22.
    uptime: Option<Duration>,
}

impl Sample {
    /// A percentage of one logical CPU. Lifetime average on first sight.
    fn cpu(&mut self, pid: u32, previous: &Previous, entry: &mut HealthItem) -> Option<()> {
        let (cpu, start) = counters(&std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?)?;
        let at = self.uptime?;
        let key = (pid, start);
        let age = at.saturating_sub(duration(start)?);
        let (last, used) = previous
            .get(&key)
            .copied()
            .unwrap_or((duration(start)?, Duration::ZERO));
        self.current.insert(key, (at, cpu));
        entry
            .numbers
            .insert("uptime_seconds".into(), age.as_secs_f64());
        entry
            .numbers
            .insert("cpu_seconds".into(), cpu.as_secs_f64());
        let elapsed = at.saturating_sub(last);
        if !elapsed.is_zero() {
            let percent = cpu
                .saturating_sub(used)
                .saturating_mul(100)
                .div_duration_f64(elapsed);
            entry.numbers.insert("cpu_percent".into(), percent);
        }
        Some(())
    }

    /// Unknown kernel figures are omitted and reported as a warning.
    fn process(&mut self, role: &str, pid: u32, memory: Memory, previous: &Previous) {
        let mut entry = item(
            format!("process.{role}"),
            HealthState::Ok,
            format!("{role} running"),
        );
        entry.numbers.insert("pid".into(), pid.into());
        let mut missing = Vec::new();
        if self.cpu(pid, previous, &mut entry).is_none() {
            missing.push("CPU/uptime");
        }
        for (name, value) in [
            ("rss_bytes", memory.rss_bytes),
            ("pss_bytes", memory.pss_bytes),
        ] {
            if let Some(bytes) = value {
                #[expect(
                    clippy::cast_precision_loss,
                    reason = "RSS and PSS are page-scale measurements, exposed as floating-point gauges"
                )]
                let gauge = bytes as f64;
                entry.numbers.insert(name.into(), gauge);
            } else {
                missing.push(name);
            }
        }
        if !missing.is_empty() {
            entry.state = HealthState::Warning;
            entry.message = format!(
                "{role}: kernel counters unavailable ({})",
                missing.join(", ")
            );
        }
        self.items.push(entry);
    }

    /// One item per layer, reporting only the corresponding diagnostic.
    fn sandbox(&mut self, role: &str, report: &SandboxInfo) {
        for (layer, enforced) in [
            ("no_new_privs", report.no_new_privs),
            ("seccomp", report.seccomp == LayerStatus::Enforced),
            ("landlock.fs", report.landlock.fs == LayerStatus::Enforced),
            ("landlock.net", report.landlock.net == LayerStatus::Enforced),
        ] {
            // Landlock reports partial protection as Enforced with a
            // layer-specific diagnostic. Keep that diagnostic visible.
            let diagnostic = report.notes.iter().find_map(|note| {
                let (name, reason) = note.split_once(": ")?;
                (name == layer
                    || (name == "landlock"
                        && layer.starts_with("landlock.")
                        && reason.starts_with("not supported")))
                .then_some(reason)
            });
            let (state, reason) = match diagnostic {
                Some(reason) => (HealthState::Warning, reason),
                None if enforced => (HealthState::Ok, "enforced"),
                None => (HealthState::Warning, "not enforced by this host"),
            };
            self.items.push(item(
                format!("sandbox.{role}.{layer}"),
                state,
                format!("{role} {layer}: {reason}"),
            ));
        }
        // These protections have diagnostics only, with no status field.
        // Emit one warning per affected protection, never arbitrary notes.
        for (layer, description) in [
            ("rlimit", "resource limit unavailable"),
            ("setpriority", "could not lower scheduling priority"),
        ] {
            if let Some(reason) = report.notes.iter().find_map(|note| {
                let (name, reason) = note.split_once(": ")?;
                (name == layer).then_some(reason)
            }) {
                self.items.push(item(
                    format!("sandbox.{role}.{layer}"),
                    HealthState::Warning,
                    format!("{role} {description}: {reason}"),
                ));
            }
        }
    }

    /// The supervisor can be restarting while core continues serving health.
    fn supervisor(&mut self, snapshot: &HealthSnapshot, previous: &Previous) {
        let process = &snapshot.metrics.supervisor.process;
        self.process(
            "supervisor",
            process.pid,
            Memory {
                rss_bytes: process.rss_bytes,
                pss_bytes: process.pss_bytes,
            },
            previous,
        );
        self.sandbox("supervisor", &snapshot.sandbox);
        for (id, worker) in &snapshot.metrics.workers {
            let role = format!("worker.{id}");
            let p = &worker.process;
            self.process(
                &role,
                p.pid,
                Memory {
                    rss_bytes: p.rss_bytes,
                    pss_bytes: p.pss_bytes,
                },
                previous,
            );
            if let Some(report) = snapshot.workers.get(&p.pid) {
                self.sandbox(&role, report);
            } else {
                self.items.push(item(
                    format!("sandbox.{role}"),
                    HealthState::Warning,
                    format!("{role}: waiting for sandbox report"),
                ));
            }
        }
    }

    /// Add process counters alongside the existing per-stream exposition.
    fn metrics(&self, snapshot: &HealthSnapshot) -> Option<String> {
        let mut text = snapshot.prometheus()?;
        self.append_process_metrics(&mut text)?;
        Some(text)
    }

    /// Workers arrive in the same connection ID order as the exporter's
    /// `BTreeMap`. Only the scrape is capped, never the health snapshot.
    fn append_process_metrics(&self, text: &mut String) -> Option<()> {
        let mut workers = 0usize;
        // Prometheus text 0.0.4 requires all samples in a family together.
        let mut families = BTreeMap::<_, String>::new();
        for item in &self.items {
            if let Some(role) = item.key.strip_prefix("process.") {
                if role.starts_with("worker.") {
                    if workers >= HealthSnapshot::MAX_EXPORTED_WORKERS {
                        continue;
                    }
                    workers = workers.saturating_add(1);
                }
                let role = role
                    .replace('\\', "\\\\")
                    .replace('"', "\\\"")
                    .replace('\n', "\\n");
                for (name, value) in &item.numbers {
                    writeln!(
                        families.entry(name).or_default(),
                        "ca_process_{name}{{role=\"{role}\"}} {value}"
                    )
                    .ok()?;
                }
            }
        }
        for samples in families.values() {
            text.push_str(samples);
        }
        Some(())
    }
}

/// Read memory using pre-opened descriptors and the existing kernel probe.
async fn memory(probe: Option<&MemoryProbe>) -> Memory {
    if let Some(probe) = probe {
        probe.sample(SystemClock.now()).await
    } else {
        Memory::default()
    }
}

/// Keep the watchdog and user requests independent of the sampling loop.
pub(super) async fn run(
    state: Health,
    source: HealthSource,
    main: Option<MemoryProbe>,
    parent: i32,
) {
    let core = MemoryProbe::open("/proc/self/smaps_rollup");
    let mut previous = Previous::new();
    loop {
        let remote = tokio::select! {
            snapshot = source.snapshot() => snapshot,
            () = SystemClock.sleep(Duration::from_secs(2)) => None,
        };
        let mut processes = vec![
            (
                "main".to_owned(),
                u32::try_from(parent).ok(),
                memory(main.as_ref()).await,
            ),
            (
                "core".to_owned(),
                Some(std::process::id()),
                memory(core.as_ref()).await,
            ),
        ];
        for (role, pid) in source.helpers() {
            let probe = pid.and_then(|id| MemoryProbe::open(&format!("/proc/{id}/smaps_rollup")));
            processes.push((format!("helper.{role}"), pid, memory(probe.as_ref()).await));
        }
        let last = std::mem::take(&mut previous);
        let output = state.clone();
        let result = ca_core::task::spawn_blocking_named("health.sample", move || {
            let mut sample = Sample {
                uptime: boot_time(),
                ..Sample::default()
            };
            sample.items.push(item(
                "server.version".into(),
                HealthState::Ok,
                env!("CARGO_PKG_VERSION").into(),
            ));
            for (role, pid, figures) in processes {
                if let Some(pid) = pid {
                    sample.process(&role, pid, figures, &last);
                } else {
                    sample.items.push(item(
                        format!("process.{role}"),
                        HealthState::Error,
                        format!("{role} waiting for restart"),
                    ));
                }
            }
            if let Some(snapshot) = &remote {
                sample.supervisor(snapshot, &last);
            } else {
                sample.items.push(item(
                    "process.supervisor".into(),
                    HealthState::Error,
                    "Supervisor unavailable, retrying".into(),
                ));
            }
            let metrics = remote
                .as_ref()
                .and_then(|snapshot| sample.metrics(snapshot));
            output.publish(sample.items, metrics);
            sample.current
        })
        .await;
        previous = result.unwrap_or_default();
        SystemClock.sleep(Duration::from_secs(2)).await;
    }
}

/// `proc_uptime(5)`, first field in seconds.
fn boot_time() -> Option<Duration> {
    Duration::try_from_secs_f64(
        std::fs::read_to_string("/proc/uptime")
            .ok()?
            .split_whitespace()
            .next()?
            .parse()
            .ok()?,
    )
    .ok()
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
    fn proc_stat_handles_parentheses_and_short_or_invalid_counters() {
        let stat = format!("1 (name) x) S {}20 30 0 0 0 0 0 0 456", "0 ".repeat(10));
        assert_eq!(counters(&stat), Some((duration(50).unwrap(), 456)));
        assert_eq!(counters("1 (truncated) S"), None);
        assert_eq!(counters(&stat.replace("20", "invalid")), None);
        assert!(boot_time().is_some());
    }

    #[tokio::test]
    async fn own_process_reports_kernel_bytes_and_cpu_time() {
        let probe = MemoryProbe::open("/proc/self/smaps_rollup").unwrap();
        let mut sample = Sample {
            uptime: boot_time(),
            ..Sample::default()
        };
        let pid = std::process::id();
        sample.process("core", pid, memory(Some(&probe)).await, &Previous::new());
        let process = &sample.items[0];
        assert_eq!(process.state, HealthState::Ok);
        assert_eq!(process.numbers["pid"], f64::from(pid));
        assert!(process.numbers["rss_bytes"] >= process.numbers["pss_bytes"]);
        assert!(process.numbers["pss_bytes"] > 0.0);
        assert!(process.numbers["cpu_seconds"] >= 0.0);
        assert!(process.numbers["uptime_seconds"] >= 0.0);
        let mut next = Sample {
            uptime: sample.uptime.map(|t| t + Duration::from_secs(1)),
            ..Sample::default()
        };
        next.process("core", pid, memory(Some(&probe)).await, &sample.current);
        assert!(next.items[0].numbers["cpu_percent"] >= 0.0);
    }

    #[test]
    fn process_scrape_caps_only_workers_and_preserves_health() {
        let limit = HealthSnapshot::MAX_EXPORTED_WORKERS;
        let mut sample = Sample::default();
        for role in (0..=limit)
            .map(|i| format!("worker.c{i:05}"))
            .chain(["helper.test".into()])
        {
            let mut process = item(format!("process.{role}"), HealthState::Ok, String::new());
            process.numbers.insert("pid".into(), 1.0);
            sample.items.push(process);
        }
        let mut text = String::new();
        sample.append_process_metrics(&mut text).unwrap();
        assert_eq!(text.matches("role=\"worker.").count(), limit);
        assert!(text.contains(&format!("worker.c{:05}", limit - 1)));
        assert!(!text.contains(&format!("worker.c{limit:05}")));
        assert!(text.contains("helper.test"));
        assert_eq!(sample.items.len(), limit + 2);
    }

    #[test]
    fn partial_landlock_warns_only_for_the_affected_layer_on_each_role() {
        let reason = "partially enforced; the kernel lacks some of the requested access rights";
        for role in ["supervisor", "worker.c1"] {
            for layer in ["landlock.fs", "landlock.net"] {
                let mut sample = Sample::default();
                sample.sandbox(
                    role,
                    &SandboxInfo {
                        uid: 1,
                        gid: 1,
                        no_new_privs: true,
                        seccomp: LayerStatus::Enforced,
                        landlock: ca_api_types::info::LandlockInfo {
                            fs: LayerStatus::Enforced,
                            net: LayerStatus::Enforced,
                            abi: 4,
                        },
                        notes: vec![
                            "landlock: unrelated path not granted: missing".into(),
                            format!("{layer}: {reason}"),
                        ],
                    },
                );
                let warnings: Vec<_> = sample
                    .items
                    .iter()
                    .filter(|i| i.state != HealthState::Ok)
                    .collect();
                assert_eq!(warnings.len(), 1);
                assert_eq!(warnings[0].state, HealthState::Warning);
                assert_eq!(warnings[0].key, format!("sandbox.{role}.{layer}"));
                assert_eq!(warnings[0].message, format!("{role} {layer}: {reason}"));
            }
        }
    }

    #[test]
    fn worker_limit_and_priority_failures_are_independent_warnings() {
        let limit = "no RLIMIT_FSIZE of 0, standard error is a regular file the worker logs to";
        let mut sample = Sample::default();
        sample.sandbox(
            "worker.c1",
            &SandboxInfo {
                uid: 1,
                gid: 1,
                no_new_privs: true,
                seccomp: LayerStatus::Enforced,
                landlock: ca_api_types::info::LandlockInfo {
                    fs: LayerStatus::Enforced,
                    net: LayerStatus::Enforced,
                    abi: 4,
                },
                notes: vec![
                    format!("rlimit: {limit}"),
                    "setpriority: Operation not permitted".into(),
                    "landlock: private path not granted: missing".into(),
                ],
            },
        );
        let warnings: BTreeMap<_, _> = sample
            .items
            .iter()
            .filter(|item| item.state == HealthState::Warning)
            .map(|item| (item.key.as_str(), item.message.as_str()))
            .collect();
        assert_eq!(warnings.len(), 2);
        assert!(warnings["sandbox.worker.c1.rlimit"].contains(limit));
        assert!(warnings["sandbox.worker.c1.setpriority"].contains("Operation not permitted"));
        assert!(
            sample
                .items
                .iter()
                .all(|item| !item.message.contains("private path"))
        );
    }

    #[test]
    fn missing_counters_and_layers_name_the_problem() {
        let mut sample = Sample::default();
        sample.process("helper.test", u32::MAX, Memory::default(), &Previous::new());
        let process = &sample.items[0];
        assert_eq!(process.state, HealthState::Warning);
        assert_eq!(process.numbers.len(), 1);
        assert!(process.message.contains("pss_bytes"));
        sample.sandbox(
            "worker.front",
            &SandboxInfo {
                uid: 1,
                gid: 1,
                no_new_privs: true,
                seccomp: LayerStatus::Enforced,
                landlock: ca_api_types::info::LandlockInfo {
                    fs: LayerStatus::Enforced,
                    net: LayerStatus::Unavailable,
                    abi: 3,
                },
                notes: vec!["landlock.net: requires ABI 4".into()],
            },
        );
        assert_eq!(sample.items[1].state, HealthState::Ok);
        let warning = &sample.items[4];
        assert_eq!(warning.state, HealthState::Warning);
        assert_eq!(warning.key, "sandbox.worker.front.landlock.net");
        assert!(warning.message.contains("requires ABI 4"));
    }
}
