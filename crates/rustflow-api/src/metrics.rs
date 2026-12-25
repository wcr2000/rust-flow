//! `GET /metrics`: Prometheus text format (RF-131). See
//! `specs/RF-131-metrics-and-logs.md`.

use std::fmt::Write as _;

use rustflow_core::{AttemptState, RunState, TaskState, UnixMillis};
use rustflow_storage::{LATEST_SCHEMA_VERSION, Store};

/// Attempts that ended within this window are counted in the
/// `rustflow_attempts_ended_recent*` series.
pub const RECENT_WINDOW_MS: i64 = 5 * 60 * 1000;

/// The scheduler role's name in the store (RF-130).
const SCHEDULER_ROLE: &str = "scheduler";

/// Linux reports CPU time in clock ticks; this is the value on every
/// common Linux build (`getconf CLK_TCK`).
const CLOCK_TICKS_PER_SECOND: f64 = 100.0;

struct Out(String);

impl Out {
    fn family(&mut self, name: &str, kind: &str, help: &str) {
        let _ = writeln!(self.0, "# HELP {name} {help}");
        let _ = writeln!(self.0, "# TYPE {name} {kind}");
    }

    fn sample(&mut self, name: &str, labels: &[(&str, &str)], value: f64) {
        self.0.push_str(name);
        if !labels.is_empty() {
            self.0.push('{');
            for (i, (k, v)) in labels.iter().enumerate() {
                if i > 0 {
                    self.0.push(',');
                }
                let _ = write!(self.0, "{k}=\"{}\"", escape(v));
            }
            self.0.push('}');
        }
        let _ = writeln!(self.0, " {}", number(value));
    }
}

/// Label values escape backslash, quote and newline.
fn escape(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn number(v: f64) -> String {
    if v.is_nan() {
        "NaN".to_owned()
    } else if v.is_infinite() {
        if v > 0.0 { "+Inf" } else { "-Inf" }.to_owned()
    } else if v.fract() == 0.0 && v.abs() < 1e15 {
        format!("{v:.0}")
    } else {
        format!("{v}")
    }
}

/// Every state in `all`, with its count from `found` or 0, so a series
/// drops to 0 instead of disappearing.
fn every<'a>(all: &'a [&'a str], found: &[(String, u64)]) -> Vec<(&'a str, u64)> {
    all.iter()
        .map(|s| {
            let n = found.iter().find(|(k, _)| k == s).map_or(0, |(_, n)| *n);
            (*s, n)
        })
        .collect()
}

#[allow(clippy::cast_precision_loss)]
fn f(n: u64) -> f64 {
    n as f64
}

#[allow(clippy::cast_precision_loss)]
fn secs(ms: i64) -> f64 {
    ms as f64 / 1000.0
}

/// The metrics text: the store's counts, the scheduler lease and this
/// process's resource use.
pub fn render(store: &Store, now: UnixMillis) -> String {
    let mut o = Out(String::new());
    o.family(
        "rustflow_build_info",
        "gauge",
        "Version of this RustFlow build.",
    );
    o.sample(
        "rustflow_build_info",
        &[("version", env!("CARGO_PKG_VERSION"))],
        1.0,
    );
    let snapshot = store.metrics_snapshot(UnixMillis(now.0.saturating_sub(RECENT_WINDOW_MS)));
    let version = store.schema_version();
    let up = snapshot.is_ok() && matches!(version, Ok(v) if v == LATEST_SCHEMA_VERSION);
    o.family(
        "rustflow_store_up",
        "gauge",
        "1 if the store answers and has the schema this build expects.",
    );
    o.sample("rustflow_store_up", &[], if up { 1.0 } else { 0.0 });
    if let Ok(s) = snapshot {
        o.family("rustflow_runs", "gauge", "Runs in the store, by state.");
        let runs: Vec<&str> = RunState::ALL.iter().map(|x| x.as_str()).collect();
        for (state, n) in every(&runs, &s.runs) {
            o.sample("rustflow_runs", &[("state", state)], f(n));
        }
        o.family(
            "rustflow_task_instances",
            "gauge",
            "Task instances in the store, by state.",
        );
        let tasks: Vec<&str> = TaskState::ALL.iter().map(|x| x.as_str()).collect();
        for (state, n) in every(&tasks, &s.tasks) {
            o.sample("rustflow_task_instances", &[("state", state)], f(n));
        }
        o.family(
            "rustflow_attempts",
            "gauge",
            "Attempts in the store, by state.",
        );
        let attempts: Vec<&str> = AttemptState::ALL.iter().map(|x| x.as_str()).collect();
        for (state, n) in every(&attempts, &s.attempts) {
            o.sample("rustflow_attempts", &[("state", state)], f(n));
        }
        o.family(
            "rustflow_ready_oldest_age_seconds",
            "gauge",
            "How long the longest-waiting ready task has waited for a worker (0 if none).",
        );
        o.sample(
            "rustflow_ready_oldest_age_seconds",
            &[],
            s.oldest_ready_since
                .map_or(0.0, |t| secs(now.0.saturating_sub(t.0).max(0))),
        );
        // Pool sizing signals (RF-202, ADR-036): the same walk the
        // unserved endpoint does, one store read per series group.
        if let Ok(signals) = rustflow_scheduler::scaling_signals(store, now) {
            o.family(
                "rustflow_ready_tasks",
                "gauge",
                "Ready tasks in open runs, by the worker pool their task spec names.",
            );
            for (pool, n) in &signals.ready {
                o.sample("rustflow_ready_tasks", &[("pool", pool.as_str())], f(*n));
            }
            o.family(
                "rustflow_pool_slots",
                "gauge",
                "Task slots of live workers that serve the pool; pool=\"\" is a worker that serves every pool.",
            );
            for (pool, n) in &signals.slots {
                o.sample("rustflow_pool_slots", &[("pool", pool.as_str())], f(*n));
            }
            o.family(
                "rustflow_unserved_tasks",
                "gauge",
                "Ready tasks no live worker serves, by pool and bundle.",
            );
            for u in &signals.unserved {
                let n = u64::try_from(u.ready_tasks).unwrap_or(u64::MAX);
                o.sample(
                    "rustflow_unserved_tasks",
                    &[
                        ("pool", u.pool.as_str()),
                        ("bundle", u.bundle.as_deref().unwrap_or("")),
                    ],
                    f(n),
                );
            }
        }
        o.family(
            "rustflow_attempts_ended_recent",
            "gauge",
            "Attempts that ended in the last 5 minutes, by state.",
        );
        let ended: Vec<&str> = attempts
            .iter()
            .copied()
            .filter(|a| *a != "running")
            .collect();
        let counts: Vec<(String, u64)> = s
            .recent_attempts
            .iter()
            .map(|(k, n, _)| (k.clone(), *n))
            .collect();
        let times: Vec<(String, u64)> = s
            .recent_attempts
            .iter()
            .map(|(k, _, ms)| (k.clone(), *ms))
            .collect();
        for (state, n) in every(&ended, &counts) {
            o.sample("rustflow_attempts_ended_recent", &[("state", state)], f(n));
        }
        o.family(
            "rustflow_attempts_ended_recent_seconds",
            "gauge",
            "Total running time of the attempts that ended in the last 5 minutes, by state.",
        );
        for (state, ms) in every(&ended, &times) {
            o.sample(
                "rustflow_attempts_ended_recent_seconds",
                &[("state", state)],
                f(ms) / 1000.0,
            );
        }
        o.family("rustflow_schedules", "gauge", "Cron schedules, by paused.");
        o.sample(
            "rustflow_schedules",
            &[("paused", "false")],
            f(s.schedules.0),
        );
        o.sample(
            "rustflow_schedules",
            &[("paused", "true")],
            f(s.schedules.1),
        );
        o.family(
            "rustflow_dataset_triggers",
            "gauge",
            "Dataset triggers, by paused.",
        );
        o.sample(
            "rustflow_dataset_triggers",
            &[("paused", "false")],
            f(s.dataset_triggers.0),
        );
        o.sample(
            "rustflow_dataset_triggers",
            &[("paused", "true")],
            f(s.dataset_triggers.1),
        );
    }
    if let Ok(lease) = store.leadership(SCHEDULER_ROLE) {
        o.family(
            "rustflow_scheduler_leader",
            "gauge",
            "1 for the serve process that holds the scheduler lease, if the lease is current.",
        );
        o.family(
            "rustflow_scheduler_lease_expires_timestamp_seconds",
            "gauge",
            "When the scheduler lease runs out unless renewed (Unix time).",
        );
        if let Some(l) = lease {
            if l.expires_at > now {
                o.sample("rustflow_scheduler_leader", &[("holder", &l.holder)], 1.0);
            }
            o.sample(
                "rustflow_scheduler_lease_expires_timestamp_seconds",
                &[],
                secs(l.expires_at.0),
            );
        }
    }
    process_metrics(&mut o);
    o.0
}

/// Resident memory and CPU time of this process, from `/proc` (Linux).
fn process_metrics(o: &mut Out) {
    if let Some(rss_kib) = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("VmRSS:"))
                .and_then(|v| v.split_whitespace().next()?.parse::<u64>().ok())
        })
    {
        o.family(
            "process_resident_memory_bytes",
            "gauge",
            "Resident memory of this process.",
        );
        o.sample(
            "process_resident_memory_bytes",
            &[],
            f(rss_kib.saturating_mul(1024)),
        );
    }
    // Fields after the command name (which may contain spaces) in
    // /proc/self/stat; utime and stime are the 14th and 15th fields.
    if let Some(ticks) = std::fs::read_to_string("/proc/self/stat")
        .ok()
        .and_then(|s| {
            let rest = s.rsplit_once(')')?.1;
            let fields: Vec<&str> = rest.split_whitespace().collect();
            let utime: u64 = fields.get(11)?.parse().ok()?;
            let stime: u64 = fields.get(12)?.parse().ok()?;
            Some(utime.saturating_add(stime))
        })
    {
        o.family(
            "process_cpu_seconds_total",
            "counter",
            "User and system CPU time of this process.",
        );
        o.sample(
            "process_cpu_seconds_total",
            &[],
            f(ticks) / CLOCK_TICKS_PER_SECOND,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn special_numbers_use_the_exposition_spelling() {
        assert_eq!(number(f64::INFINITY), "+Inf");
        assert_eq!(number(f64::NEG_INFINITY), "-Inf");
        assert_eq!(number(f64::NAN), "NaN");
        assert_eq!(number(1e16), "10000000000000000");
    }

    #[test]
    fn label_values_are_escaped_and_numbers_plain() {
        let mut o = Out(String::new());
        o.sample("m", &[("a", "x\"y\\z\nw")], 3.0);
        o.sample("n", &[], 0.25);
        assert_eq!(o.0, "m{a=\"x\\\"y\\\\z\\nw\"} 3\nn 0.25\n");
    }
}
