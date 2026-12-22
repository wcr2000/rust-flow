//! The standing-worker registry (RF-113, ADR-016): which workers are up, the
//! pools and bundle label each one serves and when it was last heard.
//!
//! A runner that starts tasks (`rustflow worker`, or `serve` unless it is
//! `--no-execute`) writes its own row at its first step and refreshes
//! `last_seen_at` on later steps; it removes the row when it stops after a
//! drain. A worker that crashes or loses the store leaves its row behind,
//! and a reader tells it apart from a live one by `last_seen_at`: a row
//! older than [`WORKER_STALE_AFTER_MS`] belongs to a worker that is no
//! longer heard.

use rustflow_core::UnixMillis;

use crate::db::{Row, params};
use crate::{Result, Store, StoreError};

/// Longest worker ID the registry keeps.
pub const MAX_WORKER_ID_LEN: usize = 128;
/// How long after its last heartbeat a worker is shown as stale: three
/// missed heartbeats of five seconds each (ADR-016).
pub const WORKER_STALE_AFTER_MS: i64 = 15_000;

/// One registered standing worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerRecord {
    /// ID the worker records on its claims.
    pub worker_id: String,
    /// Pools it serves; empty means every pool.
    pub pools: Vec<String>,
    /// Bundle label it serves (ADR-021); `None` when it was started without
    /// `--bundle` and so runs only pipelines that name no bundle.
    pub bundle: Option<String>,
    /// Task slots it runs at once (`--parallel`).
    pub slots: u32,
    /// When it first registered.
    pub started_at: UnixMillis,
    /// When it last sent a heartbeat.
    pub last_seen_at: UnixMillis,
}

impl WorkerRecord {
    /// Whether nothing has been heard from this worker for longer than
    /// [`WORKER_STALE_AFTER_MS`] at `now`.
    pub fn is_stale(&self, now: UnixMillis) -> bool {
        now.0.saturating_sub(self.last_seen_at.0) > WORKER_STALE_AFTER_MS
    }
}

fn check_worker_id(worker_id: &str) -> Result<()> {
    let ok = !worker_id.is_empty()
        && worker_id.len() <= MAX_WORKER_ID_LEN
        && worker_id.bytes().all(|b| b.is_ascii_graphic());
    if ok {
        Ok(())
    } else {
        Err(StoreError::Invalid(format!(
            "worker id must be 1-{MAX_WORKER_ID_LEN} printable ASCII characters without spaces"
        )))
    }
}

/// Pools as stored: names joined by commas; empty for every pool.
fn pools_text(pools: &[String]) -> String {
    pools.join(",")
}

fn pools_from_text(text: &str) -> Vec<String> {
    text.split(',')
        .filter(|p| !p.is_empty())
        .map(str::to_owned)
        .collect()
}

fn worker_from_row(r: &Row<'_>) -> crate::db::Result<WorkerRecord> {
    let worker_id: String = r.get(0)?;
    let pools: String = r.get(1)?;
    let bundle: Option<String> = r.get(2)?;
    let slots: i64 = r.get(3)?;
    let started_at: i64 = r.get(4)?;
    let last_seen_at: i64 = r.get(5)?;
    let slots = u32::try_from(slots)
        .ok()
        .filter(|s| *s >= 1)
        .ok_or_else(|| crate::db::DbError::Conversion(format!("worker slots {slots}")))?;
    Ok(WorkerRecord {
        worker_id,
        pools: pools_from_text(&pools),
        bundle,
        slots,
        started_at: UnixMillis(started_at),
        last_seen_at: UnixMillis(last_seen_at),
    })
}

const WORKER_SELECT: &str =
    "SELECT worker_id, pools, bundle, slots, started_at, last_seen_at FROM worker";

impl Store {
    /// Register a standing worker, or refresh the row of one already
    /// registered: `pools`, `bundle` and `slots` are taken from this call,
    /// `started_at` stays the time of the first registration and
    /// `last_seen_at` becomes `now`. `slots` is at least 1. `bundle` is the
    /// runner's bundle label (ADR-021), `None` when it has none; an empty
    /// label is stored as `None`.
    pub fn register_worker(
        &mut self,
        worker_id: &str,
        pools: &[String],
        bundle: Option<&str>,
        slots: usize,
        now: UnixMillis,
    ) -> Result<WorkerRecord> {
        check_worker_id(worker_id)?;
        let bundle = bundle.filter(|b| !b.is_empty());
        let slots = u32::try_from(slots.max(1))
            .map_err(|_| StoreError::Invalid("worker slots are out of range".to_owned()))?;
        self.conn.execute(
            "INSERT INTO worker (worker_id, pools, bundle, slots, started_at, last_seen_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?5)
             ON CONFLICT (worker_id) DO UPDATE SET
                 pools = excluded.pools,
                 bundle = excluded.bundle,
                 slots = excluded.slots,
                 last_seen_at = excluded.last_seen_at",
            params![
                worker_id,
                pools_text(pools),
                bundle,
                i64::from(slots),
                now.0
            ],
        )?;
        Ok(self.conn.query_row(
            &format!("{WORKER_SELECT} WHERE worker_id = ?1"),
            params![worker_id],
            worker_from_row,
        )?)
    }

    /// Remove a worker's row. Returns whether there was one; a worker that
    /// never registered (a runner with `only_run`, or one that was draining
    /// from its first step) removes nothing.
    pub fn remove_worker(&mut self, worker_id: &str) -> Result<bool> {
        let n = self.conn.execute(
            "DELETE FROM worker WHERE worker_id = ?1",
            params![worker_id],
        )?;
        Ok(n > 0)
    }

    /// Every registered worker, ordered by worker ID, live or stale.
    pub fn workers(&self) -> Result<Vec<WorkerRecord>> {
        let mut stmt = self
            .conn
            .prepare(&format!("{WORKER_SELECT} ORDER BY worker_id"))?;
        let rows = stmt.query_map((), worker_from_row)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }
}
