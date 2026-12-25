//! Ready tasks whose pool and bundle no live worker serves (RF-113, ADR-024),
//! and the per-pool scaling signals derived from the same walk (RF-202,
//! ADR-036).
//!
//! A task stays `ready` while no worker serves both its pool and its bundle
//! (ADR-020); the worker registry (ADR-016, ADR-021) says what is up. This
//! reads the two together: every ready task of an open run is matched
//! against the registry rows that are not stale at `now`.

use std::collections::BTreeMap;

use rustflow_core::{LiveWorker, TaskState, UnixMillis, UnservedRequirement};
use rustflow_dag::load_pipeline;
use rustflow_storage::{Store, base_task_id};

use crate::Result;

/// Pool sizing signals for `GET /metrics` (RF-202, ADR-036): ready tasks
/// and worker slots per pool, and the unserved rows of ADR-024.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScalingSignals {
    /// Ready tasks in open runs by the pool their task spec names; a pool
    /// with no ready task has no entry.
    pub ready: BTreeMap<String, u64>,
    /// Sum of `slots` over live workers that serve the pool; a worker with
    /// no pool allow-list counts under `""`.
    pub slots: BTreeMap<String, u64>,
    /// Ready tasks no live worker serves (ADR-024).
    pub unserved: Vec<UnservedRequirement>,
}

/// Ready tasks in open runs that no live worker serves at `now`, counted
/// per pool and bundle, ordered by pool and then bundle with no bundle
/// first (ADR-024).
///
/// A worker row older than the staleness limit is not live and serves
/// nothing. A mapped copy (`task[0]`) needs what its base task needs. A run
/// whose stored snapshot does not load is skipped; `tick` reports it.
pub fn unserved_requirements(store: &Store, now: UnixMillis) -> Result<Vec<UnservedRequirement>> {
    Ok(scaling_signals(store, now)?.unserved)
}

/// The pool sizing signals at `now` (RF-202, ADR-036). One pass reads the
/// worker registry, the open runs and their snapshots, so the three series
/// of `GET /metrics` and `GET /api/v1/workers/unserved` agree.
///
/// A stale worker counts no slots and serves nothing. A mapped copy
/// (`task[0]`) counts under its base task's pool. A run whose stored
/// snapshot does not load is skipped by all three. A worker that repeats a
/// pool in its allow-list is counted for that pool once.
pub fn scaling_signals(store: &Store, now: UnixMillis) -> Result<ScalingSignals> {
    let workers = store.workers()?;
    let mut slots: BTreeMap<String, u64> = BTreeMap::new();
    let mut live: Vec<LiveWorker<'_>> = Vec::with_capacity(workers.len());
    for w in &workers {
        if w.is_stale(now) {
            continue;
        }
        if w.pools.is_empty() {
            *slots.entry(String::new()).or_insert(0) += u64::from(w.slots);
        } else {
            let mut counted: Vec<&str> = Vec::with_capacity(w.pools.len());
            for pool in &w.pools {
                if counted.contains(&pool.as_str()) {
                    continue;
                }
                counted.push(pool.as_str());
                *slots.entry(pool.clone()).or_insert(0) += u64::from(w.slots);
            }
        }
        live.push(LiveWorker {
            pools: &w.pools,
            bundle: w.bundle.as_deref(),
        });
    }
    let mut ready_counts: BTreeMap<String, u64> = BTreeMap::new();
    let mut ready: Vec<(String, Option<String>)> = Vec::new();
    for run in store.open_runs()? {
        let Some(snapshot) = store.snapshot(&run.run_id)? else {
            continue;
        };
        let Ok(spec) = load_pipeline(&snapshot) else {
            continue;
        };
        for task in store.tasks(&run.run_id)? {
            if task.state != TaskState::Ready {
                continue;
            }
            let Some(task_spec) = spec.tasks.get(base_task_id(&task.task_id)) else {
                continue;
            };
            let pool = task_spec.pool().to_owned();
            *ready_counts.entry(pool.clone()).or_insert(0) += 1;
            ready.push((pool, spec.bundle.clone()));
        }
    }
    let unserved = rustflow_core::unserved_requirements(
        ready
            .iter()
            .map(|(pool, bundle)| (pool.as_str(), bundle.as_deref())),
        &live,
    );
    Ok(ScalingSignals {
        ready: ready_counts,
        slots,
        unserved,
    })
}
