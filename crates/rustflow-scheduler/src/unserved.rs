//! Ready tasks whose pool and bundle no live worker serves (RF-113, ADR-024).
//!
//! A task stays `ready` while no worker serves both its pool and its bundle
//! (ADR-020); the worker registry (ADR-016, ADR-021) says what is up. This
//! reads the two together: every ready task of an open run is matched
//! against the registry rows that are not stale at `now`.

use rustflow_core::{LiveWorker, TaskState, UnixMillis, UnservedRequirement};
use rustflow_dag::load_pipeline;
use rustflow_storage::{Store, base_task_id};

use crate::Result;

/// Ready tasks in open runs that no live worker serves at `now`, counted
/// per pool and bundle, ordered by pool and then bundle with no bundle
/// first (ADR-024).
///
/// A worker row older than the staleness limit is not live and serves
/// nothing. A mapped copy (`task[0]`) needs what its base task needs. A run
/// whose stored snapshot does not load is skipped; `tick` reports it.
pub fn unserved_requirements(store: &Store, now: UnixMillis) -> Result<Vec<UnservedRequirement>> {
    let workers = store.workers()?;
    let live: Vec<LiveWorker<'_>> = workers
        .iter()
        .filter(|w| !w.is_stale(now))
        .map(|w| LiveWorker {
            pools: &w.pools,
            bundle: w.bundle.as_deref(),
        })
        .collect();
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
            ready.push((task_spec.pool().to_owned(), spec.bundle.clone()));
        }
    }
    Ok(rustflow_core::unserved_requirements(
        ready
            .iter()
            .map(|(pool, bundle)| (pool.as_str(), bundle.as_deref())),
        &live,
    ))
}
