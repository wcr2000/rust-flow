//! Store-facing operations: creating runs, recording results and the
//! periodic tick that reconciles leases, promotes retries, propagates
//! failures and aggregates run states.

use std::collections::{BTreeMap, HashMap};

use rustflow_core::{RunState, TaskState, UnixMillis, aggregate_run};
use rustflow_dag::{PipelineSpec, load_pipeline, plan};
use rustflow_storage::{
    AttemptRecord, CreatedRun, Finish, FinishOutcome, NewRun, NewTask, RunRecord, Store,
    StoreError, TaskTransition, Trigger,
};

use crate::error::{Result, SchedulerError};
use crate::policy::{AttemptEnd, TaskPolicy, decide};

/// A task state change made by [`tick`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskChange {
    /// Run ID.
    pub run_id: String,
    /// Task ID.
    pub task_id: String,
    /// Previous state.
    pub from: TaskState,
    /// New state.
    pub to: TaskState,
}

/// A run state change made by [`tick`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunChange {
    /// Run ID.
    pub run_id: String,
    /// Previous state.
    pub from: RunState,
    /// New state.
    pub to: RunState,
}

/// What one [`tick`] changed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TickReport {
    /// Attempts finished as `lost` because their lease expired.
    pub lost: Vec<i64>,
    /// Task state changes, in the order they were made.
    pub tasks: Vec<TaskChange>,
    /// Run state changes, in the order they were made.
    pub runs: Vec<RunChange>,
    /// Runs skipped because their snapshot could not be used.
    pub skipped_runs: Vec<(String, String)>,
}

/// Validate `pipeline` (schema and DAG) and create a run for it, with every
/// task `pending`. Reusing `run_key` returns the existing run (RF-003).
pub fn create_run_from_pipeline(
    store: &mut Store,
    pipeline: &str,
    run_key: &str,
    trigger: Trigger,
    interval: Option<(UnixMillis, UnixMillis)>,
    now: UnixMillis,
) -> Result<CreatedRun> {
    let spec = load_pipeline(pipeline).map_err(SchedulerError::Pipeline)?;
    plan(&spec).map_err(SchedulerError::Pipeline)?;
    let new = NewRun {
        workflow: spec.name.clone(),
        snapshot: pipeline.to_owned(),
        run_key: run_key.to_owned(),
        trigger,
        logical_start: interval.map(|(s, _)| s),
        logical_end: interval.map(|(_, e)| e),
        tasks: spec
            .tasks
            .iter()
            .map(|(id, t)| NewTask {
                task_id: id.as_str().to_owned(),
                max_attempts: TaskPolicy::from_spec(t).max_attempts,
            })
            .collect(),
    };
    Ok(store.create_run(&new, now)?)
}

/// Parsed snapshots, one per run, for the duration of one operation.
#[derive(Default)]
struct Specs(HashMap<String, PipelineSpec>);

impl Specs {
    fn get(&mut self, store: &Store, run_id: &str) -> Result<&PipelineSpec> {
        if !self.0.contains_key(run_id) {
            let text = store
                .snapshot(run_id)?
                .ok_or_else(|| SchedulerError::Snapshot {
                    run_id: run_id.to_owned(),
                    message: "no snapshot stored".to_owned(),
                })?;
            let spec = load_pipeline(&text).map_err(|d| SchedulerError::Snapshot {
                run_id: run_id.to_owned(),
                message: d.to_string(),
            })?;
            self.0.insert(run_id.to_owned(), spec);
        }
        self.0.get(run_id).ok_or_else(|| SchedulerError::Snapshot {
            run_id: run_id.to_owned(),
            message: "snapshot cache miss".to_owned(),
        })
    }
}

fn policy_for(store: &Store, specs: &mut Specs, attempt: &AttemptRecord) -> Result<TaskPolicy> {
    let spec = specs.get(store, &attempt.run_id)?;
    let task_spec =
        spec.tasks
            .get(attempt.task_id.as_str())
            .ok_or_else(|| SchedulerError::Snapshot {
                run_id: attempt.run_id.clone(),
                message: format!("task {} is not in the snapshot", attempt.task_id),
            })?;
    let mut policy = TaskPolicy::from_spec(task_spec);
    // The stored bound is authoritative (it is what claims enforce).
    if let Some(task) = store.task(&attempt.run_id, &attempt.task_id)? {
        policy.max_attempts = task.max_attempts;
    }
    Ok(policy)
}

fn record(
    store: &mut Store,
    specs: &mut Specs,
    attempt: &AttemptRecord,
    fence: i64,
    end: &AttemptEnd,
    now: UnixMillis,
) -> Result<(FinishOutcome, Finish)> {
    let policy = policy_for(store, specs, attempt)?;
    let finish = decide(
        end,
        attempt.number,
        &policy,
        &attempt.run_id,
        &attempt.task_id,
        now,
    );
    let outcome = store.finish_attempt(attempt.attempt_id, fence, &finish, now)?;
    Ok((outcome, finish))
}

/// Record how an attempt ended, deciding retry, failure or review by the
/// task's policy. Returns [`FinishOutcome::Stale`] (and changes nothing but
/// the event log) if the attempt is no longer current.
pub fn record_result(
    store: &mut Store,
    attempt_id: i64,
    fence: i64,
    end: &AttemptEnd,
    now: UnixMillis,
) -> Result<FinishOutcome> {
    let attempt = store
        .attempt(attempt_id)?
        .ok_or_else(|| StoreError::NotFound(format!("attempt {attempt_id}")))?;
    let mut specs = Specs::default();
    Ok(record(store, &mut specs, &attempt, fence, end, now)?.0)
}

/// `Some` if applied, `None` if another writer changed the row first.
fn skip_conflict<T>(r: std::result::Result<T, StoreError>) -> Result<Option<T>> {
    match r {
        Ok(v) => Ok(Some(v)),
        Err(StoreError::Conflict(_)) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

struct TaskMove<'a> {
    run_id: &'a str,
    task_id: &'a str,
    from: TaskState,
    to: TaskState,
    reason: &'a str,
}

fn move_task(
    store: &mut Store,
    report: &mut TickReport,
    m: &TaskMove<'_>,
    now: UnixMillis,
) -> Result<bool> {
    let applied = skip_conflict(store.transition_task(
        &TaskTransition {
            run_id: m.run_id,
            task_id: m.task_id,
            from: m.from,
            to: m.to,
            eligible_at: None,
            reason: m.reason,
        },
        now,
    ))?
    .is_some();
    if applied {
        report.tasks.push(TaskChange {
            run_id: m.run_id.to_owned(),
            task_id: m.task_id.to_owned(),
            from: m.from,
            to: m.to,
        });
    }
    Ok(applied)
}

/// One pass of the scheduler, at time `now` (the server's clock). Safe to
/// repeat; a second tick at the same time changes nothing.
pub fn tick(store: &mut Store, now: UnixMillis) -> Result<TickReport> {
    let mut report = TickReport::default();
    let mut specs = Specs::default();

    // 1. Leases that expired without a result.
    for attempt in store.running_attempts()? {
        if attempt.lease_expires_at >= now {
            continue;
        }
        let result = record(
            store,
            &mut specs,
            &attempt,
            attempt.fence,
            &AttemptEnd::LeaseExpired,
            now,
        );
        match result {
            Ok((FinishOutcome::Accepted, finish)) => {
                report.lost.push(attempt.attempt_id);
                report.tasks.push(TaskChange {
                    run_id: attempt.run_id.clone(),
                    task_id: attempt.task_id.clone(),
                    from: TaskState::Running,
                    to: finish.task_state,
                });
            }
            Ok((FinishOutcome::Stale, _)) | Err(SchedulerError::Store(StoreError::Conflict(_))) => {
            }
            Err(SchedulerError::Snapshot { run_id, message }) => {
                report.skipped_runs.push((run_id, message));
            }
            Err(e) => return Err(e),
        }
    }

    // 2. Every run that is not terminal.
    for run in store.open_runs()? {
        if report.skipped_runs.iter().any(|(id, _)| *id == run.run_id) {
            continue;
        }
        match tick_run(store, &mut specs, &mut report, &run, now) {
            Ok(()) => {}
            Err(SchedulerError::Snapshot { run_id, message }) => {
                report.skipped_runs.push((run_id, message));
            }
            Err(e) => return Err(e),
        }
    }
    Ok(report)
}

fn tick_run(
    store: &mut Store,
    specs: &mut Specs,
    report: &mut TickReport,
    run: &RunRecord,
    now: UnixMillis,
) -> Result<()> {
    let run_id = run.run_id.as_str();
    let deps: BTreeMap<String, Vec<String>> = specs
        .get(store, run_id)?
        .tasks
        .iter()
        .map(|(id, t)| {
            (
                id.as_str().to_owned(),
                t.depends_on.iter().map(|d| d.as_str().to_owned()).collect(),
            )
        })
        .collect();
    let mut states: BTreeMap<String, TaskState> = store
        .tasks(run_id)?
        .into_iter()
        .map(|t| (t.task_id, t.state))
        .collect();
    let eligible: BTreeMap<String, Option<UnixMillis>> = store
        .tasks(run_id)?
        .into_iter()
        .map(|t| (t.task_id, t.eligible_at))
        .collect();

    // 2.1 Cancellation of work that has not started.
    if run.cancel_requested {
        let waiting: Vec<(String, TaskState)> = states
            .iter()
            .filter(|(_, s)| {
                matches!(
                    s,
                    TaskState::Pending | TaskState::Ready | TaskState::RetryWait
                )
            })
            .map(|(id, s)| (id.clone(), *s))
            .collect();
        for (task_id, from) in waiting {
            let m = TaskMove {
                run_id,
                task_id: &task_id,
                from,
                to: TaskState::Canceled,
                reason: "run cancel requested",
            };
            if move_task(store, report, &m, now)? {
                states.insert(task_id, TaskState::Canceled);
            }
        }
    }

    // 2.2 Retries whose delay has passed.
    let due: Vec<String> = states
        .iter()
        .filter(|(id, s)| {
            **s == TaskState::RetryWait
                && eligible
                    .get(id.as_str())
                    .copied()
                    .flatten()
                    .is_none_or(|at| at <= now)
        })
        .map(|(id, _)| id.clone())
        .collect();
    for task_id in due {
        let m = TaskMove {
            run_id,
            task_id: &task_id,
            from: TaskState::RetryWait,
            to: TaskState::Ready,
            reason: "retry delay passed",
        };
        if move_task(store, report, &m, now)? {
            states.insert(task_id, TaskState::Ready);
        }
    }

    // 2.3 Pending tasks, by the all-success rule, until nothing changes.
    // Each pass resolves at least one task or stops, so this ends.
    loop {
        let mut changed = false;
        let pending: Vec<String> = states
            .iter()
            .filter(|(_, s)| **s == TaskState::Pending)
            .map(|(id, _)| id.clone())
            .collect();
        for task_id in pending {
            let Some(target) = resolve_pending(&task_id, &deps, &states) else {
                continue;
            };
            let reason = match target {
                TaskState::UpstreamFailed => "a dependency failed",
                TaskState::Canceled => "a dependency was canceled",
                _ => "all dependencies succeeded",
            };
            let m = TaskMove {
                run_id,
                task_id: &task_id,
                from: TaskState::Pending,
                to: target,
                reason,
            };
            if move_task(store, report, &m, now)? {
                states.insert(task_id, target);
                changed = true;
            } else if let Some(t) = store.task(run_id, &task_id)? {
                // Someone else moved it; continue from what is stored.
                states.insert(task_id, t.state);
            }
        }
        if !changed {
            break;
        }
    }

    // 2.4 Run state from task states.
    let all: Vec<TaskState> = states.values().copied().collect();
    let target = aggregate_run(&all);
    let Some(current) = store.run(run_id)?.map(|r| r.state) else {
        return Ok(());
    };
    let mut path: Vec<(RunState, RunState)> = Vec::new();
    if current != target {
        if current == RunState::Queued && target != RunState::Canceled {
            path.push((RunState::Queued, RunState::Running));
            if target != RunState::Running {
                path.push((RunState::Running, target));
            }
        } else if current.can_transition_to(target) {
            path.push((current, target));
        }
    }
    for (from, to) in path {
        if skip_conflict(store.transition_run(run_id, from, to, now))?.is_none() {
            break;
        }
        report.runs.push(RunChange {
            run_id: run_id.to_owned(),
            from,
            to,
        });
    }
    Ok(())
}

/// Where a pending task goes, or `None` to keep waiting.
fn resolve_pending(
    task_id: &str,
    deps: &BTreeMap<String, Vec<String>>,
    states: &BTreeMap<String, TaskState>,
) -> Option<TaskState> {
    let dep_states: Vec<TaskState> = deps
        .get(task_id)?
        .iter()
        .map(|d| states.get(d).copied())
        .collect::<Option<Vec<_>>>()?;
    if dep_states
        .iter()
        .any(|s| matches!(s, TaskState::Failed | TaskState::UpstreamFailed))
    {
        Some(TaskState::UpstreamFailed)
    } else if dep_states.contains(&TaskState::Canceled) {
        Some(TaskState::Canceled)
    } else if dep_states.iter().all(|s| *s == TaskState::Succeeded) {
        Some(TaskState::Ready)
    } else {
        None
    }
}
