//! Store-facing operations: creating runs, recording results and the
//! periodic tick that reconciles leases, promotes retries, propagates
//! failures and aggregates run states.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use rustflow_core::{Json, RunState, TaskState, UnixMillis, aggregate_run};
use rustflow_dag::{
    HOOK_ON_FAILURE, HOOK_ON_FINISH, HOOK_ON_SUCCESS, PipelineSpec, TriggerRule, load_pipeline,
    plan,
};
use rustflow_storage::{
    Admission, AttemptRecord, CreatedRun, Expansion, Finish, FinishOutcome, NewRun, NewTask,
    RunRecord, Store, StoreError, TaskTransition, Trigger, WaitReason, base_task_id, copy_index,
};

use crate::error::{Result, SchedulerError};
use crate::policy::{
    AttemptEnd, DEFAULT_RETRY_DELAY, SensorPolicy, TaskPolicy, attempt_bound, decide, decide_sensor,
};
use crate::rules::{self, resolve_rule};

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
    /// Runs that could not be processed this tick, once each, with the reason.
    pub skipped_runs: Vec<(String, String)>,
    /// Queued runs that were not admitted this tick (RF-115), with why.
    pub waiting: Vec<(String, WaitReason)>,
    /// Runs whose run timeout fired this tick (RF-003, ADR-027), in the
    /// order they were made.
    pub timed_out: Vec<String>,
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
    let new = new_run_from_pipeline(pipeline, run_key, trigger, interval)?;
    Ok(store.create_run(&new, now)?)
}

/// Validate `pipeline` and describe the run to create from it.
pub(crate) fn new_run_from_pipeline(
    pipeline: &str,
    run_key: &str,
    trigger: Trigger,
    interval: Option<(UnixMillis, UnixMillis)>,
) -> Result<NewRun> {
    let spec = load_pipeline(pipeline).map_err(SchedulerError::Pipeline)?;
    plan(&spec).map_err(SchedulerError::Pipeline)?;
    Ok(NewRun {
        workflow: spec.name.clone(),
        snapshot: pipeline.to_owned(),
        project: spec.project.clone(),
        run_key: run_key.to_owned(),
        trigger,
        logical_start: interval.map(|(s, _)| s),
        logical_end: interval.map(|(_, e)| e),
        tasks: spec
            .tasks
            .iter()
            .map(|(id, t)| NewTask {
                task_id: id.as_str().to_owned(),
                max_attempts: attempt_bound(t),
            })
            .collect(),
    })
}

/// Parsed snapshots, one per run, for the duration of one operation.
/// Failures are cached too, so a broken snapshot is read once.
#[derive(Default)]
struct Specs(HashMap<String, std::result::Result<PipelineSpec, String>>);

impl Specs {
    fn get(&mut self, store: &Store, run_id: &str) -> Result<&PipelineSpec> {
        if !self.0.contains_key(run_id) {
            let parsed = match store.snapshot(run_id) {
                Ok(Some(text)) => load_pipeline(&text).map_err(|d| d.to_string()),
                Ok(None) => Err("no snapshot stored".to_owned()),
                Err(e) if e.is_database_failure() => return Err(e.into()),
                Err(e) => Err(e.to_string()),
            };
            self.0.insert(run_id.to_owned(), parsed);
        }
        match self.0.get(run_id) {
            Some(Ok(spec)) => Ok(spec),
            Some(Err(message)) => Err(SchedulerError::Snapshot {
                run_id: run_id.to_owned(),
                message: message.clone(),
            }),
            None => Err(SchedulerError::Snapshot {
                run_id: run_id.to_owned(),
                message: "snapshot cache miss".to_owned(),
            }),
        }
    }
}

/// How a task's results are decided: an ordinary task retries on its
/// `max_attempts` and delay (RF-005); a sensor polls on its interval until
/// its wait bound (RF-104).
enum TaskMode {
    Retry(TaskPolicy),
    Sensor(SensorPolicy),
}

/// The task's mode from the run's snapshot. For an ordinary task the stored
/// `max_attempts` (what claims enforce) replaces the spec's. If the snapshot
/// cannot be used, falls back to the stored bound, the default delay and
/// non-idempotent, so a result is never dropped.
fn policy_for(store: &Store, specs: &mut Specs, attempt: &AttemptRecord) -> Result<TaskMode> {
    let fallback = TaskPolicy {
        max_attempts: 1,
        retry_delay: DEFAULT_RETRY_DELAY,
        idempotent: false,
    };
    let policy = match specs.get(store, &attempt.run_id) {
        Ok(spec) => {
            let task = spec.tasks.get(base_task_id(&attempt.task_id));
            if let Some(sensor) = task.and_then(SensorPolicy::from_spec) {
                return Ok(TaskMode::Sensor(sensor));
            }
            // A hook row (`@on_success`, `@on_failure`, `@on_finish`) has no
            // task of its own in the DAG; its policy comes from the hook
            // (ADR-032).
            match task {
                Some(t) => TaskPolicy::from_spec(t),
                None => spec
                    .hook(&attempt.task_id)
                    .map_or_else(|| fallback, TaskPolicy::from_hook),
            }
        }
        Err(SchedulerError::Snapshot { .. }) => fallback,
        Err(e) => return Err(e),
    };
    let mut policy = policy;
    if let Some(record) = store.task(&attempt.run_id, &attempt.task_id)? {
        policy.max_attempts = record.max_attempts;
    }
    Ok(TaskMode::Retry(policy))
}

fn record(
    store: &mut Store,
    specs: &mut Specs,
    attempt: &AttemptRecord,
    fence: i64,
    end: &AttemptEnd,
    output: Option<&str>,
    now: UnixMillis,
) -> Result<(FinishOutcome, Finish)> {
    let expiry = *end == AttemptEnd::LeaseExpired;
    let mode = policy_for(store, specs, attempt)?;
    let finish = match mode {
        TaskMode::Retry(policy) => decide(
            end,
            attempt.number,
            &policy,
            &attempt.run_id,
            &attempt.task_id,
            now,
        ),
        TaskMode::Sensor(sensor) => {
            // The wait bound is counted from the task's first poke, read
            // from the attempt history so it survives a restart or another
            // worker (RF-104).
            let first = store
                .first_attempt_start(&attempt.run_id, &attempt.task_id)?
                .unwrap_or(attempt.started_at);
            decide_sensor(end, &sensor, Some(first), now)
        }
    };
    let outcome = if expiry {
        store.expire_attempt(attempt.attempt_id, fence, &finish, now)?
    } else {
        // Datasets the task produces (RF-121); none if the snapshot cannot
        // be read, so a result is never dropped.
        let produces: Vec<String> = match specs.get(store, &attempt.run_id) {
            Ok(spec) => spec
                .tasks
                .get(base_task_id(&attempt.task_id))
                .map(|t| t.produces.clone())
                .unwrap_or_default(),
            Err(SchedulerError::Snapshot { .. }) => Vec::new(),
            Err(e) => return Err(e),
        };
        store.finish_attempt_producing(
            attempt.attempt_id,
            fence,
            &finish,
            output,
            &produces,
            now,
        )?
    };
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
    record_result_with_output(store, attempt_id, fence, end, None, now)
}

/// Like [`record_result`], storing `output` (validated JSON text) with the
/// result if the task succeeds (RF-111).
pub fn record_result_with_output(
    store: &mut Store,
    attempt_id: i64,
    fence: i64,
    end: &AttemptEnd,
    output: Option<&str>,
    now: UnixMillis,
) -> Result<FinishOutcome> {
    let attempt = store
        .attempt(attempt_id)?
        .ok_or_else(|| StoreError::NotFound(format!("attempt {attempt_id}")))?;
    let mut specs = Specs::default();
    Ok(record(store, &mut specs, &attempt, fence, end, output, now)?.0)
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
/// repeat; a second tick at the same time changes nothing. Only a database
/// failure stops it; a run that cannot be processed is listed in
/// [`TickReport::skipped_runs`] and the others go on.
pub fn tick(store: &mut Store, now: UnixMillis) -> Result<TickReport> {
    tick_scoped(store, now, None)
}

/// Like [`tick`], but admit (RF-115) only the queued run `admit_only`, if
/// given. Other queued runs are left for a runner that executes them; a
/// runner limited to one run (`rustflow run`) uses this so it never starts
/// a run it will not execute.
pub fn tick_scoped(
    store: &mut Store,
    now: UnixMillis,
    admit_only: Option<&str>,
) -> Result<TickReport> {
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
            None,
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
            // A result or heartbeat won the race; nothing to do.
            Ok((FinishOutcome::Stale, _)) => {}
            Err(e) => skip_run(&mut report, &attempt.run_id, e)?,
        }
    }

    // 2. Every run that is not terminal.
    for run in store.open_runs()? {
        if report.skipped_runs.iter().any(|(id, _)| *id == run.run_id) {
            continue;
        }
        if let Err(e) = tick_run(store, &mut specs, &mut report, &run, now, admit_only) {
            skip_run(&mut report, &run.run_id, e)?;
        }
    }

    // 3. Hooks of runs that already ended (RF-112, ADR-032): an `@on_finish`
    // waiting for its outcome hook starts once that hook has ended, and a
    // hook retry starts when its delay has passed. A hook never changes the
    // run's state, which is final.
    for run in store.open_hook_runs()? {
        if report.skipped_runs.iter().any(|(id, _)| *id == run.run_id) {
            continue;
        }
        if let Err(e) = tick_hooks(store, &mut report, &run, now) {
            skip_run(&mut report, &run.run_id, e)?;
        }
    }
    Ok(report)
}

/// Record a per-run failure in the report, or pass on a database failure.
fn skip_run(report: &mut TickReport, run_id: &str, e: SchedulerError) -> Result<()> {
    if let SchedulerError::Store(s) = &e
        && s.is_database_failure()
    {
        return Err(e);
    }
    let message = match e {
        SchedulerError::Snapshot { message, .. } => message,
        other => other.to_string(),
    };
    if !report.skipped_runs.iter().any(|(id, _)| id == run_id) {
        report.skipped_runs.push((run_id.to_owned(), message));
    }
    Ok(())
}

fn tick_run(
    store: &mut Store,
    specs: &mut Specs,
    report: &mut TickReport,
    run: &RunRecord,
    now: UnixMillis,
    admit_only: Option<&str>,
) -> Result<()> {
    let run_id = run.run_id.as_str();
    let max_active_runs = specs.get(store, run_id)?.max_active_runs;
    let run_timeout_seconds = specs.get(store, run_id)?.run_timeout_seconds;
    let deps: BTreeMap<String, (TriggerRule, Vec<String>)> = specs
        .get(store, run_id)?
        .tasks
        .iter()
        .map(|(id, t)| {
            (
                id.as_str().to_owned(),
                (
                    t.trigger_rule,
                    t.depends_on.iter().map(|d| d.as_str().to_owned()).collect(),
                ),
            )
        })
        .collect();
    let allowed_to_fail: Vec<String> = specs
        .get(store, run_id)?
        .tasks
        .iter()
        .filter(|(_, t)| t.allow_failure)
        .map(|(id, _)| id.as_str().to_owned())
        .collect();
    let sensor_tasks: BTreeSet<String> = specs
        .get(store, run_id)?
        .tasks
        .iter()
        .filter(|(_, t)| t.sensor.is_some())
        .map(|(id, _)| id.as_str().to_owned())
        .collect();
    let records = store.tasks(run_id)?;
    let eligible: BTreeMap<String, Option<UnixMillis>> = records
        .iter()
        .map(|t| (t.task_id.clone(), t.eligible_at))
        .collect();
    let mut states: BTreeMap<String, TaskState> =
        records.into_iter().map(|t| (t.task_id, t.state)).collect();

    // 2.1 Cancellation of work that has not started.
    let mut cancel_requested = run.cancel_requested;
    if run.state == RunState::Running
        && !cancel_requested
        && let (Some(limit), Some(started)) = (run_timeout_seconds, run.started_at)
        && i128::from(now.0) - i128::from(started.0) >= i128::from(limit) * 1000
    {
        let detail = format!("run timeout {limit}s exceeded");
        if store.request_timeout(run_id, now, &detail)? {
            cancel_requested = true;
            report.timed_out.push(run_id.to_owned());
        }
    }
    if cancel_requested {
        let waiting: Vec<(String, TaskState)> = states
            .iter()
            .filter(|(_, s)| {
                matches!(
                    s,
                    TaskState::Pending
                        | TaskState::Ready
                        | TaskState::RetryWait
                        | TaskState::NeedsReview
                        | TaskState::Mapped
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

    // 2.1b Admission (RF-115): a queued run starts only within its
    // pipeline's `max_active_runs`; until then its tasks stay pending.
    if run.state == RunState::Queued && !cancel_requested {
        if admit_only.is_some_and(|only| only != run_id) {
            return Ok(());
        }
        match store.admit_run(run_id, max_active_runs, now)? {
            Admission::Admitted => report.runs.push(RunChange {
                run_id: run_id.to_owned(),
                from: RunState::Queued,
                to: RunState::Running,
            }),
            Admission::Waiting(reason) => {
                report.waiting.push((run_id.to_owned(), reason));
                return Ok(());
            }
            // Canceled after this tick read the run: the next tick cancels
            // its tasks (2.1). Its tasks must not be made ready now.
            Admission::CancelRequested => return Ok(()),
            Admission::NotQueued => {}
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
        let reason = if sensor_tasks.contains(&task_id) {
            "sensor poke interval passed"
        } else {
            "retry delay passed"
        };
        let m = TaskMove {
            run_id,
            task_id: &task_id,
            from: TaskState::RetryWait,
            to: TaskState::Ready,
            reason,
        };
        if move_task(store, report, &m, now)? {
            states.insert(task_id, TaskState::Ready);
        }
    }

    // 2.3 Pending tasks, by their trigger rules (RF-112), and mapped tasks
    // whose copies have all ended (RF-117), until nothing changes. Each
    // pass resolves at least one task or stops, so this ends.
    let maps: BTreeMap<String, (rustflow_dag::MapSpec, u32)> = specs
        .get(store, run_id)?
        .tasks
        .iter()
        .filter_map(|(id, t)| {
            t.map
                .clone()
                .map(|m| (id.as_str().to_owned(), (m, attempt_bound(t))))
        })
        .collect();
    loop {
        let mut changed = false;
        let mapped: Vec<String> = states
            .iter()
            .filter(|(_, s)| **s == TaskState::Mapped)
            .map(|(id, _)| id.clone())
            .collect();
        for task_id in mapped {
            let copies: Vec<TaskState> = states
                .iter()
                .filter(|(id, _)| *id != &task_id && base_task_id(id) == task_id)
                .map(|(_, s)| *s)
                .collect();
            // No copies seen means this tick's view predates the expansion.
            if copies.is_empty() || !copies.iter().all(|s| s.is_terminal()) {
                continue;
            }
            let (target, reason) = if copies
                .iter()
                .any(|s| matches!(s, TaskState::Failed | TaskState::UpstreamFailed))
            {
                (TaskState::Failed, "a mapped copy failed")
            } else if copies.contains(&TaskState::Canceled) {
                (TaskState::Canceled, "a mapped copy was canceled")
            } else {
                (TaskState::Succeeded, "every mapped copy succeeded")
            };
            let m = TaskMove {
                run_id,
                task_id: &task_id,
                from: TaskState::Mapped,
                to: target,
                reason,
            };
            if move_task(store, report, &m, now)? {
                states.insert(task_id, target);
                changed = true;
            }
        }
        let pending: Vec<String> = states
            .iter()
            .filter(|(_, s)| **s == TaskState::Pending)
            .map(|(id, _)| id.clone())
            .collect();
        for task_id in pending {
            let Some((rule, target)) = resolve_pending(&task_id, &deps, &states) else {
                continue;
            };
            if target == TaskState::Ready
                && let Some((map, max_attempts)) = maps.get(&task_id)
            {
                // A mapped task expands instead of becoming ready. If the
                // task it maps over did not succeed (its rule let it run
                // anyway), there is no list: skip it, or mark it
                // upstream_failed if that task failed.
                let over_state = states.get(map.over.as_str()).copied();
                let list = match over_state {
                    Some(TaskState::Succeeded) => map_list(store, run_id, map)?,
                    _ => Ok(0),
                };
                let expansion = match (&list, over_state) {
                    (_, Some(TaskState::Failed | TaskState::UpstreamFailed)) => {
                        Expansion::UpstreamFailed
                    }
                    (Ok(0), _) => Expansion::Empty,
                    (Ok(n), _) => Expansion::Copies(*n),
                    (Err(why), _) => Expansion::Fail(why),
                };
                match store.expand_task(run_id, &task_id, expansion, *max_attempts, now) {
                    Ok(()) => {
                        let to = match expansion {
                            Expansion::Copies(n) => {
                                for i in 0..n {
                                    states.insert(
                                        rustflow_storage::copy_task_id(&task_id, i),
                                        TaskState::Ready,
                                    );
                                }
                                TaskState::Mapped
                            }
                            Expansion::Empty => TaskState::Skipped,
                            Expansion::UpstreamFailed => TaskState::UpstreamFailed,
                            Expansion::Fail(_) => TaskState::Failed,
                        };
                        report.tasks.push(TaskChange {
                            run_id: run_id.to_owned(),
                            task_id: task_id.clone(),
                            from: TaskState::Pending,
                            to,
                        });
                        states.insert(task_id, to);
                        changed = true;
                    }
                    Err(StoreError::Conflict(_)) => {
                        // Someone else expanded it: take every row as
                        // stored, its copies included.
                        for t in store.tasks(run_id)? {
                            states.insert(t.task_id, t.state);
                        }
                    }
                    Err(e) => return Err(e.into()),
                }
                continue;
            }
            let reason = rules::reason(rule, target);
            let m = TaskMove {
                run_id,
                task_id: &task_id,
                from: TaskState::Pending,
                to: target,
                reason: &reason,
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

    // 2.4 Run state from task states. A failed task marked
    // `allow_failure` counts as succeeded (RF-112).
    let all: Vec<TaskState> = states
        .iter()
        .map(|(id, s)| {
            if *s == TaskState::Failed && allowed_to_fail.iter().any(|a| a == base_task_id(id)) {
                TaskState::Succeeded
            } else {
                *s
            }
        })
        .collect();
    let mut target = aggregate_run(&all);
    if target == RunState::Canceled && store.timed_out(run_id)? {
        // A run whose timeout fired ends `failed`, not `canceled`
        // (RF-003, ADR-027).
        target = RunState::Failed;
    }
    let Some(current) = store.run(run_id)?.map(|r| r.state) else {
        return Ok(());
    };
    let mut path: Vec<(RunState, RunState)> = Vec::new();
    // A queued run leaves `queued` only by admission (2.1b) or to
    // `canceled`; never by aggregation, which would skip the limit.
    if current != target
        && current.can_transition_to(target)
        && (current != RunState::Queued || target == RunState::Canceled)
    {
        path.push((current, target));
    }
    let mut reached: Option<RunState> = None;
    for (from, to) in path {
        if skip_conflict(store.transition_run(run_id, from, to, now))?.is_none() {
            break;
        }
        report.runs.push(RunChange {
            run_id: run_id.to_owned(),
            from,
            to,
        });
        reached = Some(to);
    }
    // The run's outcome is final now; the hooks it fires are recorded after
    // it, under reserved IDs, and never change it (RF-112, ADR-032).
    if let Some(outcome) = reached
        && outcome.is_terminal()
    {
        fire_hooks(store, specs, run_id, outcome, now)?;
    }
    Ok(())
}

/// Record the hooks a run that just ended fires (RF-112, ADR-032): the
/// outcome hook (`on_success` for a `succeeded` run, `on_failure` for a
/// `failed` one) as `ready`, and `on_finish` as `ready` — or `pending` while
/// an outcome hook is declared, so it starts only after that hook's last
/// attempt ends. A `canceled` run fires nothing. The run keeps its state.
fn fire_hooks(
    store: &mut Store,
    specs: &mut Specs,
    run_id: &str,
    outcome: RunState,
    now: UnixMillis,
) -> Result<()> {
    if !matches!(outcome, RunState::Succeeded | RunState::Failed) {
        // A `canceled` run fires neither hook.
        return Ok(());
    }
    let (outcome_hook, on_finish) = {
        let spec = specs.get(store, run_id)?;
        let outcome_hook = match outcome {
            RunState::Succeeded => spec
                .on_success
                .as_ref()
                .map(|h| (HOOK_ON_SUCCESS, h.max_attempts.unwrap_or(1).max(1))),
            RunState::Failed => spec
                .on_failure
                .as_ref()
                .map(|h| (HOOK_ON_FAILURE, h.max_attempts.unwrap_or(1).max(1))),
            _ => None,
        };
        (
            outcome_hook,
            spec.on_finish
                .as_ref()
                .map(|h| h.max_attempts.unwrap_or(1).max(1)),
        )
    };
    if let Some((task_id, max_attempts)) = outcome_hook {
        store.fire_hook(run_id, task_id, TaskState::Ready, max_attempts, now)?;
    }
    if let Some(max_attempts) = on_finish {
        let state = if outcome_hook.is_some() {
            TaskState::Pending
        } else {
            TaskState::Ready
        };
        store.fire_hook(run_id, HOOK_ON_FINISH, state, max_attempts, now)?;
    }
    Ok(())
}

/// One pass over the hooks of a run that has ended (RF-112, ADR-032): start
/// a waiting `@on_finish` once the outcome hook has ended, and start a hook
/// whose retry delay has passed. Nothing else moves: a hook that ended
/// `failed`, `needs_review` or `canceled` stays as it is and the run with it.
fn tick_hooks(
    store: &mut Store,
    report: &mut TickReport,
    run: &RunRecord,
    now: UnixMillis,
) -> Result<()> {
    let run_id = run.run_id.as_str();
    let rows = store.tasks(run_id)?;
    // `needs_review` is not terminal, but the hook has no attempt left, so it
    // does not hold up `@on_finish`.
    let ended = |s: TaskState| s.is_terminal() || s == TaskState::NeedsReview;
    let outcome_ended = rows
        .iter()
        .filter(|t| t.task_id == HOOK_ON_SUCCESS || t.task_id == HOOK_ON_FAILURE)
        .all(|t| ended(t.state));
    for t in &rows {
        if !rustflow_dag::is_hook_task_id(&t.task_id) {
            continue;
        }
        let (to, reason) = match t.state {
            TaskState::Pending if t.task_id == HOOK_ON_FINISH && outcome_ended => {
                (TaskState::Ready, "the outcome hook ended")
            }
            TaskState::RetryWait if t.eligible_at.is_none_or(|at| at <= now) => {
                (TaskState::Ready, "retry delay passed")
            }
            _ => continue,
        };
        let m = TaskMove {
            run_id,
            task_id: &t.task_id,
            from: t.state,
            to,
            reason,
        };
        move_task(store, report, &m, now)?;
    }
    Ok(())
}

/// The output value a task presents to the tasks that read it (RF-117): a
/// normal task's stored output, or for a mapped task the list of its copies'
/// outputs in index order, null where a copy reported none. This is the same
/// list `${output.TASK}` gives a downstream task, so a mapped task can be
/// mapped over like any listing task (ADR-018).
pub(crate) enum OutputValue {
    /// The task has no output and no copies.
    Missing,
    /// Its stored output is not readable JSON.
    Unreadable,
    /// The value downstream tasks see.
    Value(Json),
}

pub(crate) fn effective_output(store: &Store, run_id: &str, task_id: &str) -> Result<OutputValue> {
    if let Some(out) = store.output(run_id, task_id)? {
        return Ok(match Json::parse(&out.value) {
            Ok(value) => OutputValue::Value(value),
            Err(_) => OutputValue::Unreadable,
        });
    }
    let n = store
        .tasks(run_id)?
        .iter()
        .filter(|t| base_task_id(&t.task_id) == task_id && copy_index(&t.task_id).is_some())
        .count();
    if n == 0 {
        return Ok(OutputValue::Missing);
    }
    let mut list = vec![Json::Null; n];
    for o in store.outputs(run_id)? {
        if base_task_id(&o.task_id) == task_id
            && let Some(i) = copy_index(&o.task_id)
            && let Some(slot) = usize::try_from(i).ok().and_then(|i| list.get_mut(i))
        {
            *slot = Json::parse(&o.value).unwrap_or(Json::Null);
        }
    }
    Ok(OutputValue::Value(Json::Array(list)))
}

/// The number of copies a mapped task gets: the length of the list in its
/// upstream task's output, or why there is none.
fn map_list(
    store: &Store,
    run_id: &str,
    map: &rustflow_dag::MapSpec,
) -> Result<std::result::Result<u32, String>> {
    let over = map.over.as_str();
    let value = match effective_output(store, run_id, over)? {
        OutputValue::Missing => {
            return Ok(Err(format!("`{over}` has no output to map over")));
        }
        OutputValue::Unreadable => {
            return Ok(Err(format!("the output of `{over}` is not readable")));
        }
        OutputValue::Value(value) => value,
    };
    let at = if map.path.is_empty() {
        "the output".to_owned()
    } else {
        format!("`{}` in the output", map.path)
    };
    let Some(found) = value.at_path(&map.path) else {
        return Ok(Err(format!("{at} of `{over}` does not exist")));
    };
    let Json::Array(items) = found else {
        return Ok(Err(format!(
            "{at} of `{over}` is {}, not a list",
            found.type_name()
        )));
    };
    match u32::try_from(items.len()) {
        Ok(n) if n <= map.max_copies => Ok(Ok(n)),
        _ => Ok(Err(format!(
            "{at} of `{over}` has {} elements, more than max_copies {}",
            items.len(),
            map.max_copies
        ))),
    }
}

/// Where a pending task goes by its trigger rule, or `None` to keep waiting.
fn resolve_pending(
    task_id: &str,
    deps: &BTreeMap<String, (TriggerRule, Vec<String>)>,
    states: &BTreeMap<String, TaskState>,
) -> Option<(TriggerRule, TaskState)> {
    let (rule, upstream) = deps.get(task_id)?;
    let dep_states: Vec<TaskState> = upstream
        .iter()
        .map(|d| states.get(d).copied())
        .collect::<Option<Vec<_>>>()?;
    resolve_rule(*rule, &dep_states).map(|target| (*rule, target))
}
