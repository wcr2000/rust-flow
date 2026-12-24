//! Dataset-triggered runs (RF-121). See `specs/RF-121-dataset-triggers.md`.

use rustflow_core::UnixMillis;
use rustflow_dag::{DatasetMode, load_pipeline, plan};
use rustflow_storage::{ConsumeMode, ConsumerDef, ConsumerRecord, CreatedRun, Store, Trigger};

use crate::error::{Result, SchedulerError};
use crate::tick::new_run_from_pipeline;

/// A run created by [`evaluate_datasets`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatasetRun {
    /// Pipeline name.
    pub workflow: String,
    /// The new run.
    pub run_id: String,
    /// Highest dataset event ID the run was started for.
    pub through_event: i64,
}

/// What one [`evaluate_datasets`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DatasetReport {
    /// Runs created, by pipeline name.
    pub created: Vec<DatasetRun>,
    /// Pipelines that could not be handled this time, with the reason.
    pub skipped: Vec<(String, String)>,
}

/// The run key of a dataset-triggered run started for events up to and
/// including `through_event`.
pub fn dataset_run_key(through_event: i64) -> String {
    format!("dataset:{through_event}")
}

/// Validate `pipeline` and register its dataset trigger, or remove it if
/// the pipeline has none (returning `None`). Registering again keeps the
/// cursor and the paused flag; a new trigger only reacts to events recorded
/// from now on.
pub fn register_dataset_trigger(
    store: &mut Store,
    pipeline: &str,
    now: UnixMillis,
) -> Result<Option<ConsumerRecord>> {
    let spec = load_pipeline(pipeline).map_err(SchedulerError::Pipeline)?;
    plan(&spec).map_err(SchedulerError::Pipeline)?;
    let Some(trigger) = spec.trigger else {
        store.delete_consumer(&spec.name)?;
        return Ok(None);
    };
    let record = store.upsert_consumer(
        &ConsumerDef {
            workflow: spec.name,
            snapshot: pipeline.to_owned(),
            project: spec.project,
            datasets: trigger.datasets,
            mode: match trigger.mode {
                DatasetMode::All => ConsumeMode::All,
                DatasetMode::Any => ConsumeMode::Any,
            },
        },
        now,
    )?;
    Ok(Some(record))
}

/// Create a run for every active dataset trigger whose condition is met:
/// with `all`, every listed dataset has an event after the trigger's cursor;
/// with `any`, at least one has. Events that arrived together are used by
/// one run, and each event starts at most one run per pipeline.
///
/// Safe to call repeatedly and from several processes: creating the run and
/// moving the cursor happen in one transaction that first checks the cursor
/// is still the one this call read.
pub fn evaluate_datasets(store: &mut Store, now: UnixMillis) -> Result<DatasetReport> {
    evaluate_datasets_in(store, now, |_| true)
}

/// Like [`evaluate_datasets`], only for the pipelines `include` accepts
/// (`serve` passes the pipelines it has loaded).
pub fn evaluate_datasets_in(
    store: &mut Store,
    now: UnixMillis,
    include: impl Fn(&str) -> bool,
) -> Result<DatasetReport> {
    let mut report = DatasetReport::default();
    for record in store.consumers()? {
        if record.paused || !include(&record.workflow) {
            continue;
        }
        match evaluate_one(store, &record, now) {
            Ok(Some(run)) => report.created.push(run),
            Ok(None) => {}
            Err(SchedulerError::Store(e)) if e.is_database_failure() => return Err(e.into()),
            Err(e) => report
                .skipped
                .push((record.workflow.clone(), e.to_string())),
        }
    }
    Ok(report)
}

fn evaluate_one(
    store: &mut Store,
    record: &ConsumerRecord,
    now: UnixMillis,
) -> Result<Option<DatasetRun>> {
    let updates = store.dataset_updates(&record.datasets, record.cursor)?;
    let ready = match record.mode {
        ConsumeMode::All => updates.len() == record.datasets.len(),
        ConsumeMode::Any => !updates.is_empty(),
    };
    let Some(through) = updates.iter().map(|u| u.last_event).max().filter(|_| ready) else {
        return Ok(None);
    };
    let run = new_run_from_pipeline(
        &record.snapshot,
        &dataset_run_key(through),
        Trigger::Dataset,
        None,
    )?;
    match store.create_dataset_run(record.cursor, &run, through, now)? {
        Some(CreatedRun::Created(run_id)) => Ok(Some(DatasetRun {
            workflow: record.workflow.clone(),
            run_id,
            through_event: through,
        })),
        // Another evaluator moved the cursor, the trigger was paused, or the
        // run already existed: nothing new.
        Some(CreatedRun::Existing(_)) | None => Ok(None),
    }
}

/// Pause a pipeline's dataset trigger. Returns `false` if it was already
/// paused. Events recorded while paused are kept.
pub fn pause_dataset_trigger(store: &mut Store, workflow: &str, now: UnixMillis) -> Result<bool> {
    Ok(store.set_consumer_paused(workflow, true, now)?)
}

/// Resume a paused dataset trigger. Events recorded while it was paused
/// count: if they meet its condition, the next evaluation starts one run for
/// all of them. Returns `false` if it was not paused.
pub fn resume_dataset_trigger(store: &mut Store, workflow: &str, now: UnixMillis) -> Result<bool> {
    Ok(store.set_consumer_paused(workflow, false, now)?)
}
