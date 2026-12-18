//! Registering schedules, creating scheduled runs, pause/resume and manual
//! runs (RF-006). See `specs/RF-006-cron-and-manual-runs.md`.

use rustflow_core::{UnixMillis, random_hex};
use rustflow_dag::cron::CronExpr;
use rustflow_dag::{load_pipeline, plan};
use rustflow_storage::{
    CreatedRun, MissedBatch, MissedReason, ScheduleDef, ScheduleRecord, Store, StoreError, Trigger,
};

use crate::error::{Result, SchedulerError};
use crate::schedule::{Schedule, schedule_run_key};
use crate::tick::create_run_from_pipeline;
use crate::tz::TimeZone;

/// Most runs one schedule gets per evaluation when catching up.
pub const MAX_CATCHUP_RUNS: usize = 100;
/// Missed fire times are counted up to this many per batch.
pub const MAX_MISSED_COUNT: u64 = 100_000;
/// Longest manual-run token.
pub const MAX_TOKEN_LEN: usize = 128;

/// A scheduled run created by [`evaluate_schedules`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduledRun {
    /// Pipeline name.
    pub workflow: String,
    /// The new run.
    pub run_id: String,
    /// Start of the run's logical interval (the previous fire time).
    pub logical_start: UnixMillis,
    /// End of the logical interval (the fire time).
    pub logical_end: UnixMillis,
}

/// Fire times of one schedule that got no run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissedReport {
    /// Pipeline name.
    pub workflow: String,
    /// What was missed.
    pub batch: MissedBatch,
}

/// What one [`evaluate_schedules`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScheduleReport {
    /// Runs created, per schedule oldest first.
    pub created: Vec<ScheduledRun>,
    /// Missed fire times, one entry per schedule that missed some.
    pub missed: Vec<MissedReport>,
    /// Schedules that could not be handled this time, with the reason.
    pub skipped: Vec<(String, String)>,
}

/// Result of [`resume_schedule`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResumeOutcome {
    /// The schedule was not paused; nothing changed.
    NotPaused,
    /// The schedule was resumed. Fire times that fell while it was paused,
    /// if any, are reported and never run.
    Resumed(Option<MissedBatch>),
}

/// Validate `pipeline` and register its schedule, or remove the schedule if
/// the pipeline has none (returning `None`). The timezone must exist.
/// Registering again keeps the cursor and the paused flag.
pub fn register_schedule(
    store: &mut Store,
    pipeline: &str,
    now: UnixMillis,
) -> Result<Option<ScheduleRecord>> {
    let spec = load_pipeline(pipeline).map_err(SchedulerError::Pipeline)?;
    plan(&spec).map_err(SchedulerError::Pipeline)?;
    let Some(cron) = spec.schedule.clone() else {
        store.delete_schedule(&spec.name)?;
        return Ok(None);
    };
    CronExpr::parse(&cron).map_err(SchedulerError::Cron)?;
    let timezone = spec.timezone.clone().unwrap_or_else(|| "UTC".to_owned());
    TimeZone::load(&timezone).map_err(SchedulerError::Timezone)?;
    let record = store.upsert_schedule(
        &ScheduleDef {
            workflow: spec.name,
            snapshot: pipeline.to_owned(),
            cron,
            timezone,
            catchup: spec.catchup,
        },
        now,
    )?;
    Ok(Some(record))
}

/// Create the runs that are due for every active schedule at `now`.
///
/// Safe to call repeatedly and from several processes: runs are found by
/// their key before the cursor moves, and the cursor moves with a
/// compare-and-set. A schedule that fails is skipped and reported; a database
/// failure stops the evaluation.
pub fn evaluate_schedules(store: &mut Store, now: UnixMillis) -> Result<ScheduleReport> {
    let mut report = ScheduleReport::default();
    for record in store.schedules()? {
        if record.paused {
            continue;
        }
        if let Err(e) = evaluate_one(store, &record, now, &mut report) {
            if let SchedulerError::Store(s) = &e
                && s.is_database_failure()
            {
                return Err(e);
            }
            report
                .skipped
                .push((record.workflow.clone(), e.to_string()));
        }
    }
    Ok(report)
}

fn schedule_of(record: &ScheduleRecord) -> Result<Schedule> {
    let cron = CronExpr::parse(&record.cron).map_err(SchedulerError::Cron)?;
    let tz = TimeZone::load(&record.timezone).map_err(SchedulerError::Timezone)?;
    Ok(Schedule::new(cron, tz))
}

/// Fire times in `(after, before)`, counted up to [`MAX_MISSED_COUNT`].
fn missed_between(
    s: &Schedule,
    after: UnixMillis,
    before: UnixMillis,
    reason: MissedReason,
) -> Option<MissedBatch> {
    let first = s.next_after(after).filter(|&f| f < before)?;
    let mut count = 1u64;
    let mut last = first;
    let mut at_least = false;
    while let Some(next) = s.next_after(last).filter(|&f| f < before) {
        if count == MAX_MISSED_COUNT {
            at_least = true;
            // Report the true last missed time even when counting stops.
            last = s
                .prev_at_or_before(UnixMillis(before.0 - 1))
                .unwrap_or(next);
            break;
        }
        count += 1;
        last = next;
    }
    Some(MissedBatch {
        count,
        at_least,
        first,
        last,
        reason,
    })
}

fn evaluate_one(
    store: &mut Store,
    record: &ScheduleRecord,
    now: UnixMillis,
    report: &mut ScheduleReport,
) -> Result<()> {
    let s = schedule_of(record)?;
    let cursor = record.cursor;
    let Some(first_due) = s.next_after(cursor).filter(|&f| f <= now) else {
        return Ok(());
    };
    // Fire times to run, oldest first, and what was missed.
    let (fires, missed) = if record.catchup {
        let mut fires = vec![first_due];
        while fires.len() < MAX_CATCHUP_RUNS {
            match fires.last().and_then(|&f| s.next_after(f)) {
                Some(next) if next <= now => fires.push(next),
                _ => break,
            }
        }
        (fires, None)
    } else {
        let latest = s.prev_at_or_before(now).unwrap_or(first_due);
        let missed = missed_between(&s, cursor, latest, MissedReason::CatchupOff);
        (vec![latest], missed)
    };

    let mut start = s
        .prev_at_or_before(UnixMillis(fires[0].0 - 1))
        .unwrap_or(cursor);
    for &fire in &fires {
        let key = schedule_run_key(fire);
        match create_run_from_pipeline(
            store,
            &record.snapshot,
            &key,
            Trigger::Schedule,
            Some((start, fire)),
            now,
        ) {
            Ok(CreatedRun::Created(run_id)) => report.created.push(ScheduledRun {
                workflow: record.workflow.clone(),
                run_id,
                logical_start: start,
                logical_end: fire,
            }),
            Ok(CreatedRun::Existing(_)) => {}
            // The key is taken by a run made from another version of the
            // pipeline (or before the cron changed): that run is the run for
            // this fire time.
            Err(SchedulerError::Store(StoreError::Conflict(_)))
                if store.run_by_key(&record.workflow, &key)?.is_some() => {}
            Err(e) => return Err(e),
        }
        start = fire;
    }
    let last = fires[fires.len() - 1];
    store.advance_schedule(&record.workflow, cursor, last, missed.as_ref(), now)?;
    if let Some(batch) = missed {
        report.missed.push(MissedReport {
            workflow: record.workflow.clone(),
            batch,
        });
    }
    Ok(())
}

/// Pause a schedule: runs due up to `now` are created first, then no new
/// scheduled runs start until it is resumed. Returns `false` if it was
/// already paused. Manual runs are still accepted.
pub fn pause_schedule(store: &mut Store, workflow: &str, now: UnixMillis) -> Result<bool> {
    let record = store
        .schedule(workflow)?
        .ok_or_else(|| StoreError::NotFound(format!("schedule `{workflow}`")))?;
    if record.paused {
        return Ok(false);
    }
    let mut ignored = ScheduleReport::default();
    match evaluate_one(store, &record, now, &mut ignored) {
        // Another evaluator moved the cursor or paused it meanwhile: fine.
        Ok(()) | Err(SchedulerError::Store(StoreError::Conflict(_))) => {}
        Err(e) => return Err(e),
    }
    Ok(store.pause_schedule(workflow, now)?)
}

/// Resume a paused schedule. Fire times that fell while it was paused are
/// reported as missed (reason `paused`) and never run, even with catchup on;
/// the next run is for the first fire time after `now`.
pub fn resume_schedule(
    store: &mut Store,
    workflow: &str,
    now: UnixMillis,
) -> Result<ResumeOutcome> {
    let record = store
        .schedule(workflow)?
        .ok_or_else(|| StoreError::NotFound(format!("schedule `{workflow}`")))?;
    if !record.paused {
        return Ok(ResumeOutcome::NotPaused);
    }
    let s = schedule_of(&record)?;
    let missed = missed_between(
        &s,
        record.cursor,
        UnixMillis(now.0 + 1),
        MissedReason::Paused,
    );
    let new_cursor = now.max(record.cursor);
    if store.resume_schedule(workflow, record.cursor, new_cursor, missed.as_ref(), now)? {
        Ok(ResumeOutcome::Resumed(missed))
    } else {
        Ok(ResumeOutcome::NotPaused)
    }
}

fn valid_token(token: &str) -> bool {
    !token.is_empty()
        && token.len() <= MAX_TOKEN_LEN
        && token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
}

/// Create a manual run with run key `manual:<token>`. The same token with the
/// same pipeline returns the existing run; with another pipeline it is a
/// conflict. Without a token a unique one is generated.
pub fn create_manual_run(
    store: &mut Store,
    pipeline: &str,
    token: Option<&str>,
    now: UnixMillis,
) -> Result<CreatedRun> {
    let token = match token {
        Some(t) if valid_token(t) => t.to_owned(),
        Some(t) => return Err(SchedulerError::InvalidToken(t.chars().take(160).collect())),
        None => format!("auto-{}", random_hex(12)),
    };
    create_run_from_pipeline(
        store,
        pipeline,
        &format!("manual:{token}"),
        Trigger::Manual,
        None,
        now,
    )
}
