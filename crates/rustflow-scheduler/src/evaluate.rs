//! Registering schedules, creating scheduled runs, pause/resume and manual
//! runs (RF-006). See `specs/RF-006-cron-and-manual-runs.md`.

use std::collections::HashMap;

use rustflow_core::{ParsedTimestamp, UnixMillis, days_from_civil, parse_timestamp, random_hex};
use rustflow_dag::cron::CronExpr;
use rustflow_dag::{load_pipeline, plan};
use rustflow_storage::{
    CreatedRun, MissedBatch, MissedReason, ScheduleDef, ScheduleRecord, Store, StoreError, Trigger,
};

use crate::error::{Result, SchedulerError};
use crate::schedule::{Schedule, schedule_run_key};
use crate::tick::{create_run_from_pipeline, new_run_from_pipeline};
use crate::tz::{LocalResult, TimeZone};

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
///
/// A new schedule starts at registration time, or at its `start_date`: with a
/// start date its cursor begins at the first fire time at or after it (RF-102).
/// With `run_immediately`, the run for the interval containing `now` is
/// created as well, unless it already exists.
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
    let cron_expr = CronExpr::parse(&cron).map_err(SchedulerError::Cron)?;
    let timezone = spec.timezone.clone().unwrap_or_else(|| "UTC".to_owned());
    let tz = TimeZone::load(&timezone).map_err(SchedulerError::Timezone)?;
    let schedule = Schedule::new(cron_expr, tz);
    let start_date = match &spec.start_date {
        Some(text) => Some(resolve_start_date(text, &schedule)?),
        None => None,
    };
    let first_logical = start_date.and_then(|sd| first_at_or_after(&schedule, sd));
    let record = store.upsert_schedule(
        &ScheduleDef {
            workflow: spec.name,
            snapshot: pipeline.to_owned(),
            project: spec.project,
            cron,
            timezone,
            catchup: spec.catchup,
            start_date,
            cursor: first_logical,
        },
        now,
    )?;
    if spec.run_immediately
        && !record.paused
        && let Some(latest) = schedule.prev_at_or_before(now)
        && match start_date {
            Some(_) => first_logical.is_some_and(|first| latest >= first),
            None => true,
        }
        && let Some(end) = schedule.next_after(latest)
    {
        // The interval the schedule is in at registration. The run key is the
        // one the schedule itself would use at interval end, so the later
        // evaluation sees it as existing.
        create_run_from_pipeline(
            store,
            pipeline,
            &schedule_run_key(end),
            Trigger::Schedule,
            Some((latest, end)),
            now,
        )?;
    }
    Ok(Some(record))
}

/// The first fire time at or after `t`, if one exists.
fn first_at_or_after(s: &Schedule, t: UnixMillis) -> Option<UnixMillis> {
    s.next_after(UnixMillis(t.0.saturating_sub(1)))
}

/// A pipeline's `start_date` as an instant: a timestamp with an offset is
/// taken as written; a bare date starts at midnight in the schedule's
/// timezone. A midnight that falls in a clock gap starts at the first instant
/// of that date; an ambiguous midnight takes the earlier occurrence.
fn resolve_start_date(text: &str, s: &Schedule) -> Result<UnixMillis> {
    resolve_local_text(text, s).ok_or_else(|| SchedulerError::InvalidStartDate(text.to_owned()))
}

/// A pipeline timestamp as an instant: a timestamp with an offset is taken
/// as written; a bare date starts at midnight in the schedule's timezone. A
/// midnight that falls in a clock gap starts at the first instant of that
/// date; an ambiguous midnight takes the earlier occurrence. `None` when
/// the text is not a timestamp or the date does not exist.
pub(crate) fn resolve_local_text(text: &str, s: &Schedule) -> Option<UnixMillis> {
    match parse_timestamp(text) {
        Some(ParsedTimestamp::Instant(t)) => Some(t),
        Some(ParsedTimestamp::Date { year, month, day }) => {
            let days = days_from_civil(year, month, day)?;
            let local = days.saturating_mul(86_400);
            match s.timezone().resolve_local_secs(local) {
                LocalResult::Single(t) | LocalResult::Ambiguous(t, _) => Some(t),
                LocalResult::Nonexistent => {
                    for add in (60..=4 * 3600).step_by(60) {
                        match s.timezone().resolve_local_secs(local.saturating_add(add)) {
                            LocalResult::Single(t) | LocalResult::Ambiguous(t, _) => {
                                return Some(t);
                            }
                            LocalResult::Nonexistent => {}
                        }
                    }
                    None
                }
            }
        }
        None => None,
    }
}

/// Create the runs that are due for every active schedule at `now`.
///
/// Safe to call repeatedly and from several processes: the runs for a
/// schedule and the move of its cursor happen in one transaction that first
/// checks the schedule is still active at the cursor this call read, so a
/// schedule handled elsewhere or paused meanwhile is left alone. A schedule
/// that fails is skipped and reported; a database failure stops the
/// evaluation.
pub fn evaluate_schedules(store: &mut Store, now: UnixMillis) -> Result<ScheduleReport> {
    let mut report = ScheduleReport::default();
    let mut zones = Zones::default();
    for record in store.schedules()? {
        if record.paused {
            continue;
        }
        if let Err(e) = evaluate_one(store, &record, now, &mut report, &mut zones) {
            if is_database_failure(&e) {
                return Err(e);
            }
            report
                .skipped
                .push((record.workflow.clone(), e.to_string()));
        }
    }
    Ok(report)
}

fn is_database_failure(e: &SchedulerError) -> bool {
    matches!(e, SchedulerError::Store(s) if s.is_database_failure())
}

/// Timezones loaded during one operation, by name.
#[derive(Default)]
struct Zones(HashMap<String, TimeZone>);

impl Zones {
    fn schedule_of(&mut self, record: &ScheduleRecord) -> Result<Schedule> {
        let cron = CronExpr::parse(&record.cron).map_err(SchedulerError::Cron)?;
        let tz = match self.0.get(&record.timezone) {
            Some(tz) => tz.clone(),
            None => {
                let tz = TimeZone::load(&record.timezone).map_err(SchedulerError::Timezone)?;
                self.0.insert(record.timezone.clone(), tz.clone());
                tz
            }
        };
        Ok(Schedule::new(cron, tz))
    }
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
                .prev_at_or_before(UnixMillis(before.0.saturating_sub(1)))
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
    zones: &mut Zones,
) -> Result<()> {
    let s = zones.schedule_of(record)?;
    let stored_cursor = record.cursor;
    // Intervals before a start date are not part of the schedule, even when
    // the stored cursor is earlier (for example after the start date moved).
    let cursor = match record.start_date {
        Some(sd) => match first_at_or_after(&s, sd) {
            Some(first) => stored_cursor.max(first),
            None => return Ok(()),
        },
        None => stored_cursor,
    };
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

    let base = new_run_from_pipeline(&record.snapshot, "", Trigger::Schedule, None)?;
    let mut runs = Vec::with_capacity(fires.len());
    let mut start = s
        .prev_at_or_before(UnixMillis(fires[0].0.saturating_sub(1)))
        .unwrap_or(cursor);
    for &fire in &fires {
        let mut run = base.clone();
        run.run_key = schedule_run_key(fire);
        run.logical_start = Some(start);
        run.logical_end = Some(fire);
        runs.push(run);
        start = fire;
    }
    let last = fires[fires.len() - 1];
    let Some(results) = store.create_scheduled_runs(
        &record.workflow,
        stored_cursor,
        &runs,
        last,
        missed.as_ref(),
        now,
    )?
    else {
        // Another evaluator handled this schedule, or it was paused, after
        // `record` was read. Nothing was created.
        return Ok(());
    };
    for (run, result) in runs.into_iter().zip(results) {
        if let CreatedRun::Created(run_id) = result {
            report.created.push(ScheduledRun {
                workflow: record.workflow.clone(),
                run_id,
                logical_start: run.logical_start.unwrap_or(cursor),
                logical_end: run.logical_end.unwrap_or(last),
            });
        }
    }
    if let Some(batch) = missed {
        report.missed.push(MissedReport {
            workflow: record.workflow.clone(),
            batch,
        });
    }
    Ok(())
}

/// Pause a schedule: runs due up to `now` are created first, as one
/// evaluation would, then no new scheduled runs start until it is resumed.
/// With catchup on, fire times still due beyond [`MAX_CATCHUP_RUNS`] are
/// recorded as missed with reason `catchup_limit`. A schedule that cannot be
/// evaluated (for example its timezone is no longer installed) is paused
/// without creating runs. Returns `false` if it was already paused. Manual
/// runs are still accepted.
pub fn pause_schedule(store: &mut Store, workflow: &str, now: UnixMillis) -> Result<bool> {
    let record = store
        .schedule(workflow)?
        .ok_or_else(|| StoreError::NotFound(format!("schedule `{workflow}`")))?;
    if record.paused {
        return Ok(false);
    }
    let mut zones = Zones::default();
    let mut ignored = ScheduleReport::default();
    match evaluate_one(store, &record, now, &mut ignored, &mut zones) {
        Ok(()) => record_catchup_leftover(store, workflow, now, &mut zones)?,
        Err(e) if is_database_failure(&e) => return Err(e),
        // Pausing is how an operator stops a broken schedule, so it must not
        // depend on the schedule being evaluable.
        Err(_) => {}
    }
    Ok(store.pause_schedule(workflow, now)?)
}

/// Before a pause with catchup on: record fire times due up to `now` that
/// one evaluation did not reach.
fn record_catchup_leftover(
    store: &mut Store,
    workflow: &str,
    now: UnixMillis,
    zones: &mut Zones,
) -> Result<()> {
    let Some(current) = store.schedule(workflow)? else {
        return Ok(());
    };
    if current.paused || !current.catchup {
        return Ok(());
    }
    let Ok(s) = zones.schedule_of(&current) else {
        return Ok(());
    };
    let Some(left) = missed_between(
        &s,
        current.cursor,
        UnixMillis(now.0.saturating_add(1)),
        MissedReason::CatchupLimit,
    ) else {
        return Ok(());
    };
    match store.advance_schedule(workflow, current.cursor, left.last, Some(&left), now) {
        Ok(()) | Err(StoreError::Conflict(_)) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// Resume a paused schedule. Fire times that fell while it was paused are
/// reported as missed (reason `paused`) and never run, even with catchup on;
/// the next run is for the first fire time after `now`. A schedule that
/// cannot be evaluated is resumed without a missed report.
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
    let missed = Zones::default().schedule_of(&record).ok().and_then(|s| {
        missed_between(
            &s,
            record.cursor,
            UnixMillis(now.0.saturating_add(1)),
            MissedReason::Paused,
        )
    });
    let new_cursor = now.max(record.cursor);
    if store.resume_schedule(workflow, record.cursor, new_cursor, missed.as_ref(), now)? {
        Ok(ResumeOutcome::Resumed(missed))
    } else {
        Ok(ResumeOutcome::NotPaused)
    }
}

/// Whether `token` may be used as a manual run key: 1 to [`MAX_TOKEN_LEN`]
/// characters of `[A-Za-z0-9._:-]`.
pub fn valid_token(token: &str) -> bool {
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

/// Parameters given for a manual run (RF-119).
#[derive(Debug, Clone, Copy)]
pub enum ParamInput<'a> {
    /// None given: every parameter takes its default.
    None,
    /// A JSON object (API).
    Json(&'a rustflow_core::Json),
    /// `name=value` pairs read by the declared type (command line).
    Text(&'a [(String, String)]),
}

/// Like [`create_manual_run`], with parameters checked against the
/// pipeline's declarations. The same token with different parameters is a
/// conflict.
pub fn create_manual_run_with_params(
    store: &mut Store,
    pipeline: &str,
    token: Option<&str>,
    params: ParamInput<'_>,
    now: UnixMillis,
) -> Result<CreatedRun> {
    let token = match token {
        Some(t) if valid_token(t) => t.to_owned(),
        Some(t) => return Err(SchedulerError::InvalidToken(t.chars().take(160).collect())),
        None => format!("auto-{}", random_hex(12)),
    };
    let new = crate::tick::new_run_from_pipeline(
        pipeline,
        &format!("manual:{token}"),
        Trigger::Manual,
        None,
    )?;
    let spec = rustflow_dag::load_pipeline(pipeline).map_err(SchedulerError::Pipeline)?;
    let stored = match params {
        ParamInput::None => Ok(None),
        ParamInput::Json(j) => crate::params_from_json(&spec, j),
        ParamInput::Text(pairs) => crate::params_from_text(&spec, pairs),
    }
    .map_err(SchedulerError::InvalidParams)?;
    Ok(store.create_run_with_params(&new, stored.as_deref(), now)?)
}
