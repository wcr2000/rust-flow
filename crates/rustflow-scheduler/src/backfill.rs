//! Explicit backfill of scheduled intervals (RF-102 part 2).
//!
//! An operator names a workflow with a registered schedule and a closed
//! range of past fire times; the plan is the same one live evaluation would
//! have made for those intervals (stored cron, timezone, snapshot and
//! `start_date`), created oldest first in one transaction and bounded by
//! `max_runs`. See `specs/RF-102-backfill-and-intervals.md` and
//! `docs/adr/ADR-010-explicit-backfill.md`.

use rustflow_core::UnixMillis;
use rustflow_dag::cron::CronExpr;
use rustflow_storage::{CreatedRun, NewRun, Store, StoreError, Trigger};

use crate::error::{Result, SchedulerError};
use crate::evaluate::resolve_local_text;
use crate::schedule::{Schedule, schedule_run_key};
use crate::tick::new_run_from_pipeline;
use crate::tz::TimeZone;

/// Most runs one backfill request creates when `max_runs` is not given.
pub const MAX_BACKFILL_RUNS: u32 = 100;

/// Remaining fire times are counted up to this many for `truncated`.
pub const MAX_BACKFILL_TRUNCATED: u64 = 100_000;

/// An operator's explicit backfill request (RF-102).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillRequest {
    /// Pipeline name; it must have a registered schedule.
    pub workflow: String,
    /// First fire time of the closed range: a date or RFC 3339 timestamp.
    pub from: String,
    /// Last fire time of the closed range: a date or RFC 3339 timestamp.
    pub to: String,
    /// Most runs to create (1 to [`MAX_BACKFILL_RUNS`]); `None` means the maximum.
    pub max_runs: Option<u32>,
    /// Report the plan without writing anything.
    pub dry_run: bool,
}

/// One run of a backfill report: created, or (in a dry run) that would be.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillRun {
    /// New run's ID; `None` in a dry run.
    pub run_id: Option<String>,
    /// Run key: `schedule:<logical_end RFC 3339>`.
    pub run_key: String,
    /// Start of the data interval.
    pub logical_start: UnixMillis,
    /// End of the data interval (the fire time).
    pub logical_end: UnixMillis,
}

/// What [`backfill_schedule`] did or would do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillReport {
    /// Pipeline name.
    pub workflow: String,
    /// Resolved first instant of the range.
    pub from: UnixMillis,
    /// Resolved last instant of the range.
    pub to: UnixMillis,
    /// Whether nothing was written.
    pub dry_run: bool,
    /// The limit that was applied.
    pub max_runs: u32,
    /// Runs created (dry run: that would be created), oldest first.
    pub created: Vec<BackfillRun>,
    /// Fire times whose interval or run key already had a run.
    pub existing: u64,
    /// Fire times whose interval starts before `start_date`.
    pub skipped: u64,
    /// Eligible fire times left for a later request once the limit was reached.
    pub truncated: u64,
    /// Counting `truncated` stopped at its limit: there are at least that many.
    pub truncated_at_least: bool,
}

/// Plan and (unless `dry_run`) create the runs of one explicit backfill.
///
/// Reads the registered schedule's cron expression, timezone, snapshot and
/// `start_date`; never creates a run for an interval that starts before
/// `start_date` or ends after `now`; counts a fire time whose run key or
/// logical key is taken as `existing`; creates at most `max_runs` runs in one
/// transaction, oldest first, and moves the cursor forward to the newest
/// handled fire time. A run key held by a run with another trigger is a
/// conflict and nothing is created.
pub fn backfill_schedule(
    store: &mut Store,
    req: &BackfillRequest,
    now: UnixMillis,
) -> Result<BackfillReport> {
    let max_runs = req.max_runs.unwrap_or(MAX_BACKFILL_RUNS);
    if max_runs == 0 || max_runs > MAX_BACKFILL_RUNS {
        return Err(SchedulerError::InvalidBackfill(format!(
            "max_runs must be from 1 to {MAX_BACKFILL_RUNS}, not {max_runs}"
        )));
    }
    let workflow = req.workflow.as_str();
    let record = store
        .schedule(workflow)?
        .ok_or_else(|| StoreError::NotFound(format!("schedule `{workflow}`")))?;
    let cron = CronExpr::parse(&record.cron).map_err(SchedulerError::Cron)?;
    let tz = TimeZone::load(&record.timezone).map_err(SchedulerError::Timezone)?;
    let s = Schedule::new(cron, tz);
    let from = resolve_local_text(&req.from, &s).ok_or_else(|| {
        SchedulerError::InvalidBackfill(format!(
            "`from` {:?} is not a date or RFC 3339 timestamp",
            req.from
        ))
    })?;
    let to = resolve_local_text(&req.to, &s).ok_or_else(|| {
        SchedulerError::InvalidBackfill(format!(
            "`to` {:?} is not a date or RFC 3339 timestamp",
            req.to
        ))
    })?;
    if from > to {
        return Err(SchedulerError::InvalidBackfill(format!(
            "`from` {} is after `to` {}",
            from.to_rfc3339(),
            to.to_rfc3339()
        )));
    }
    if to > now {
        return Err(SchedulerError::InvalidBackfill(format!(
            "the range ends at {}, after now ({})",
            to.to_rfc3339(),
            now.to_rfc3339()
        )));
    }
    let base = new_run_from_pipeline(&record.snapshot, "", Trigger::Schedule, None)?;
    let limit = max_runs as usize;
    let mut planned: Vec<NewRun> = Vec::new();
    let mut entries: Vec<BackfillRun> = Vec::new();
    let mut existing: u64 = 0;
    let mut skipped: u64 = 0;
    let mut truncated: u64 = 0;
    let mut truncated_at_least = false;
    let mut last_handled: Option<UnixMillis> = None;
    let mut next = s.next_after(UnixMillis(from.0.saturating_sub(1)));
    while let Some(t) = next {
        if t > to {
            break;
        }
        if planned.len() >= limit {
            // The limit is reached. Eligibility only turns from false to
            // true along the range, so every remaining fire time is
            // eligible; count them (bounded) for the report.
            let mut count = 0u64;
            let mut cur = Some(t);
            while let Some(u) = cur {
                if u > to {
                    break;
                }
                if count == MAX_BACKFILL_TRUNCATED {
                    truncated_at_least = true;
                    break;
                }
                count += 1;
                cur = s.next_after(u);
            }
            truncated = count;
            break;
        }
        let logical_start = s
            .prev_at_or_before(UnixMillis(t.0.saturating_sub(1)))
            .or(record.start_date)
            .unwrap_or(record.created_at);
        if record.start_date.is_some_and(|sd| logical_start < sd) {
            skipped += 1;
            next = s.next_after(t);
            continue;
        }
        let run_key = schedule_run_key(t);
        let taken = match store.run_by_key(workflow, &run_key)? {
            Some(run) if run.trigger != Trigger::Schedule => {
                return Err(StoreError::Conflict(format!(
                    "run key `{run_key}` of workflow `{workflow}` is already used by run {} with trigger {}",
                    run.run_id,
                    run.trigger.as_str()
                ))
                .into());
            }
            Some(_) => true,
            None => store
                .run_by_logical_start(workflow, logical_start)?
                .is_some(),
        };
        if taken {
            existing += 1;
        } else {
            let mut run = base.clone();
            run.run_key = run_key.clone();
            run.logical_start = Some(logical_start);
            run.logical_end = Some(t);
            planned.push(run);
            entries.push(BackfillRun {
                run_id: None,
                run_key,
                logical_start,
                logical_end: t,
            });
        }
        last_handled = Some(t);
        next = s.next_after(t);
    }
    if let Some(last) = last_handled {
        if !req.dry_run {
            let new_cursor = record.cursor.max(last);
            let results = store.create_backfill_runs(workflow, &planned, new_cursor, now)?;
            let mut created = Vec::with_capacity(entries.len());
            for (entry, result) in entries.into_iter().zip(results) {
                match result {
                    CreatedRun::Created(run_id) => created.push(BackfillRun {
                        run_id: Some(run_id),
                        ..entry
                    }),
                    CreatedRun::Existing(_) => existing += 1,
                }
            }
            entries = created;
        }
    }
    Ok(BackfillReport {
        workflow: record.workflow,
        from,
        to,
        dry_run: req.dry_run,
        max_runs,
        created: entries,
        existing,
        skipped,
        truncated,
        truncated_at_least,
    })
}
