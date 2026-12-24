//! Schedule state (RF-006): one row per scheduled workflow, holding the
//! pipeline version, the cursor (last fire time handled), the paused flag and
//! the missed-interval report. Every change that must not race is a
//! compare-and-set inside a `BEGIN IMMEDIATE` transaction.

use crate::db::{Conn, DbError, OptionalExtension, Row, TransactionBehavior, params};
use rustflow_core::UnixMillis;

use crate::{CreatedRun, NewRun, Result, Store, StoreError, Trigger, create_run_in, version_for};

/// Why scheduled intervals were not run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MissedReason {
    /// Catchup is off, so only the latest due interval ran.
    CatchupOff,
    /// Catchup is on, but the schedule was paused while more intervals were
    /// due than one evaluation creates.
    CatchupLimit,
    /// The schedule was paused.
    Paused,
}

impl MissedReason {
    /// Stable name as stored.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CatchupOff => "catchup_off",
            Self::CatchupLimit => "catchup_limit",
            Self::Paused => "paused",
        }
    }

    /// Parse a stored name.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "catchup_off" => Some(Self::CatchupOff),
            "catchup_limit" => Some(Self::CatchupLimit),
            "paused" => Some(Self::Paused),
            _ => None,
        }
    }
}

/// A batch of fire times that got no run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MissedBatch {
    /// How many fire times were missed (at least 1).
    pub count: u64,
    /// Counting stopped at a limit: at least `count` were missed.
    pub at_least: bool,
    /// The first missed fire time.
    pub first: UnixMillis,
    /// The last missed fire time.
    pub last: UnixMillis,
    /// Why they were missed.
    pub reason: MissedReason,
}

/// What to register for a workflow's schedule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleDef {
    /// Pipeline name.
    pub workflow: String,
    /// Exact pipeline text scheduled runs are created from.
    pub snapshot: String,
    /// Project label of the pipeline (RF-105 part 8, ADR-035); `default`
    /// when the pipeline sets none.
    pub project: String,
    /// Cron expression.
    pub cron: String,
    /// IANA timezone name.
    pub timezone: String,
    /// Whether every missed interval is run.
    pub catchup: bool,
    /// Earliest instant an interval may start at (RF-102); `None` means the
    /// schedule starts at registration.
    pub start_date: Option<UnixMillis>,
    /// Cursor of a new schedule; `None` is the registration time. Ignored
    /// when the schedule already exists.
    pub cursor: Option<UnixMillis>,
}

/// A stored schedule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleRecord {
    /// Pipeline name.
    pub workflow: String,
    /// Pipeline version scheduled runs are created from.
    pub version_id: i64,
    /// That version's pipeline text.
    pub snapshot: String,
    /// Cron expression.
    pub cron: String,
    /// IANA timezone name.
    pub timezone: String,
    /// Whether every missed interval is run.
    pub catchup: bool,
    /// Whether new scheduled runs are stopped.
    pub paused: bool,
    /// The last fire time handled (or the registration time).
    pub cursor: UnixMillis,
    /// Total fire times missed since registration (saturating).
    pub missed_total: u64,
    /// The most recent missed batch, if any.
    pub last_missed: Option<MissedBatch>,
    /// When the schedule was first registered.
    pub created_at: UnixMillis,
    /// When the schedule last changed.
    pub updated_at: UnixMillis,
    /// Earliest instant an interval may start at (RF-102); `None` means at
    /// registration.
    pub start_date: Option<UnixMillis>,
}

const SCHEDULE_SELECT: &str = "SELECT s.workflow, s.version_id, v.snapshot, s.cron, s.timezone,
        s.catchup, s.paused, s.cursor, s.missed_total, s.missed_count, s.missed_at_least,
        s.missed_first, s.missed_last, s.missed_reason, s.created_at, s.updated_at, s.start_date
     FROM schedule s JOIN workflow_version v ON v.version_id = s.version_id";

fn schedule_from_row(r: &Row<'_>) -> crate::db::Result<ScheduleRecord> {
    let count: Option<i64> = r.get(9)?;
    let reason: Option<String> = r.get(13)?;
    let last_missed = match (count, reason) {
        (Some(count), Some(reason)) => Some(MissedBatch {
            count: u64::try_from(count).unwrap_or(0),
            at_least: r.get::<_, Option<bool>>(10)?.unwrap_or(false),
            first: UnixMillis(r.get::<_, Option<i64>>(11)?.unwrap_or(0)),
            last: UnixMillis(r.get::<_, Option<i64>>(12)?.unwrap_or(0)),
            reason: MissedReason::parse(&reason).ok_or_else(|| {
                DbError::Conversion(format!("column 13: unknown missed reason `{reason}`"))
            })?,
        }),
        _ => None,
    };
    Ok(ScheduleRecord {
        workflow: r.get(0)?,
        version_id: r.get(1)?,
        snapshot: r.get(2)?,
        cron: r.get(3)?,
        timezone: r.get(4)?,
        catchup: r.get(5)?,
        paused: r.get(6)?,
        cursor: UnixMillis(r.get(7)?),
        missed_total: u64::try_from(r.get::<_, i64>(8)?).unwrap_or(0),
        last_missed,
        created_at: UnixMillis(r.get(14)?),
        updated_at: UnixMillis(r.get(15)?),
        start_date: r.get::<_, Option<i64>>(16)?.map(UnixMillis),
    })
}

/// SQL fragment that records a missed batch: parameters ?4 to ?9 are
/// [`missed_params`]. The total stops at `i64::MAX` instead of
/// overflowing.
const RECORD_MISSED: &str = "missed_total = CASE
         WHEN missed_total > 9223372036854775807 - ?4 THEN 9223372036854775807
         ELSE missed_total + ?4 END,
     missed_count = ?5, missed_at_least = ?6, missed_first = ?7, missed_last = ?8,
     missed_reason = ?9";

fn missed_params(b: &MissedBatch) -> (i64, i64, bool, i64, i64, &'static str) {
    let count = i64::try_from(b.count).unwrap_or(i64::MAX);
    (
        count,
        count,
        b.at_least,
        b.first.0,
        b.last.0,
        b.reason.as_str(),
    )
}

impl Store {
    /// Register or update a workflow's schedule. A new schedule's cursor is
    /// `now`; an existing schedule keeps its cursor, paused flag and missed
    /// report.
    pub fn upsert_schedule(
        &mut self,
        def: &ScheduleDef,
        now: UnixMillis,
    ) -> Result<ScheduleRecord> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version_id = version_for(&tx, &def.workflow, &def.snapshot, &def.project, now)?;
        tx.execute(
            "INSERT INTO schedule (workflow, version_id, cron, timezone, catchup, paused, cursor,
                                   start_date, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5,
                     COALESCE((SELECT paused FROM dataset_consumer WHERE workflow = ?1), 0),
                     ?6, ?7, ?8, ?8)
             ON CONFLICT (workflow) DO UPDATE SET
                 version_id = excluded.version_id, cron = excluded.cron,
                 timezone = excluded.timezone, catchup = excluded.catchup,
                 start_date = excluded.start_date,
                 updated_at = excluded.updated_at",
            params![
                def.workflow,
                version_id,
                def.cron,
                def.timezone,
                def.catchup,
                def.cursor.unwrap_or(now).0,
                def.start_date.map(|t| t.0),
                now.0
            ],
        )?;
        let record = tx.query_row(
            &format!("{SCHEDULE_SELECT} WHERE s.workflow = ?1"),
            [&def.workflow],
            schedule_from_row,
        )?;
        tx.commit()?;
        Ok(record)
    }

    /// Remove a workflow's schedule. Returns whether one existed. Runs
    /// already created are not touched.
    pub fn delete_schedule(&mut self, workflow: &str) -> Result<bool> {
        Ok(self
            .conn
            .execute("DELETE FROM schedule WHERE workflow = ?1", [workflow])?
            > 0)
    }

    /// A workflow's schedule.
    pub fn schedule(&self, workflow: &str) -> Result<Option<ScheduleRecord>> {
        Ok(self
            .conn
            .query_row(
                &format!("{SCHEDULE_SELECT} WHERE s.workflow = ?1"),
                [workflow],
                schedule_from_row,
            )
            .optional()?)
    }

    /// All schedules, by workflow name.
    pub fn schedules(&self) -> Result<Vec<ScheduleRecord>> {
        let mut stmt = self
            .conn
            .prepare(&format!("{SCHEDULE_SELECT} ORDER BY s.workflow"))?;
        let rows = stmt.query_map((), schedule_from_row)?;
        Ok(rows.collect::<crate::db::Result<Vec<_>>>()?)
    }

    /// Pause a schedule. Returns `false` if it was already paused.
    pub fn pause_schedule(&mut self, workflow: &str, now: UnixMillis) -> Result<bool> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed = tx.execute(
            "UPDATE schedule SET paused = 1, updated_at = ?2 WHERE workflow = ?1 AND paused = 0",
            params![workflow, now.0],
        )?;
        if changed == 0 {
            exists(&tx, workflow)?;
        }
        tx.commit()?;
        Ok(changed > 0)
    }

    /// Resume a paused schedule, moving its cursor from `expected_cursor` to
    /// `new_cursor` and recording the fire times missed while paused.
    /// Returns `false` if it was not paused; [`StoreError::Conflict`] if the
    /// cursor is no longer `expected_cursor`.
    pub fn resume_schedule(
        &mut self,
        workflow: &str,
        expected_cursor: UnixMillis,
        new_cursor: UnixMillis,
        missed: Option<&MissedBatch>,
        now: UnixMillis,
    ) -> Result<bool> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let paused: Option<(bool, i64)> = tx
            .query_row(
                "SELECT paused, cursor FROM schedule WHERE workflow = ?1",
                [workflow],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        match paused {
            None => return Err(not_found(workflow)),
            Some((false, _)) => return Ok(false),
            Some((true, cursor)) if cursor != expected_cursor.0 => {
                return Err(StoreError::Conflict(format!(
                    "schedule `{workflow}` moved on (cursor is {})",
                    UnixMillis(cursor)
                )));
            }
            Some(_) => {}
        }
        move_cursor(&tx, workflow, new_cursor, missed, now, "paused = 0,")?;
        tx.commit()?;
        Ok(true)
    }

    /// Move an active schedule's cursor from `expected_cursor` to
    /// `new_cursor`, recording a missed batch if given. Fails with
    /// [`StoreError::Conflict`] if the cursor is no longer `expected_cursor`,
    /// the schedule is paused or `new_cursor` is earlier.
    pub fn advance_schedule(
        &mut self,
        workflow: &str,
        expected_cursor: UnixMillis,
        new_cursor: UnixMillis,
        missed: Option<&MissedBatch>,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        check_active(&tx, workflow, expected_cursor, new_cursor)?;
        move_cursor(&tx, workflow, new_cursor, missed, now, "")?;
        tx.commit()?;
        Ok(())
    }

    /// Create the runs for an active schedule's due fire times and move its
    /// cursor, in one transaction, so a run is never created for a schedule
    /// that was paused or handled by someone else meanwhile.
    ///
    /// Returns `None`, changing nothing, if the schedule is paused, its
    /// cursor is no longer `expected_cursor` or `new_cursor` is earlier.
    /// Otherwise returns one result per run, in order: a run key already
    /// used by a scheduled run of this workflow counts as that run, even if
    /// it was made from another version of the pipeline. A key used by a
    /// run with another trigger is a [`StoreError::Conflict`] and nothing is
    /// changed. Every run must have trigger [`Trigger::Schedule`].
    pub fn create_scheduled_runs(
        &mut self,
        workflow: &str,
        expected_cursor: UnixMillis,
        runs: &[NewRun],
        new_cursor: UnixMillis,
        missed: Option<&MissedBatch>,
        now: UnixMillis,
    ) -> Result<Option<Vec<CreatedRun>>> {
        if let Some(r) = runs
            .iter()
            .find(|r| r.workflow != workflow || r.trigger != Trigger::Schedule)
        {
            return Err(StoreError::Conflict(format!(
                "run `{}` is not a scheduled run of workflow `{workflow}`",
                r.run_key
            )));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        match check_active(&tx, workflow, expected_cursor, new_cursor) {
            Ok(()) => {}
            Err(StoreError::Conflict(_)) => return Ok(None),
            Err(e) => return Err(e),
        }
        let mut created = Vec::with_capacity(runs.len());
        for run in runs {
            match create_run_in(&tx, &self.actor, run, None, now) {
                Ok(c) => created.push(c),
                Err(StoreError::Conflict(message)) => {
                    let taken: Option<(String, String)> = tx
                        .query_row(
                            "SELECT run_id, trigger_kind FROM run
                             WHERE workflow = ?1 AND run_key = ?2",
                            [workflow, run.run_key.as_str()],
                            |r| Ok((r.get(0)?, r.get(1)?)),
                        )
                        .optional()?;
                    match taken {
                        Some((run_id, trigger)) if trigger == Trigger::Schedule.as_str() => {
                            created.push(CreatedRun::Existing(run_id));
                        }
                        _ => return Err(StoreError::Conflict(message)),
                    }
                }
                Err(e) => return Err(e),
            }
        }
        move_cursor(&tx, workflow, new_cursor, missed, now, "")?;
        tx.commit()?;
        Ok(Some(created))
    }

    /// Create the runs of one explicit backfill request (RF-102) and move
    /// the schedule's cursor forward to `new_cursor`, in one transaction.
    ///
    /// Returns one result per run, in order: a run key already used by a
    /// scheduled run of this workflow counts as that run; a key used by a
    /// run with another trigger is a [`StoreError::Conflict`] and nothing is
    /// created. The cursor moves only forward (a schedule whose cursor is
    /// already later keeps it) and no missed batch is recorded; the paused
    /// flag is left as it is. Every run must have trigger [`Trigger::Schedule`].
    pub fn create_backfill_runs(
        &mut self,
        workflow: &str,
        runs: &[NewRun],
        new_cursor: UnixMillis,
        now: UnixMillis,
    ) -> Result<Vec<CreatedRun>> {
        if let Some(r) = runs
            .iter()
            .find(|r| r.workflow != workflow || r.trigger != Trigger::Schedule)
        {
            return Err(StoreError::Conflict(format!(
                "run `{}` is not a scheduled run of workflow `{workflow}`",
                r.run_key
            )));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut created = Vec::with_capacity(runs.len());
        for run in runs {
            match create_run_in(&tx, &self.actor, run, None, now) {
                Ok(c) => created.push(c),
                Err(StoreError::Conflict(message)) => {
                    let taken: Option<(String, String)> = tx
                        .query_row(
                            "SELECT run_id, trigger_kind FROM run
                             WHERE workflow = ?1 AND run_key = ?2",
                            [workflow, run.run_key.as_str()],
                            |r| Ok((r.get(0)?, r.get(1)?)),
                        )
                        .optional()?;
                    match taken {
                        Some((run_id, trigger)) if trigger == Trigger::Schedule.as_str() => {
                            created.push(CreatedRun::Existing(run_id));
                        }
                        _ => return Err(StoreError::Conflict(message)),
                    }
                }
                Err(e) => return Err(e),
            }
        }
        tx.execute(
            "UPDATE schedule SET cursor = ?2, updated_at = ?3
             WHERE workflow = ?1 AND cursor < ?2",
            params![workflow, new_cursor.0, now.0],
        )?;
        tx.commit()?;
        Ok(created)
    }
}

/// Check that a schedule exists, is active, still has `expected_cursor` and
/// would not move back. [`StoreError::Conflict`] otherwise.
fn check_active(
    conn: &Conn,
    workflow: &str,
    expected_cursor: UnixMillis,
    new_cursor: UnixMillis,
) -> Result<()> {
    let current: Option<(bool, i64)> = conn
        .query_row(
            "SELECT paused, cursor FROM schedule WHERE workflow = ?1",
            [workflow],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    match current {
        None => Err(not_found(workflow)),
        Some((true, _)) => Err(StoreError::Conflict(format!(
            "schedule `{workflow}` is paused"
        ))),
        Some((false, cursor)) if cursor != expected_cursor.0 => Err(StoreError::Conflict(format!(
            "schedule `{workflow}` moved on (cursor is {})",
            UnixMillis(cursor)
        ))),
        Some(_) if new_cursor < expected_cursor => Err(StoreError::Conflict(format!(
            "schedule `{workflow}` cursor cannot move back"
        ))),
        Some(_) => Ok(()),
    }
}

fn move_cursor(
    conn: &Conn,
    workflow: &str,
    new_cursor: UnixMillis,
    missed: Option<&MissedBatch>,
    now: UnixMillis,
    extra: &str,
) -> Result<()> {
    match missed.filter(|b| b.count > 0) {
        Some(b) => {
            let (total, count, at_least, first, last, reason) = missed_params(b);
            conn.execute(
                &format!(
                    "UPDATE schedule SET {extra} cursor = ?1, updated_at = ?2, {RECORD_MISSED}
                     WHERE workflow = ?3"
                ),
                params![
                    new_cursor.0,
                    now.0,
                    workflow,
                    total,
                    count,
                    at_least,
                    first,
                    last,
                    reason
                ],
            )?;
        }
        None => {
            conn.execute(
                &format!(
                    "UPDATE schedule SET {extra} cursor = ?1, updated_at = ?2 WHERE workflow = ?3"
                ),
                params![new_cursor.0, now.0, workflow],
            )?;
        }
    }
    Ok(())
}

fn not_found(workflow: &str) -> StoreError {
    StoreError::NotFound(format!("schedule `{workflow}`"))
}

fn exists(conn: &Conn, workflow: &str) -> Result<()> {
    let found: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM schedule WHERE workflow = ?1",
            [workflow],
            |r| r.get(0),
        )
        .optional()?;
    found.map(|_| ()).ok_or_else(|| not_found(workflow))
}
