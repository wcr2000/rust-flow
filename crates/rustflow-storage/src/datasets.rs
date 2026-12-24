//! Dataset events and dataset-triggered pipelines (RF-121). See
//! `specs/RF-121-dataset-triggers.md`.
//!
//! A task that succeeds records one event per dataset it produces, in the
//! same transaction as its success. A consumer is a pipeline whose runs are
//! started by those events; its cursor is the highest event ID it has
//! already used, so every event is used at most once per consumer.

use crate::db::{Conn, OptionalExtension, Row, TransactionBehavior, params};
use rustflow_core::{MAX_DATASET_NAME_LEN, UnixMillis, is_dataset_name};

use crate::{CreatedRun, NewRun, Result, Store, StoreError, Trigger, create_run_in, version_for};

/// All or any of a consumer's datasets (RF-121).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConsumeMode {
    /// Every dataset updated since the last triggered run.
    All,
    /// At least one dataset updated since then.
    Any,
}

impl ConsumeMode {
    /// Stable name as stored.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Any => "any",
        }
    }

    /// Parse a stored name.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "all" => Some(Self::All),
            "any" => Some(Self::Any),
            _ => None,
        }
    }
}

/// What to register for a dataset-triggered pipeline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerDef {
    /// Pipeline name.
    pub workflow: String,
    /// Pipeline text; runs are created from it.
    pub snapshot: String,
    /// Project label of the pipeline (RF-105 part 8, ADR-035); `default`
    /// when the pipeline sets none.
    pub project: String,
    /// Datasets waited for (names never contain a newline).
    pub datasets: Vec<String>,
    /// All or any.
    pub mode: ConsumeMode,
}

/// A registered dataset-triggered pipeline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerRecord {
    /// Pipeline name.
    pub workflow: String,
    /// Pipeline text runs are created from.
    pub snapshot: String,
    /// Datasets waited for.
    pub datasets: Vec<String>,
    /// All or any.
    pub mode: ConsumeMode,
    /// Whether new runs are held back.
    pub paused: bool,
    /// Highest dataset event ID already used.
    pub cursor: i64,
}

/// The newest unused updates of one dataset, for a consumer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatasetUpdate {
    /// Dataset name.
    pub dataset: String,
    /// Highest event ID after the cursor.
    pub last_event: i64,
    /// How many events after the cursor.
    pub events: u64,
}

/// One dataset event that started a run (RF-121, ADR-030). It is a
/// snapshot taken when the run was created, so pruning the event later
/// leaves it intact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunDatasetEvent {
    /// Event ID.
    pub event_id: i64,
    /// Dataset name.
    pub dataset: String,
    /// When the event was recorded.
    pub at: UnixMillis,
}

/// A dataset and its latest event, for listings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatasetRecord {
    /// Dataset name.
    pub name: String,
    /// Number of stored events.
    pub events: u64,
    /// The latest event.
    pub last: DatasetEvent,
}

/// One stored dataset event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatasetEvent {
    /// Event ID (increasing).
    pub event_id: i64,
    /// Dataset name.
    pub dataset: String,
    /// Producing pipeline; `None` for an event recorded from outside
    /// RustFlow (ADR-017).
    pub workflow: Option<String>,
    /// Producing run; `None` for an event recorded from outside.
    pub run_id: Option<String>,
    /// Producing task; `None` for an event recorded from outside.
    pub task_id: Option<String>,
    /// When the task succeeded, or when the external event was recorded.
    pub created_at: UnixMillis,
}

const CONSUMER_SELECT: &str =
    "SELECT c.workflow, v.snapshot, c.datasets, c.mode, c.paused, c.cursor
     FROM dataset_consumer c
     JOIN workflow_version v ON v.version_id = c.version_id";

fn consumer_from_row(r: &Row<'_>) -> crate::db::Result<ConsumerRecord> {
    let datasets: String = r.get(2)?;
    let mode: String = r.get(3)?;
    Ok(ConsumerRecord {
        workflow: r.get(0)?,
        snapshot: r.get(1)?,
        datasets: datasets.lines().map(str::to_owned).collect(),
        mode: ConsumeMode::parse(&mode).unwrap_or(ConsumeMode::All),
        paused: r.get(4)?,
        cursor: r.get(5)?,
    })
}

fn event_from_row(r: &Row<'_>) -> crate::db::Result<DatasetEvent> {
    Ok(DatasetEvent {
        event_id: r.get(0)?,
        dataset: r.get(1)?,
        workflow: r.get(2)?,
        run_id: r.get(3)?,
        task_id: r.get(4)?,
        created_at: UnixMillis(r.get(5)?),
    })
}

/// Record that `task_id` of `run_id` updated each of `datasets`.
pub(crate) fn insert_dataset_events(
    tx: &Conn,
    run_id: &str,
    task_id: &str,
    datasets: &[String],
    now: UnixMillis,
) -> Result<()> {
    for name in datasets {
        tx.execute(
            "INSERT INTO dataset_event (dataset, workflow, run_id, task_id, created_at)
             SELECT ?1, workflow, ?2, ?3, ?4 FROM run WHERE run_id = ?2",
            params![name, run_id, task_id, now.0],
        )?;
    }
    Ok(())
}

impl Store {
    /// Register or update a dataset-triggered pipeline. A new consumer's
    /// cursor is the newest event ID now, so events from before it existed
    /// never start a run; an existing one keeps its cursor and paused flag.
    pub fn upsert_consumer(
        &mut self,
        def: &ConsumerDef,
        now: UnixMillis,
    ) -> Result<ConsumerRecord> {
        if def.datasets.is_empty()
            || def
                .datasets
                .iter()
                .any(|d| d.is_empty() || d.contains(['\n', '\r']))
        {
            return Err(StoreError::Conflict(
                "a consumer needs one or more dataset names without line breaks".to_owned(),
            ));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version_id = version_for(&tx, &def.workflow, &def.snapshot, &def.project, now)?;
        let newest: i64 = tx.query_row(
            "SELECT COALESCE(MAX(event_id), 0) FROM dataset_event",
            (),
            |r| r.get(0),
        )?;
        // A new trigger starts paused if the pipeline's schedule is paused,
        // so pausing a pipeline covers a trigger added later. Changing the
        // datasets or the mode starts the trigger afresh: events from
        // before it waited for them never start a run.
        tx.execute(
            "INSERT INTO dataset_consumer (workflow, version_id, datasets, mode, paused, cursor,
                                           created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4,
                     COALESCE((SELECT paused FROM schedule WHERE workflow = ?1), 0),
                     ?5, ?6, ?6)
             ON CONFLICT (workflow) DO UPDATE SET
                 cursor = CASE WHEN dataset_consumer.datasets = excluded.datasets
                                AND dataset_consumer.mode = excluded.mode
                               THEN dataset_consumer.cursor ELSE excluded.cursor END,
                 version_id = excluded.version_id, datasets = excluded.datasets,
                 mode = excluded.mode, updated_at = excluded.updated_at",
            params![
                def.workflow,
                version_id,
                def.datasets.join("\n"),
                def.mode.as_str(),
                newest,
                now.0
            ],
        )?;
        let record = tx.query_row(
            &format!("{CONSUMER_SELECT} WHERE c.workflow = ?1"),
            [&def.workflow],
            consumer_from_row,
        )?;
        tx.commit()?;
        Ok(record)
    }

    /// Remove a pipeline's dataset trigger. Returns whether one existed.
    pub fn delete_consumer(&mut self, workflow: &str) -> Result<bool> {
        Ok(self.conn.execute(
            "DELETE FROM dataset_consumer WHERE workflow = ?1",
            [workflow],
        )? > 0)
    }

    /// A pipeline's dataset trigger.
    pub fn consumer(&self, workflow: &str) -> Result<Option<ConsumerRecord>> {
        Ok(self
            .conn
            .query_row(
                &format!("{CONSUMER_SELECT} WHERE c.workflow = ?1"),
                [workflow],
                consumer_from_row,
            )
            .optional()?)
    }

    /// All dataset triggers, by pipeline name.
    pub fn consumers(&self) -> Result<Vec<ConsumerRecord>> {
        let mut stmt = self
            .conn
            .prepare(&format!("{CONSUMER_SELECT} ORDER BY c.workflow"))?;
        let rows = stmt.query_map((), consumer_from_row)?;
        Ok(rows.collect::<crate::db::Result<Vec<_>>>()?)
    }

    /// Pause or resume a dataset trigger. Returns whether the flag changed;
    /// [`StoreError::NotFound`] if the pipeline has none. Events that come
    /// while paused are kept and used once it is resumed.
    pub fn set_consumer_paused(
        &mut self,
        workflow: &str,
        paused: bool,
        now: UnixMillis,
    ) -> Result<bool> {
        let changed = self.conn.execute(
            "UPDATE dataset_consumer SET paused = ?2, updated_at = ?3
             WHERE workflow = ?1 AND paused <> ?2",
            params![workflow, paused, now.0],
        )?;
        if changed == 0 && self.consumer(workflow)?.is_none() {
            return Err(StoreError::NotFound(format!(
                "dataset trigger of `{workflow}`"
            )));
        }
        Ok(changed > 0)
    }

    /// For each of `datasets` with events after `after`: the highest such
    /// event ID and how many there are. Datasets without any are left out.
    pub fn dataset_updates(&self, datasets: &[String], after: i64) -> Result<Vec<DatasetUpdate>> {
        let mut stmt = self.conn.prepare(
            "SELECT MAX(event_id), COUNT(*) FROM dataset_event
             WHERE dataset = ?1 AND event_id > ?2",
        )?;
        let mut out = Vec::new();
        for name in datasets {
            let (last, count): (Option<i64>, i64) =
                stmt.query_row(params![name, after], |r| Ok((r.get(0)?, r.get(1)?)))?;
            if let Some(last_event) = last {
                out.push(DatasetUpdate {
                    dataset: name.clone(),
                    last_event,
                    events: u64::try_from(count).unwrap_or(0),
                });
            }
        }
        Ok(out)
    }

    /// Create a dataset-triggered run and move the consumer's cursor, in one
    /// transaction. Returns `None`, changing nothing, if the consumer is
    /// gone, paused, its cursor is no longer `expected_cursor` or
    /// `new_cursor` is not later. The run must have trigger
    /// [`Trigger::Dataset`]; a run key already used by a dataset run of the
    /// pipeline counts as that run. A new run records the events it was
    /// started for (ADR-030).
    pub fn create_dataset_run(
        &mut self,
        expected_cursor: i64,
        run: &NewRun,
        new_cursor: i64,
        now: UnixMillis,
    ) -> Result<Option<CreatedRun>> {
        if run.trigger != Trigger::Dataset {
            return Err(StoreError::Conflict(format!(
                "run `{}` is not a dataset-triggered run",
                run.run_key
            )));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current: Option<(bool, i64, String)> = tx
            .query_row(
                "SELECT paused, cursor, datasets FROM dataset_consumer WHERE workflow = ?1",
                [&run.workflow],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let datasets = match current {
            Some((false, cursor, datasets)) if cursor == expected_cursor && new_cursor > cursor => {
                datasets
            }
            _ => return Ok(None),
        };
        let created = match create_run_in(&tx, &self.actor, run, None, now) {
            Ok(c) => c,
            Err(StoreError::Conflict(message)) => {
                // The key is taken by a dataset run made from another
                // version of the pipeline: that run stands for these events.
                let taken: Option<(String, String)> = tx
                    .query_row(
                        "SELECT run_id, trigger_kind FROM run WHERE workflow = ?1 AND run_key = ?2",
                        [&run.workflow, &run.run_key],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()?;
                match taken {
                    Some((run_id, trigger)) if trigger == Trigger::Dataset.as_str() => {
                        CreatedRun::Existing(run_id)
                    }
                    _ => return Err(StoreError::Conflict(message)),
                }
            }
            Err(e) => return Err(e),
        };
        if let CreatedRun::Created(run_id) = &created {
            // The events this run was started for: every event of the
            // trigger's datasets after the old cursor up to the new one.
            for name in datasets.lines().filter(|n| !n.is_empty()) {
                tx.execute(
                    "INSERT INTO run_dataset_event (run_id, event_id, dataset, created_at)
                     SELECT ?1, event_id, dataset, created_at FROM dataset_event
                     WHERE dataset = ?2 AND event_id > ?3 AND event_id <= ?4",
                    params![run_id, name, expected_cursor, new_cursor],
                )?;
            }
        }
        tx.execute(
            "UPDATE dataset_consumer SET cursor = ?2, updated_at = ?3 WHERE workflow = ?1",
            params![run.workflow, new_cursor, now.0],
        )?;
        tx.commit()?;
        Ok(Some(created))
    }

    /// The dataset events a run was started for (RF-121, ADR-030), oldest
    /// first. Empty for a run that no dataset started. Each row is a
    /// snapshot taken when the run was created, so pruning the events
    /// later leaves it intact.
    pub fn run_dataset_events(&self, run_id: &str) -> Result<Vec<RunDatasetEvent>> {
        let mut stmt = self.conn.prepare(
            "SELECT event_id, dataset, created_at FROM run_dataset_event
             WHERE run_id = ?1 ORDER BY event_id",
        )?;
        let rows = stmt.query_map([run_id], |r| {
            Ok(RunDatasetEvent {
                event_id: r.get(0)?,
                dataset: r.get(1)?,
                at: UnixMillis(r.get(2)?),
            })
        })?;
        Ok(rows.collect::<crate::db::Result<Vec<_>>>()?)
    }

    /// Every dataset that has events, by name, with its latest event.
    pub fn datasets(&self) -> Result<Vec<DatasetRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT e.event_id, e.dataset, e.workflow, e.run_id, e.task_id, e.created_at, s.n
             FROM (SELECT dataset, MAX(event_id) AS last, COUNT(*) AS n
                   FROM dataset_event GROUP BY dataset) s
             JOIN dataset_event e ON e.event_id = s.last
             ORDER BY e.dataset",
        )?;
        let rows = stmt.query_map((), |r| {
            let n: i64 = r.get(6)?;
            let last = event_from_row(r)?;
            Ok(DatasetRecord {
                name: last.dataset.clone(),
                events: u64::try_from(n).unwrap_or(0),
                last,
            })
        })?;
        Ok(rows.collect::<crate::db::Result<Vec<_>>>()?)
    }

    /// The datasets a token restricted to `projects` may see (RF-105 part 8,
    /// ADR-035): events produced by a run whose workflow version's project is
    /// in `projects`, plus events recorded from outside RustFlow (no producing
    /// run); the count and latest event cover those events only. Empty when
    /// `projects` is empty.
    pub fn datasets_in_projects(&self, projects: &[String]) -> Result<Vec<DatasetRecord>> {
        if projects.is_empty() {
            return Ok(Vec::new());
        }
        let marks: Vec<String> = (1..=projects.len()).map(|i| format!("?{i}")).collect();
        let params: Vec<&dyn crate::db::ToParamDyn> = projects
            .iter()
            .map(|p| p as &dyn crate::db::ToParamDyn)
            .collect();
        let mut stmt = self.conn.prepare(&format!(
            "SELECT e.event_id, e.dataset, e.workflow, e.run_id, e.task_id, e.created_at, s.n
             FROM (SELECT e.dataset, MAX(e.event_id) AS last, COUNT(*) AS n
                   FROM dataset_event e
                   LEFT JOIN run r ON r.run_id = e.run_id
                   LEFT JOIN workflow_version v ON v.version_id = r.version_id
                   WHERE e.run_id IS NULL OR v.project IN ({})
                   GROUP BY e.dataset) s
             JOIN dataset_event e ON e.event_id = s.last
             ORDER BY e.dataset",
            marks.join(", ")
        ))?;
        let rows = stmt.query_map(params.as_slice(), |r| {
            let n: i64 = r.get(6)?;
            let last = event_from_row(r)?;
            Ok(DatasetRecord {
                name: last.dataset.clone(),
                events: u64::try_from(n).unwrap_or(0),
                last,
            })
        })?;
        Ok(rows.collect::<crate::db::Result<Vec<_>>>()?)
    }

    /// Record that something outside RustFlow updated `dataset` (RF-121,
    /// ADR-017): the event has no producing pipeline, run or task. The name
    /// must be a valid dataset name; nothing else is checked because a
    /// dataset name is only a label.
    pub fn record_external_dataset_event(
        &mut self,
        dataset: &str,
        now: UnixMillis,
    ) -> Result<DatasetEvent> {
        if !is_dataset_name(dataset) {
            return Err(StoreError::Invalid(format!(
                "`{}` is not a valid dataset name ([A-Za-z0-9_.:/-], 1-{MAX_DATASET_NAME_LEN} characters, starting with a letter, digit or `_`)",
                dataset.escape_default()
            )));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let event_id: i64 = tx.query_row(
            "INSERT INTO dataset_event (dataset, workflow, run_id, task_id, created_at)
             VALUES (?1, NULL, NULL, NULL, ?2) RETURNING event_id",
            params![dataset, now.0],
            |r| r.get(0),
        )?;
        tx.commit()?;
        Ok(DatasetEvent {
            event_id,
            dataset: dataset.to_owned(),
            workflow: None,
            run_id: None,
            task_id: None,
            created_at: now,
        })
    }

    /// The newest `limit` events of one dataset, newest first.
    pub fn dataset_events(&self, dataset: &str, limit: u32) -> Result<Vec<DatasetEvent>> {
        let mut stmt = self.conn.prepare(
            "SELECT event_id, dataset, workflow, run_id, task_id, created_at
             FROM dataset_event WHERE dataset = ?1
             ORDER BY event_id DESC LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![dataset, limit], event_from_row)?;
        Ok(rows.collect::<crate::db::Result<Vec<_>>>()?)
    }

    /// Delete dataset events created before `before` that no consumer still
    /// needs: every consumer waiting for that dataset has used it (event ID
    /// at or below its cursor), and it is not the newest event of its
    /// dataset. A consumer waiting for other datasets does not hold it back.
    /// Returns how many were deleted (or, with `dry_run`, would be).
    pub fn prune_dataset_events(&mut self, before: UnixMillis, dry_run: bool) -> Result<u64> {
        let filter = "FROM dataset_event e
             WHERE e.created_at < ?1
               AND NOT EXISTS (
                   SELECT 1 FROM dataset_consumer c
                   WHERE e.event_id > c.cursor
                     AND instr(char(10) || c.datasets || char(10),
                               char(10) || e.dataset || char(10)) > 0)
               AND e.event_id < (SELECT MAX(n.event_id) FROM dataset_event n
                                 WHERE n.dataset = e.dataset)";
        let n = if dry_run {
            let n: i64 =
                self.conn
                    .query_row(&format!("SELECT COUNT(*) {filter}"), [before.0], |r| {
                        r.get(0)
                    })?;
            u64::try_from(n).unwrap_or(0)
        } else {
            let tx = self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let n = tx.execute(
                &format!(
                    "DELETE FROM dataset_event WHERE event_id IN (SELECT e.event_id {filter})"
                ),
                [before.0],
            )?;
            tx.commit()?;
            n as u64
        };
        Ok(n)
    }
}
