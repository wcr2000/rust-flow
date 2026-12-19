//! Counts for the metrics endpoint (RF-131). See
//! `specs/RF-131-metrics-and-logs.md`.

use rustflow_core::UnixMillis;

use crate::db::params;
use crate::{Result, Store};

/// What the store holds right now, for `/metrics`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MetricsSnapshot {
    /// Runs by state.
    pub runs: Vec<(String, u64)>,
    /// Task instances by state.
    pub tasks: Vec<(String, u64)>,
    /// Attempts by state.
    pub attempts: Vec<(String, u64)>,
    /// When the task that has waited longest in `ready` became ready.
    pub oldest_ready_since: Option<UnixMillis>,
    /// Schedules: (active, paused).
    pub schedules: (u64, u64),
    /// Dataset triggers: (active, paused).
    pub dataset_triggers: (u64, u64),
    /// Attempts that ended since the given time, by state, with the sum of
    /// their running times in milliseconds.
    pub recent_attempts: Vec<(String, u64, u64)>,
}

impl Store {
    /// Counts for the metrics endpoint. `recent_since` bounds
    /// [`MetricsSnapshot::recent_attempts`].
    pub fn metrics_snapshot(&self, recent_since: UnixMillis) -> Result<MetricsSnapshot> {
        let by_state = |sql: &str| -> Result<Vec<(String, u64)>> {
            let mut stmt = self.conn.prepare(sql)?;
            let rows = stmt.query_map((), |r| Ok((r.get(0)?, r.get(1)?)))?;
            Ok(rows.collect::<std::result::Result<_, _>>()?)
        };
        let runs = by_state("SELECT state, COUNT(*) FROM run GROUP BY state ORDER BY state")?;
        let tasks =
            by_state("SELECT state, COUNT(*) FROM task_instance GROUP BY state ORDER BY state")?;
        let attempts =
            by_state("SELECT state, COUNT(*) FROM attempt GROUP BY state ORDER BY state")?;
        let oldest_ready_since: Option<i64> = self.conn.query_row(
            "SELECT MIN(updated_at) FROM task_instance WHERE state = 'ready'",
            (),
            |r| r.get(0),
        )?;
        let pair = |sql: &str| -> Result<(u64, u64)> {
            Ok(self.conn.query_row(sql, (), |r| {
                Ok((
                    r.get::<_, Option<u64>>(0)?.unwrap_or(0),
                    r.get::<_, Option<u64>>(1)?.unwrap_or(0),
                ))
            })?)
        };
        let schedules = pair(
            "SELECT SUM(CASE WHEN paused = 0 THEN 1 ELSE 0 END),
                    SUM(CASE WHEN paused = 1 THEN 1 ELSE 0 END) FROM schedule",
        )?;
        let dataset_triggers = pair(
            "SELECT SUM(CASE WHEN paused = 0 THEN 1 ELSE 0 END),
                    SUM(CASE WHEN paused = 1 THEN 1 ELSE 0 END) FROM dataset_consumer",
        )?;
        let recent_attempts = {
            let mut stmt = self.conn.prepare(
                "SELECT state, COUNT(*),
                        SUM(CASE WHEN ended_at > started_at THEN ended_at - started_at
                                 ELSE 0 END)
                 FROM attempt
                 WHERE ended_at IS NOT NULL AND ended_at >= ?1
                 GROUP BY state ORDER BY state",
            )?;
            let rows = stmt.query_map(params![recent_since.0], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get::<_, Option<i64>>(2)?
                        .map_or(0, |ms| u64::try_from(ms).unwrap_or(0)),
                ))
            })?;
            rows.collect::<std::result::Result<_, _>>()?
        };
        Ok(MetricsSnapshot {
            runs,
            tasks,
            attempts,
            oldest_ready_since: oldest_ready_since.map(UnixMillis),
            schedules,
            dataset_triggers,
            recent_attempts,
        })
    }
}
