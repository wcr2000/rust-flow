//! Captured task output (RF-007): one row per chunk of at most
//! [`LOG_CHUNK_BYTES`], numbered from 0 per attempt in capture order.

use crate::db::{OptionalExtension, TransactionBehavior, params};
use rustflow_core::UnixMillis;

use crate::{Result, Store, StoreError};

/// Largest chunk stored in one row; longer writes are split.
pub const LOG_CHUNK_BYTES: usize = 8192;

/// Where a stored chunk came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LogStream {
    /// The task's standard output.
    Stdout,
    /// The task's standard error.
    Stderr,
    /// A note from RustFlow itself (for example, output truncated).
    System,
}

impl LogStream {
    /// `stdout`, `stderr` or `system`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stdout => "stdout",
            Self::Stderr => "stderr",
            Self::System => "system",
        }
    }

    /// The stream with this name.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "stdout" => Some(Self::Stdout),
            "stderr" => Some(Self::Stderr),
            "system" => Some(Self::System),
            _ => None,
        }
    }
}

/// One stored chunk of output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogChunk {
    /// Attempt the output belongs to.
    pub attempt_id: i64,
    /// Position within the attempt's output, from 0.
    pub seq: u32,
    /// Source stream.
    pub stream: LogStream,
    /// Capture time.
    pub at: UnixMillis,
    /// The bytes, 1 to [`LOG_CHUNK_BYTES`] long.
    pub data: Vec<u8>,
}

impl Store {
    /// Append output for an attempt, split into chunks of at most
    /// [`LOG_CHUNK_BYTES`]. Empty `data` stores nothing. Fails with
    /// [`StoreError::NotFound`] if the attempt does not exist.
    pub fn append_log(
        &mut self,
        attempt_id: i64,
        stream: LogStream,
        data: &[u8],
        at: UnixMillis,
    ) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let exists: Option<i64> = tx
            .query_row(
                "SELECT attempt_id FROM attempt WHERE attempt_id = ?1",
                [attempt_id],
                |r| r.get(0),
            )
            .optional()?;
        if exists.is_none() {
            return Err(StoreError::NotFound(format!("attempt {attempt_id}")));
        }
        let mut next: i64 = tx.query_row(
            "SELECT COALESCE(MAX(seq) + 1, 0) FROM log_chunk WHERE attempt_id = ?1",
            [attempt_id],
            |r| r.get(0),
        )?;
        {
            let mut insert = tx.prepare(
                "INSERT INTO log_chunk (attempt_id, seq, stream, at, data)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            for piece in data.chunks(LOG_CHUNK_BYTES) {
                insert.execute(params![attempt_id, next, stream.as_str(), at.0, piece])?;
                next += 1;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Up to `limit` chunks of an attempt with `seq` greater than `after`
    /// (all when `None`), in order. An unknown attempt has no chunks.
    pub fn logs(&self, attempt_id: i64, after: Option<u32>, limit: u32) -> Result<Vec<LogChunk>> {
        let mut stmt = self.conn.prepare(
            "SELECT seq, stream, at, data FROM log_chunk
             WHERE attempt_id = ?1 AND seq > ?2
             ORDER BY seq LIMIT ?3",
        )?;
        let after = after.map_or(-1, i64::from);
        let rows = stmt.query_map(params![attempt_id, after, limit], |r| {
            let seq: i64 = r.get(0)?;
            let stream: String = r.get(1)?;
            Ok((seq, stream, r.get::<_, i64>(2)?, r.get::<_, Vec<u8>>(3)?))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (seq, stream, at, data) = row?;
            out.push(LogChunk {
                attempt_id,
                seq: u32::try_from(seq)
                    .map_err(|_| StoreError::Corrupt(format!("log sequence {seq}")))?,
                stream: LogStream::parse(&stream)
                    .ok_or_else(|| StoreError::Corrupt(format!("log stream `{stream}`")))?,
                at: UnixMillis(at),
                data,
            });
        }
        Ok(out)
    }
}

/// Start of the system chunk that replaces pruned output; the RFC 3339 time
/// of the pruning follows it.
pub const RETENTION_MARKER: &str = "output removed by log retention at ";

/// What one pruning pass removed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PruneReport {
    /// Attempts whose output was removed.
    pub attempts: u64,
    /// Chunks removed (the markers added are not counted).
    pub chunks: u64,
}

/// What [`Store::prune_history`] removed (or would remove, in a dry run),
/// per table (RF-118).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HistoryReport {
    /// Runs.
    pub runs: u64,
    /// Task instances (pipeline tasks; hook rows are counted in `hooks`).
    pub task_instances: u64,
    /// Hook task instances, `@on_success` / `@on_failure` / `@on_finish`
    /// rows of the runs (RF-112, ADR-032).
    pub hooks: u64,
    /// Attempts.
    pub attempts: u64,
    /// Event log entries.
    pub events: u64,
    /// Task outputs.
    pub outputs: u64,
    /// Stored output chunks.
    pub log_chunks: u64,
    /// Dataset events (RF-121); counted by
    /// [`Store::prune_dataset_events`], never by [`Store::prune_history`].
    pub dataset_events: u64,
}

impl Store {
    /// Delete finished runs (succeeded, failed or canceled) that ended
    /// strictly before `ended_before`, with their task instances, attempts,
    /// events, outputs and stored output (RF-118). The newest run of each
    /// pipeline is always kept, and runs that are not finished are never
    /// touched. Each run is deleted in its own short transaction, so the
    /// write lock is never held for long, an interruption leaves whole runs,
    /// and running it again deletes nothing more. With `dry_run` nothing is
    /// deleted and the report says what would be. At most `max_runs` runs
    /// are handled per call (the rest wait for the next call).
    pub fn prune_history(
        &mut self,
        ended_before: UnixMillis,
        dry_run: bool,
        max_runs: u32,
    ) -> Result<HistoryReport> {
        let candidates: Vec<String> = {
            // Runs kept whatever their age: per pipeline, the newest run and
            // the newest finished run. Worked out once per call from the
            // short list of pipelines, using run_by_workflow; candidates are
            // then read in end-time order from run_by_end (migration 6).
            let mut stmt = self.conn.prepare(
                "WITH workflows AS (SELECT DISTINCT workflow FROM workflow_version),
                 keep AS (
                     SELECT (SELECT n.run_id FROM run n WHERE n.workflow = w.workflow
                             ORDER BY n.created_at DESC, n.rowid DESC LIMIT 1) AS run_id
                     FROM workflows w
                     UNION
                     SELECT (SELECT n.run_id FROM run n WHERE n.workflow = w.workflow
                               AND n.state IN ('succeeded', 'failed', 'canceled')
                             ORDER BY n.created_at DESC, n.rowid DESC LIMIT 1)
                     FROM workflows w
                 )
                 SELECT r.run_id FROM run r INDEXED BY run_by_end
                 WHERE r.ended_at IS NOT NULL AND r.ended_at < ?1
                   AND r.state IN ('succeeded', 'failed', 'canceled')
                   AND r.run_id NOT IN (SELECT run_id FROM keep WHERE run_id IS NOT NULL)
                 ORDER BY r.ended_at, r.rowid
                 LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![ended_before.0, max_runs], |r| r.get(0))?;
            rows.collect::<std::result::Result<_, _>>()?
        };
        let mut report = HistoryReport::default();
        for run_id in candidates {
            let one = self.delete_run(&run_id, ended_before, dry_run)?;
            report.runs += one.runs;
            report.task_instances += one.task_instances;
            report.hooks += one.hooks;
            report.attempts += one.attempts;
            report.events += one.events;
            report.outputs += one.outputs;
            report.log_chunks += one.log_chunks;
        }
        Ok(report)
    }

    /// Delete one run and everything that belongs to it, if it is still
    /// finished before the cutoff (checked again inside the transaction).
    fn delete_run(
        &mut self,
        run_id: &str,
        ended_before: UnixMillis,
        dry_run: bool,
    ) -> Result<HistoryReport> {
        // A dry run only reads, so it never takes the write lock.
        let tx = self.conn.transaction_with_behavior(if dry_run {
            TransactionBehavior::Deferred
        } else {
            TransactionBehavior::Immediate
        })?;
        let still: bool = tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM run
                 WHERE run_id = ?1 AND state IN ('succeeded', 'failed', 'canceled')
                   AND ended_at IS NOT NULL AND ended_at < ?2)",
            params![run_id, ended_before.0],
            |r| r.get(0),
        )?;
        if !still {
            return Ok(HistoryReport::default());
        }
        let count = |sql: &str| -> Result<u64> {
            let n: i64 = tx.query_row(sql, [run_id], |r| r.get(0))?;
            Ok(u64::try_from(n).unwrap_or(0))
        };
        let report = HistoryReport {
            runs: 1,
            task_instances: count(
                "SELECT COUNT(*) FROM task_instance WHERE run_id = ?1 AND substr(task_id, 1, 1) <> '@'",
            )?,
            hooks: count(
                "SELECT COUNT(*) FROM task_instance WHERE run_id = ?1 AND substr(task_id, 1, 1) = '@'",
            )?,
            attempts: count("SELECT COUNT(*) FROM attempt WHERE run_id = ?1")?,
            events: count("SELECT COUNT(*) FROM event WHERE run_id = ?1")?,
            outputs: count("SELECT COUNT(*) FROM task_output WHERE run_id = ?1")?,
            log_chunks: count(
                "SELECT COUNT(*) FROM log_chunk
                 WHERE attempt_id IN (SELECT attempt_id FROM attempt WHERE run_id = ?1)",
            )?,
            dataset_events: 0,
        };
        if dry_run {
            return Ok(report);
        }
        for sql in [
            "DELETE FROM log_chunk
             WHERE attempt_id IN (SELECT attempt_id FROM attempt WHERE run_id = ?1)",
            "DELETE FROM task_output WHERE run_id = ?1",
            "DELETE FROM attempt WHERE run_id = ?1",
            "DELETE FROM event WHERE run_id = ?1",
            "DELETE FROM run_dataset_event WHERE run_id = ?1",
            "DELETE FROM task_instance WHERE run_id = ?1",
            "DELETE FROM run WHERE run_id = ?1",
        ] {
            tx.execute(sql, [run_id])?;
        }
        tx.commit()?;
        Ok(report)
    }

    /// Remove the stored output of attempts in runs that ended (succeeded,
    /// failed or canceled) strictly before `ended_before`, leaving one system
    /// chunk per attempt that says when, numbered after the removed ones.
    /// Run, task and attempt records are kept. Attempts with no output, and
    /// attempts already pruned, are left alone, so running it again changes
    /// nothing. See specs/RF-008-logs-and-dashboard.md, section Retention.
    pub fn prune_logs(&mut self, ended_before: UnixMillis, now: UnixMillis) -> Result<PruneReport> {
        let mut report = PruneReport::default();
        loop {
            let (r, more) = self.prune_logs_batch(ended_before, now, 1000)?;
            report.attempts += r.attempts;
            report.chunks += r.chunks;
            if !more {
                return Ok(report);
            }
        }
    }

    /// Like [`Store::prune_logs`], for at most `limit` attempts, lowest
    /// attempt IDs first; also returns whether more may be left. Attempts
    /// already reduced to the one marker are not looked at again.
    pub fn prune_logs_batch(
        &mut self,
        ended_before: UnixMillis,
        now: UnixMillis,
        limit: u32,
    ) -> Result<(PruneReport, bool)> {
        let candidates: Vec<i64> = {
            let mut stmt = self.conn.prepare(
                "SELECT l.attempt_id
                 FROM log_chunk l
                 JOIN attempt a ON a.attempt_id = l.attempt_id
                 JOIN run r ON r.run_id = a.run_id
                 WHERE r.state IN ('succeeded', 'failed', 'canceled')
                   AND r.ended_at IS NOT NULL AND r.ended_at < ?1
                 GROUP BY l.attempt_id
                 HAVING COUNT(*) > 1 OR MAX(l.stream) <> 'system'
                 ORDER BY l.attempt_id
                 LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![ended_before.0, limit.max(1)], |r| r.get(0))?;
            rows.collect::<std::result::Result<_, _>>()?
        };
        let more = candidates.len() >= usize::try_from(limit.max(1)).unwrap_or(usize::MAX);
        let marker = format!("{RETENTION_MARKER}{}", now.to_rfc3339());
        let mut report = PruneReport::default();
        // One short transaction per attempt, so a large first pass never
        // holds the write lock for long.
        for attempt_id in candidates {
            if let Some(chunks) = self.prune_attempt(attempt_id, &marker, now)? {
                report.attempts += 1;
                report.chunks += chunks;
            }
        }
        Ok((report, more))
    }

    /// Replace one attempt's output with the marker; `None` if it has no
    /// output or holds only an earlier marker.
    fn prune_attempt(
        &mut self,
        attempt_id: i64,
        marker: &str,
        now: UnixMillis,
    ) -> Result<Option<u64>> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (count, last_seq): (i64, Option<i64>) = tx.query_row(
            "SELECT COUNT(*), MAX(seq) FROM log_chunk WHERE attempt_id = ?1",
            [attempt_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let Some(last_seq) = last_seq else {
            return Ok(None);
        };
        if count == 1 {
            let (stream, data): (String, Vec<u8>) = tx.query_row(
                "SELECT stream, data FROM log_chunk WHERE attempt_id = ?1",
                [attempt_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            if stream == LogStream::System.as_str() && data.starts_with(RETENTION_MARKER.as_bytes())
            {
                return Ok(None);
            }
        }
        tx.execute("DELETE FROM log_chunk WHERE attempt_id = ?1", [attempt_id])?;
        tx.execute(
            "INSERT INTO log_chunk (attempt_id, seq, stream, at, data)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                attempt_id,
                last_seq + 1,
                LogStream::System.as_str(),
                now.0,
                marker.as_bytes()
            ],
        )?;
        tx.commit()?;
        Ok(Some(u64::try_from(count).unwrap_or(0)))
    }
}
