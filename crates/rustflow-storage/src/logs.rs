//! Captured task output (RF-007): one row per chunk of at most
//! [`LOG_CHUNK_BYTES`], numbered from 0 per attempt in capture order.

use rusqlite::{OptionalExtension, TransactionBehavior, params};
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
