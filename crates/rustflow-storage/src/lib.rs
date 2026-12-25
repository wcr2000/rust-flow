//! SQLite run persistence (RF-003), schedule state (RF-006) and captured
//! task output (RF-007).
//!
//! A [`Store`] wraps one SQLite connection. Open one per thread; SQLite
//! serialises writers across connections and processes. Every write that must
//! not race runs in a `BEGIN IMMEDIATE` transaction. See
//! `specs/RF-003-run-persistence.md` and `docs/adr/ADR-002-sqlite-state-and-claims.md`.

mod datasets;
mod db;
mod error;
mod leader;
mod logs;
mod metrics;
mod migrations;
mod pg_schema;
mod schedule;
mod tokens;
mod variables;
mod workers;

use std::path::Path;
use std::time::Duration;

use db::{Conn, DbError, Engine, OptionalExtension, Row, TransactionBehavior, params};
use rustflow_core::{AttemptState, RunState, TaskState, UnixMillis, new_run_id};

pub use datasets::{
    ConsumeMode, ConsumerDef, ConsumerRecord, DatasetEvent, DatasetRecord, DatasetUpdate,
    RunDatasetEvent,
};
pub use error::StoreError;
pub use leader::Leadership;
pub use logs::{
    HistoryReport, LOG_CHUNK_BYTES, LogChunk, LogStream, PruneReport, RETENTION_MARKER,
};
pub use metrics::MetricsSnapshot;
pub use migrations::LATEST_SCHEMA_VERSION;
pub use schedule::{MissedBatch, MissedReason, ScheduleDef, ScheduleRecord};
pub use tokens::{
    MAX_TOKEN_NAME_LEN, MIN_TOKEN_VALUE_LEN, Role, Scope, TokenAuditAction, TokenAuditRecord,
    TokenLimits, TokenRecord, hash_token, is_token_name, is_token_value,
};
pub use variables::{
    MAX_VARIABLE_NAME_LEN, MAX_VARIABLE_VALUE_BYTES, VARIABLE_USE_GRANULARITY_MS,
    VariableAuditRecord, VariableRecord, is_variable_name, is_variable_value,
};
pub use workers::{MAX_WORKER_ID_LEN, WORKER_STALE_AFTER_MS, WorkerRecord};

use migrations::MIGRATIONS;

/// How long a write waits for another writer before failing as busy.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);
/// The same while schema migrations run, which may copy whole tables.
const MIGRATION_BUSY_TIMEOUT: Duration = Duration::from_secs(600);

/// Result type for storage operations.
pub type Result<T> = std::result::Result<T, StoreError>;

/// How a run was started.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Trigger {
    /// Started by a person or client (CLI/API).
    Manual,
    /// Started by the scheduler for a schedule interval.
    Schedule,
    /// Started because datasets it waits for were updated (RF-121).
    Dataset,
}

impl Trigger {
    /// Stable name as stored.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::Schedule => "schedule",
            Self::Dataset => "dataset",
        }
    }

    /// Parse a stored name.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "manual" => Some(Self::Manual),
            "schedule" => Some(Self::Schedule),
            "dataset" => Some(Self::Dataset),
            _ => None,
        }
    }
}

/// A task to create with a new run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewTask {
    /// Task ID from the pipeline.
    pub task_id: String,
    /// Maximum attempts including the first (at least 1).
    pub max_attempts: u32,
}

/// Everything needed to create a run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewRun {
    /// Pipeline name.
    pub workflow: String,
    /// Exact pipeline text the run is created from.
    pub snapshot: String,
    /// Project label of the pipeline the run belongs to (RF-105 part 8,
    /// ADR-035): 1-64 characters of `A-Za-z0-9_-`, `default` when the
    /// pipeline sets none.
    pub project: String,
    /// Unique key: schedule identity plus logical interval, or a manual
    /// idempotency token. Reusing a key returns the existing run.
    pub run_key: String,
    /// How the run was started.
    pub trigger: Trigger,
    /// Start of the logical interval, for scheduled runs.
    pub logical_start: Option<UnixMillis>,
    /// End of the logical interval, for scheduled runs.
    pub logical_end: Option<UnixMillis>,
    /// Tasks of the run.
    pub tasks: Vec<NewTask>,
}

/// Result of [`Store::create_run`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreatedRun {
    /// A new run was created.
    Created(String),
    /// A run with this key already existed with the same snapshot.
    Existing(String),
}

impl CreatedRun {
    /// The run ID, new or existing.
    pub fn run_id(&self) -> &str {
        match self {
            Self::Created(id) | Self::Existing(id) => id,
        }
    }
}

/// A stored run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunRecord {
    /// Run ID.
    pub run_id: String,
    /// Pipeline name.
    pub workflow: String,
    /// Snapshot (workflow version) the run uses.
    pub version_id: i64,
    /// Unique run key.
    pub run_key: String,
    /// How the run was started.
    pub trigger: Trigger,
    /// Logical interval start, for scheduled runs.
    pub logical_start: Option<UnixMillis>,
    /// Logical interval end, for scheduled runs.
    pub logical_end: Option<UnixMillis>,
    /// Current state.
    pub state: RunState,
    /// Whether cancellation was requested.
    pub cancel_requested: bool,
    /// When the run was created.
    pub created_at: UnixMillis,
    /// When it first moved to `running`, if it has.
    pub started_at: Option<UnixMillis>,
    /// When it reached a terminal state, if it has.
    pub ended_at: Option<UnixMillis>,
    /// Parameters it was started with, as a JSON object (RF-119); `None`
    /// means the pipeline's defaults.
    pub params: Option<String>,
}

/// The output a task instance's succeeded attempt reported (RF-111).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskOutput {
    /// Run ID.
    pub run_id: String,
    /// Task ID.
    pub task_id: String,
    /// The attempt that reported it.
    pub attempt_id: i64,
    /// JSON text.
    pub value: String,
    /// When it was stored.
    pub created_at: UnixMillis,
}

/// Largest output a task may report, in bytes of JSON text (RF-111).
pub const MAX_OUTPUT_BYTES: usize = rustflow_core::MAX_OUTPUT_BYTES;

/// A stored task instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRecord {
    /// Run ID.
    pub run_id: String,
    /// Task ID.
    pub task_id: String,
    /// Current state.
    pub state: TaskState,
    /// Maximum attempts including the first.
    pub max_attempts: u32,
    /// Attempts claimed so far.
    pub attempts: u32,
    /// Current fence; results must carry it to be accepted.
    pub fence: i64,
    /// Earliest time a `retry_wait` task becomes ready again.
    pub eligible_at: Option<UnixMillis>,
    /// Last change.
    pub updated_at: UnixMillis,
}

/// A stored attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptRecord {
    /// Attempt ID, never reused.
    pub attempt_id: i64,
    /// Run ID.
    pub run_id: String,
    /// Task ID.
    pub task_id: String,
    /// 1-based attempt number within the task.
    pub number: u32,
    /// Fence issued with the claim.
    pub fence: i64,
    /// Who claimed it.
    pub worker_id: String,
    /// Current state.
    pub state: AttemptState,
    /// Lease expiry.
    pub lease_expires_at: UnixMillis,
    /// Claim time.
    pub started_at: UnixMillis,
    /// When it finished, if it has.
    pub ended_at: Option<UnixMillis>,
    /// Process exit code, if any.
    pub exit_code: Option<i32>,
    /// Failure description, if any.
    pub error: Option<String>,
}

/// One entry of a run's append-only event log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventRecord {
    /// Event ID, increasing.
    pub event_id: i64,
    /// Run ID.
    pub run_id: String,
    /// Task ID, for task events.
    pub task_id: Option<String>,
    /// Attempt ID, for attempt events.
    pub attempt_id: Option<i64>,
    /// When it happened.
    pub at: UnixMillis,
    /// Who made the change.
    pub actor: String,
    /// Kind: `run_created`, `run_state`, `task_state`, `claim`,
    /// `attempt_finished`, `stale_result`, `cancel_requested` or
    /// `run_timeout` (ADR-027).
    pub kind: String,
    /// Previous state, for state changes.
    pub from_state: Option<String>,
    /// New state, for state changes.
    pub to_state: Option<String>,
    /// Free-form reason.
    pub detail: Option<String>,
}

/// A compare-and-set task state change.
#[derive(Debug, Clone, Copy)]
pub struct TaskTransition<'a> {
    /// Run ID.
    pub run_id: &'a str,
    /// Task ID.
    pub task_id: &'a str,
    /// Expected current state.
    pub from: TaskState,
    /// New state.
    pub to: TaskState,
    /// Earliest time to become ready again (for `retry_wait`).
    pub eligible_at: Option<UnixMillis>,
    /// Why, recorded in the event log.
    pub reason: &'a str,
}

/// A successful claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Claim {
    /// New attempt ID.
    pub attempt_id: i64,
    /// 1-based attempt number.
    pub number: u32,
    /// Fence the result must carry.
    pub fence: i64,
}

/// How an attempt ended and what the task becomes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Finish {
    /// Final attempt state (not `running`).
    pub attempt_state: AttemptState,
    /// Process exit code, if any.
    pub exit_code: Option<i32>,
    /// Failure description, if any.
    pub error: Option<String>,
    /// New task state (must be allowed from `running`).
    pub task_state: TaskState,
    /// Earliest retry time, for `retry_wait`.
    pub eligible_at: Option<UnixMillis>,
}

/// What a succeeded attempt hands on: its output (RF-111) and the
/// datasets it updated (RF-121).
#[derive(Clone, Copy)]
struct Produced<'a> {
    output: Option<&'a str>,
    produces: &'a [String],
}

impl Produced<'_> {
    const NONE: Produced<'static> = Produced {
        output: None,
        produces: &[],
    };
}

/// Result of [`Store::admit_run`] (RF-115).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admission {
    /// The run moved from `queued` to `running`.
    Admitted,
    /// The run stays `queued`, for this reason.
    Waiting(WaitReason),
    /// The run is `queued` but its cancellation was requested; it will be
    /// canceled, never admitted. Nothing changed.
    CancelRequested,
    /// The run is not `queued` (already admitted, canceled or ended);
    /// nothing changed.
    NotQueued,
}

/// Why a queued run was not admitted (RF-115).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitReason {
    /// The pipeline already has `active` runs `running` or `needs_review`,
    /// at or above its `limit`.
    AtLimit {
        /// Active runs of the pipeline.
        active: u32,
        /// The run's `max_active_runs`.
        limit: u32,
    },
    /// An older queued run of the pipeline goes first.
    BehindOlderRun,
}

impl std::fmt::Display for WaitReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AtLimit { active, limit } => write!(
                f,
                "{active} run(s) of the pipeline are active (max_active_runs {limit})"
            ),
            Self::BehindOlderRun => f.write_str("an older queued run of the pipeline goes first"),
        }
    }
}

/// How a mapped task is expanded by [`Store::expand_task`] (RF-117).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expansion<'a> {
    /// Create this many copies `id[0]`..`id[n-1]`, all `ready`; the task
    /// becomes `mapped`.
    Copies(u32),
    /// The list is empty, or the task it maps over was skipped: the task
    /// becomes `skipped`.
    Empty,
    /// The task it maps over failed: the task becomes `upstream_failed`.
    UpstreamFailed,
    /// The list could not be read: the task becomes `failed`, with this reason.
    Fail(&'a str),
}

/// The ID of mapped copy `index` of `task_id` (RF-117).
pub fn copy_task_id(task_id: &str, index: u32) -> String {
    format!("{task_id}[{index}]")
}

/// The index of a mapped copy ID such as `process[3]`, if it is one.
pub fn copy_index(task_id: &str) -> Option<u32> {
    let base = base_task_id(task_id);
    if base.len() == task_id.len() {
        return None;
    }
    task_id[base.len() + 1..task_id.len() - 1].parse().ok()
}

/// Result of [`Store::finish_attempt`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FinishOutcome {
    /// The result was applied.
    Accepted,
    /// The attempt is no longer current; the result was recorded as an event only.
    Stale,
}

/// A SQLite-backed store. Open one per thread.
pub struct Store {
    conn: Conn,
    actor: String,
}

impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Store").field("actor", &self.actor).finish()
    }
}

impl Store {
    /// Open (creating if needed) a database file and apply pending migrations.
    ///
    /// Fails with [`StoreError::SchemaTooNew`] if the file was written by a
    /// newer RustFlow; the file is not changed in that case.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let raw = rusqlite::Connection::open(path)?;
        raw.busy_timeout(BUSY_TIMEOUT)?;
        let conn = Conn::sqlite(raw);
        // Refuse a newer file before anything (including the journal mode)
        // is written to it.
        check_not_too_new(read_schema_version(&conn)?)?;
        if let Some(c) = conn.as_sqlite() {
            // WAL lets readers proceed while one writer commits; FULL sync
            // makes a committed transaction durable across power loss.
            let mode: String = c.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))?;
            if !mode.eq_ignore_ascii_case("wal") {
                return Err(StoreError::Corrupt(format!(
                    "could not enable WAL journal mode (got `{mode}`)"
                )));
            }
        }
        Self::init(conn)
    }

    /// Connect to a PostgreSQL database (`postgres://user:password@host/db`,
    /// RF-101) and apply pending migrations. Many processes on many hosts
    /// can share it. Fails with [`StoreError::SchemaTooNew`] if a newer
    /// RustFlow wrote it.
    pub fn open_postgres(url: &str) -> Result<Self> {
        let config = rustflow_pg::Config::parse(url).map_err(DbError::from)?;
        Self::init(Conn::postgres(config)?)
    }

    /// Open the SQLite file at `path` to read it only: no migration, no
    /// journal-mode change, and no file created; `None` if there is no
    /// file. When no other process has the file open (no `-wal` or `-shm`
    /// file next to it), it is opened as immutable, so not even those are
    /// created. See [`Store::raw_schema_version`].
    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Option<Self>> {
        let path = path.as_ref();
        let exists = path
            .try_exists()
            .map_err(|e| StoreError::Corrupt(format!("cannot look at {}: {e}", path.display())))?;
        if !exists {
            return Ok(None);
        }
        let sidecar = |ext: &str| {
            let mut p = path.as_os_str().to_owned();
            p.push(ext);
            std::path::PathBuf::from(p).exists()
        };
        let in_use = sidecar("-wal") || sidecar("-shm");
        let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
            | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX
            | rusqlite::OpenFlags::SQLITE_OPEN_URI;
        let uri = format!(
            "file:{}{}",
            uri_path(path),
            if in_use { "" } else { "?immutable=1" }
        );
        let raw = rusqlite::Connection::open_with_flags(uri, flags)?;
        raw.busy_timeout(BUSY_TIMEOUT)?;
        Ok(Some(Self {
            conn: Conn::sqlite(raw),
            actor: "cli".to_owned(),
        }))
    }

    /// Connect to a PostgreSQL database to read it only: no migration.
    pub fn open_postgres_read_only(url: &str) -> Result<Self> {
        let config = rustflow_pg::Config::parse(url).map_err(DbError::from)?;
        Ok(Self {
            conn: Conn::postgres(config)?,
            actor: "cli".to_owned(),
        })
    }

    /// The highest applied migration, as stored: 0 when RustFlow's tables
    /// are not there, and possibly newer than [`LATEST_SCHEMA_VERSION`].
    pub fn raw_schema_version(&self) -> Result<i64> {
        read_schema_version(&self.conn)
    }

    /// Whether this store talks to PostgreSQL rather than a SQLite file.
    pub fn is_postgres(&self) -> bool {
        self.conn.engine() == Engine::Postgres
    }

    /// Open a private in-memory database (tests and dry runs).
    pub fn open_in_memory() -> Result<Self> {
        Self::init(Conn::sqlite(rusqlite::Connection::open_in_memory()?))
    }

    /// Tests only (feature `test-support`): a fresh, empty store. With
    /// `RUSTFLOW_TEST_POSTGRES_URL` set, a new schema in that PostgreSQL
    /// database; otherwise a private in-memory SQLite database. Lets one
    /// test suite cover both engines.
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn open_for_tests() -> Result<Self> {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let Ok(url) = std::env::var("RUSTFLOW_TEST_POSTGRES_URL") else {
            return Self::open_in_memory();
        };
        let schema = format!(
            "rf_test_{}_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed),
            wall_clock_ms()
        );
        let admin = Conn::postgres(rustflow_pg::Config::parse(&url).map_err(DbError::from)?)?;
        admin.execute_batch(&format!("CREATE SCHEMA {schema}"))?;
        drop(admin);
        let sep = if url.contains('?') { '&' } else { '?' };
        Self::open_postgres(&format!("{url}{sep}options=-c%20search_path%3D{schema}"))
    }

    fn init(conn: Conn) -> Result<Self> {
        if let Some(c) = conn.as_sqlite() {
            c.pragma_update(None, "synchronous", "FULL")?;
            c.pragma_update(None, "foreign_keys", "ON")?;
        }
        let mut store = Self {
            conn,
            actor: "rustflow".to_owned(),
        };
        store.migrate()?;
        Ok(store)
    }

    /// Set the actor name written to the event log (e.g. `scheduler`, `api`).
    pub fn set_actor(&mut self, actor: impl Into<String>) {
        self.actor = actor.into();
    }

    fn migrate(&mut self) -> Result<()> {
        // Check before creating anything, so a newer file is left untouched.
        let current = check_not_too_new(read_schema_version(&self.conn)?)?;
        if current >= LATEST_SCHEMA_VERSION {
            return Ok(());
        }
        if self.conn.engine() == Engine::Postgres {
            return self.migrate_postgres();
        }
        // A migration that rebuilds tables holds the write lock for as long
        // as the copy takes; wait for it (or let it wait for others) longer
        // than the normal busy timeout, then restore that.
        self.set_busy_timeout(MIGRATION_BUSY_TIMEOUT)?;
        let result = self.migrate_pending(current);
        let restored = self.set_busy_timeout(BUSY_TIMEOUT);
        result?;
        restored?;
        Ok(())
    }

    fn migrate_pending(&mut self, current: u32) -> Result<()> {
        for m in MIGRATIONS.iter().filter(|m| m.version > current) {
            if m.rebuilds_tables {
                // Takes effect only outside a transaction; restored below
                // whatever the migration's outcome.
                self.set_foreign_keys(false)?;
            }
            let applied = self.apply_migration(m);
            if m.rebuilds_tables {
                let restored = self.set_foreign_keys(true);
                applied?;
                restored?;
            } else {
                applied?;
            }
        }
        Ok(())
    }

    fn migrate_postgres(&mut self) -> Result<()> {
        // Like SQLite's longer busy timeout while migrating: a migration may
        // copy tables, and others wait for its lock meanwhile.
        self.conn
            .execute_batch("SET lock_timeout = '600s'; SET statement_timeout = '600s'")?;
        let result = self.migrate_postgres_pending();
        let restored = self
            .conn
            .execute_batch("RESET lock_timeout; RESET statement_timeout");
        result?;
        restored?;
        Ok(())
    }

    fn migrate_postgres_pending(&mut self) -> Result<()> {
        for m in pg_schema::PG_MIGRATIONS {
            let tx = self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS schema_migrations (
                     version    BIGINT PRIMARY KEY,
                     name       TEXT NOT NULL DEFAULT '',
                     applied_at BIGINT NOT NULL
                 );",
            )?;
            // Re-check inside the write lock: another process may have
            // migrated.
            let now_version = check_not_too_new(read_schema_version(&tx)?)?;
            if now_version >= m.version {
                continue;
            }
            if m.version == pg_schema::PG_BASELINE_VERSION && now_version != 0 {
                return Err(StoreError::Corrupt(format!(
                    "PostgreSQL schema at version {now_version}, which RustFlow never creates"
                )));
            }
            tx.execute_batch(m.sql)?;
            // The baseline stands for every version up to it.
            let from = if m.version == pg_schema::PG_BASELINE_VERSION {
                1
            } else {
                m.version
            };
            for version in from..=m.version {
                let name = MIGRATIONS
                    .iter()
                    .find(|x| x.version == version)
                    .map_or("", |x| x.name);
                tx.execute(
                    "INSERT INTO schema_migrations (version, name, applied_at) VALUES (?1, ?2, ?3)",
                    params![version, name, wall_clock_ms()],
                )?;
            }
            tx.commit()?;
        }
        Ok(())
    }

    /// SQLite only: how long a write waits for another writer.
    fn set_busy_timeout(&self, timeout: Duration) -> Result<()> {
        if let Some(c) = self.conn.as_sqlite() {
            c.busy_timeout(timeout)?;
        }
        Ok(())
    }

    /// SQLite only: enforce foreign keys (off while a migration rebuilds
    /// tables).
    fn set_foreign_keys(&self, on: bool) -> Result<()> {
        if let Some(c) = self.conn.as_sqlite() {
            c.pragma_update(None, "foreign_keys", if on { "ON" } else { "OFF" })?;
        }
        Ok(())
    }

    fn apply_migration(&mut self, m: &migrations::Migration) -> Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS schema_migrations (
                 version    INTEGER PRIMARY KEY,
                 name       TEXT NOT NULL DEFAULT '',
                 applied_at INTEGER NOT NULL
             );",
        )?;
        // Re-check inside the write lock: another process may have migrated.
        let now_version = check_not_too_new(read_schema_version(&tx)?)?;
        if now_version >= m.version {
            return Ok(());
        }
        tx.execute_batch(m.sql)?;
        if m.rebuilds_tables {
            let broken: i64 =
                tx.query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", (), |r| {
                    r.get(0)
                })?;
            if broken != 0 {
                return Err(StoreError::Corrupt(format!(
                    "migration {} would leave {broken} broken reference(s); nothing was changed",
                    m.version
                )));
            }
        }
        tx.execute(
            "INSERT INTO schema_migrations (version, name, applied_at) VALUES (?1, ?2, ?3)",
            params![m.version, m.name, wall_clock_ms()],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Highest applied migration version (0 for an empty database).
    pub fn schema_version(&self) -> Result<u32> {
        check_not_too_new(read_schema_version(&self.conn)?)
    }

    /// Applied migration versions, ascending.
    pub fn applied_migrations(&self) -> Result<Vec<u32>> {
        let mut stmt = self
            .conn
            .prepare("SELECT version FROM schema_migrations ORDER BY version")?;
        let rows = stmt.query_map((), |r| r.get(0))?;
        Ok(rows.collect::<db::Result<Vec<u32>>>()?)
    }

    /// Create a run, or return the existing run with the same workflow and key.
    ///
    /// Run keys are unique per workflow. Reusing a key with a different
    /// snapshot, trigger or logical interval is a [`StoreError::Conflict`].
    pub fn create_run(&mut self, new: &NewRun, now: UnixMillis) -> Result<CreatedRun> {
        self.create_run_with_params(new, None, now)
    }

    /// Like [`Store::create_run`], recording the run's parameters as a JSON
    /// object (RF-119). Reusing a key with different parameters is a
    /// [`StoreError::Conflict`].
    pub fn create_run_with_params(
        &mut self,
        new: &NewRun,
        params: Option<&str>,
        now: UnixMillis,
    ) -> Result<CreatedRun> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let created = create_run_in(&tx, &self.actor, new, params, now)?;
        tx.commit()?;
        Ok(created)
    }

    /// The output of a task instance, if its succeeded attempt reported one.
    pub fn output(&self, run_id: &str, task_id: &str) -> Result<Option<TaskOutput>> {
        Ok(self
            .conn
            .query_row(
                "SELECT run_id, task_id, attempt_id, value, created_at FROM task_output
                 WHERE run_id = ?1 AND task_id = ?2",
                [run_id, task_id],
                output_from_row,
            )
            .optional()?)
    }

    /// Every output of a run, ordered by task ID.
    pub fn outputs(&self, run_id: &str) -> Result<Vec<TaskOutput>> {
        let mut stmt = self.conn.prepare(
            "SELECT run_id, task_id, attempt_id, value, created_at FROM task_output
             WHERE run_id = ?1 ORDER BY task_id",
        )?;
        let rows = stmt.query_map([run_id], output_from_row)?;
        Ok(rows.collect::<db::Result<Vec<_>>>()?)
    }

    /// A run by ID.
    pub fn run(&self, run_id: &str) -> Result<Option<RunRecord>> {
        Ok(self
            .conn
            .query_row(
                &format!("{RUN_SELECT} WHERE run_id = ?1"),
                [run_id],
                run_from_row,
            )
            .optional()?)
    }

    /// A run by workflow and run key.
    pub fn run_by_key(&self, workflow: &str, run_key: &str) -> Result<Option<RunRecord>> {
        Ok(self
            .conn
            .query_row(
                &format!("{RUN_SELECT} WHERE workflow = ?1 AND run_key = ?2"),
                [workflow, run_key],
                run_from_row,
            )
            .optional()?)
    }

    /// The run holding a workflow's logical key, whichever trigger created
    /// it (RF-102).
    pub fn run_by_logical_start(
        &self,
        workflow: &str,
        logical_start: UnixMillis,
    ) -> Result<Option<RunRecord>> {
        Ok(self
            .conn
            .query_row(
                &format!("{RUN_SELECT} WHERE workflow = ?1 AND logical_start = ?2"),
                params![workflow, logical_start.0],
                run_from_row,
            )
            .optional()?)
    }

    /// Runs, newest first, optionally for one workflow, at most `limit`.
    pub fn runs(&self, workflow: Option<&str>, limit: u32) -> Result<Vec<RunRecord>> {
        let mut stmt = self.conn.prepare(&format!(
            "{RUN_SELECT} WHERE (?1 IS NULL OR workflow = ?1)
             ORDER BY created_at DESC, rowid DESC LIMIT ?2"
        ))?;
        let rows = stmt.query_map(params![workflow, limit], run_from_row)?;
        Ok(rows.collect::<db::Result<Vec<_>>>()?)
    }

    /// Runs of the workflow versions in `projects` (RF-105 part 8,
    /// ADR-035), newest first, optionally narrowed to one workflow; an
    /// empty allowlist matches no run.
    pub fn runs_in_projects(
        &self,
        projects: &[String],
        workflow: Option<&str>,
        limit: u32,
    ) -> Result<Vec<RunRecord>> {
        if projects.is_empty() {
            return Ok(Vec::new());
        }
        let marks: Vec<String> = (1..=projects.len()).map(|i| format!("?{i}")).collect();
        let workflow_at = projects.len() + 1;
        let limit_at = projects.len() + 2;
        let mut bound: Vec<&dyn crate::db::ToParamDyn> = projects
            .iter()
            .map(|p| p as &dyn crate::db::ToParamDyn)
            .collect();
        bound.push(&workflow);
        bound.push(&limit);
        let mut stmt = self.conn.prepare(&format!(
            "{RUN_SELECT} WHERE version_id IN (
                 SELECT version_id FROM workflow_version WHERE project IN ({})
             ) AND (?{workflow_at} IS NULL OR workflow = ?{workflow_at})
             ORDER BY created_at DESC, rowid DESC LIMIT ?{limit_at}",
            marks.join(", ")
        ))?;
        let rows = stmt.query_map(bound.as_slice(), run_from_row)?;
        Ok(rows.collect::<db::Result<Vec<_>>>()?)
    }

    /// Runs the scheduler still drives (`queued` or `running`), oldest first.
    /// Runs in `needs_review` wait for an operator and are not included.
    pub fn active_runs(&self) -> Result<Vec<RunRecord>> {
        let mut stmt = self.conn.prepare(&format!(
            "{RUN_SELECT} WHERE state IN ('queued', 'running')
             ORDER BY created_at, rowid"
        ))?;
        let rows = stmt.query_map((), run_from_row)?;
        Ok(rows.collect::<db::Result<Vec<_>>>()?)
    }

    /// Runs that are not terminal (`queued`, `running` or `needs_review`),
    /// oldest first.
    pub fn open_runs(&self) -> Result<Vec<RunRecord>> {
        let mut stmt = self.conn.prepare(&format!(
            "{RUN_SELECT} WHERE state IN ('queued', 'running', 'needs_review')
             ORDER BY created_at, rowid"
        ))?;
        let rows = stmt.query_map((), run_from_row)?;
        Ok(rows.collect::<db::Result<Vec<_>>>()?)
    }

    /// Runs that ended terminal with a hook row that can still move
    /// (`succeeded` or `failed`, with a hook row `pending`, `ready`,
    /// `running` or `retry_wait`), oldest first (RF-112, ADR-032). A run's
    /// `@on_finish` waits here while the outcome hook runs; a `canceled` run
    /// fires no hook, so it is never listed.
    pub fn open_hook_runs(&self) -> Result<Vec<RunRecord>> {
        let mut stmt = self.conn.prepare(&format!(
            "{RUN_SELECT} WHERE state IN ('succeeded', 'failed') AND EXISTS (
                 SELECT 1 FROM task_instance t
                 WHERE t.run_id = run.run_id
                   AND t.task_id IN ('@on_success', '@on_failure', '@on_finish')
                   AND t.state IN ('pending', 'ready', 'running', 'retry_wait'))
             ORDER BY ended_at, rowid"
        ))?;
        let rows = stmt.query_map((), run_from_row)?;
        Ok(rows.collect::<db::Result<Vec<_>>>()?)
    }

    /// Record a hook of a run under its reserved task ID (RF-112, ADR-032):
    /// a `ready` row, or a `pending` one for `@on_finish` while the outcome
    /// hook runs. Returns `false` and changes nothing if the row already
    /// exists, so a hook is recorded once per run. The run's state is not
    /// touched: a run that has ended stays ended.
    pub fn fire_hook(
        &mut self,
        run_id: &str,
        task_id: &str,
        state: TaskState,
        max_attempts: u32,
        now: UnixMillis,
    ) -> Result<bool> {
        if !matches!(state, TaskState::Pending | TaskState::Ready) {
            return Err(StoreError::Conflict(format!(
                "a hook starts pending or ready, not {state}"
            )));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let inserted = tx.execute(
            "INSERT INTO task_instance (run_id, task_id, state, max_attempts, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT (run_id, task_id) DO NOTHING",
            params![run_id, task_id, state.as_str(), max_attempts, now.0],
        )? > 0;
        if inserted {
            let detail = format!("hook fired ({})", state.as_str());
            insert_event(
                &tx,
                &EventInput {
                    task_id: Some(task_id),
                    kind: "hook",
                    to_state: Some(state.as_str()),
                    detail: Some(&detail),
                    ..EventInput::new(run_id, &self.actor, now)
                },
            )?;
        }
        tx.commit()?;
        Ok(inserted)
    }

    /// The pipeline text a run was created from.
    pub fn snapshot(&self, run_id: &str) -> Result<Option<String>> {
        Ok(self
            .conn
            .query_row(
                "SELECT v.snapshot FROM run r
                 JOIN workflow_version v ON v.version_id = r.version_id
                 WHERE r.run_id = ?1",
                [run_id],
                |r| r.get(0),
            )
            .optional()?)
    }

    /// The project of the workflow version a run ran (RF-105 part 8,
    /// ADR-035); `None` when no such run exists.
    pub fn run_project(&self, run_id: &str) -> Result<Option<String>> {
        Ok(self
            .conn
            .query_row(
                "SELECT v.project FROM run r
                 JOIN workflow_version v ON v.version_id = r.version_id
                 WHERE r.run_id = ?1",
                [run_id],
                |r| r.get(0),
            )
            .optional()?)
    }

    /// The project carried by the newest stored version of `workflow`
    /// (RF-105 part 8, ADR-035); `None` when the workflow has no version.
    pub fn workflow_project(&self, workflow: &str) -> Result<Option<String>> {
        Ok(self
            .conn
            .query_row(
                "SELECT project FROM workflow_version
                 WHERE workflow = ?1 ORDER BY version_id DESC LIMIT 1",
                [workflow],
                |r| r.get(0),
            )
            .optional()?)
    }

    /// Task instances of a run, ordered by task ID.
    pub fn tasks(&self, run_id: &str) -> Result<Vec<TaskRecord>> {
        let mut stmt = self
            .conn
            .prepare(&format!("{TASK_SELECT} WHERE run_id = ?1 ORDER BY task_id"))?;
        let rows = stmt.query_map([run_id], task_from_row)?;
        Ok(rows.collect::<db::Result<Vec<_>>>()?)
    }

    /// One task instance.
    pub fn task(&self, run_id: &str, task_id: &str) -> Result<Option<TaskRecord>> {
        Ok(self
            .conn
            .query_row(
                &format!("{TASK_SELECT} WHERE run_id = ?1 AND task_id = ?2"),
                [run_id, task_id],
                task_from_row,
            )
            .optional()?)
    }

    /// Attempts of a run, in claim order.
    pub fn attempts(&self, run_id: &str) -> Result<Vec<AttemptRecord>> {
        let mut stmt = self.conn.prepare(&format!(
            "{ATTEMPT_SELECT} WHERE run_id = ?1 ORDER BY attempt_id"
        ))?;
        let rows = stmt.query_map([run_id], attempt_from_row)?;
        Ok(rows.collect::<db::Result<Vec<_>>>()?)
    }

    /// One attempt by ID.
    pub fn attempt(&self, attempt_id: i64) -> Result<Option<AttemptRecord>> {
        Ok(self
            .conn
            .query_row(
                &format!("{ATTEMPT_SELECT} WHERE attempt_id = ?1"),
                [attempt_id],
                attempt_from_row,
            )
            .optional()?)
    }

    /// When the task instance's first attempt was claimed, or `None` if it
    /// has no attempt yet. A sensor's wait bound is measured from here
    /// (RF-104), so it survives a restart and another worker.
    pub fn first_attempt_start(&self, run_id: &str, task_id: &str) -> Result<Option<UnixMillis>> {
        let at: Option<i64> = self.conn.query_row(
            "SELECT MIN(started_at) FROM attempt WHERE run_id = ?1 AND task_id = ?2",
            [run_id, task_id],
            |r| r.get(0),
        )?;
        Ok(at.map(UnixMillis))
    }

    /// Every attempt still marked `running`, in claim order.
    pub fn running_attempts(&self) -> Result<Vec<AttemptRecord>> {
        let mut stmt = self.conn.prepare(&format!(
            "{ATTEMPT_SELECT} WHERE state = 'running' ORDER BY attempt_id"
        ))?;
        let rows = stmt.query_map((), attempt_from_row)?;
        Ok(rows.collect::<db::Result<Vec<_>>>()?)
    }

    /// The event log of a run, oldest first.
    pub fn events(&self, run_id: &str) -> Result<Vec<EventRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT event_id, run_id, task_id, attempt_id, at, actor, kind,
                    from_state, to_state, detail
             FROM event WHERE run_id = ?1 ORDER BY event_id",
        )?;
        let rows = stmt.query_map([run_id], |r| {
            Ok(EventRecord {
                event_id: r.get(0)?,
                run_id: r.get(1)?,
                task_id: r.get(2)?,
                attempt_id: r.get(3)?,
                at: UnixMillis(r.get(4)?),
                actor: r.get(5)?,
                kind: r.get(6)?,
                from_state: r.get(7)?,
                to_state: r.get(8)?,
                detail: r.get(9)?,
            })
        })?;
        Ok(rows.collect::<db::Result<Vec<_>>>()?)
    }

    /// Compare-and-set a task's state.
    ///
    /// Fails with [`StoreError::Conflict`] if the task is not in `from`, and
    /// with [`StoreError::InvalidTransition`] if `from -> to` is not allowed.
    /// A task enters `running` only through [`Store::claim`] and leaves it
    /// only through [`Store::finish_attempt`], so either side being `running`
    /// is an [`StoreError::InvalidTransition`] here.
    pub fn transition_task(&mut self, t: &TaskTransition<'_>, now: UnixMillis) -> Result<()> {
        self.transition_task_checked(t, now, false)
    }

    /// Like [`Store::transition_task`], and also fail with
    /// [`StoreError::AttemptsExhausted`] unless the task has an attempt
    /// left, checked in the same transaction (an operator retry, RF-007).
    pub fn transition_task_with_attempt_left(
        &mut self,
        t: &TaskTransition<'_>,
        now: UnixMillis,
    ) -> Result<()> {
        self.transition_task_checked(t, now, true)
    }

    fn transition_task_checked(
        &mut self,
        t: &TaskTransition<'_>,
        now: UnixMillis,
        need_attempt_left: bool,
    ) -> Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current = current_task_state(&tx, t.run_id, t.task_id)?;
        check_task_change(t.run_id, t.task_id, current, t.from, t.to)?;
        if need_attempt_left {
            let (attempts, max_attempts): (u32, u32) = tx.query_row(
                "SELECT attempts, max_attempts FROM task_instance
                 WHERE run_id = ?1 AND task_id = ?2",
                [t.run_id, t.task_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            if attempts >= max_attempts {
                return Err(StoreError::AttemptsExhausted {
                    task_id: t.task_id.to_owned(),
                    max_attempts,
                });
            }
        }
        if t.from == TaskState::Running || t.to == TaskState::Running {
            return Err(StoreError::InvalidTransition {
                subject: format!(
                    "task {}/{} (use claim to start and finish_attempt to end an attempt)",
                    t.run_id, t.task_id
                ),
                from: t.from.to_string(),
                to: t.to.to_string(),
            });
        }
        tx.execute(
            "UPDATE task_instance SET state = ?3, eligible_at = ?4, updated_at = ?5
             WHERE run_id = ?1 AND task_id = ?2",
            params![
                t.run_id,
                t.task_id,
                t.to.as_str(),
                t.eligible_at.map(|e| e.0),
                now.0
            ],
        )?;
        insert_event(
            &tx,
            &EventInput {
                task_id: Some(t.task_id),
                kind: "task_state",
                from_state: Some(t.from.as_str()),
                to_state: Some(t.to.as_str()),
                detail: Some(t.reason),
                ..EventInput::new(t.run_id, &self.actor, now)
            },
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Compare-and-set a run's state. Moving to `running` sets `started_at`
    /// (first time only); moving to a terminal state sets `ended_at`.
    pub fn transition_run(
        &mut self,
        run_id: &str,
        from: RunState,
        to: RunState,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current = current_run_state(&tx, run_id)?;
        if current != from {
            return Err(StoreError::Conflict(format!(
                "run {run_id} is {current}, expected {from}"
            )));
        }
        if !from.can_transition_to(to) {
            return Err(StoreError::InvalidTransition {
                subject: format!("run {run_id}"),
                from: from.to_string(),
                to: to.to_string(),
            });
        }
        tx.execute(
            "UPDATE run SET state = ?2,
                 started_at = CASE WHEN ?2 = 'running' AND started_at IS NULL
                                   THEN ?3 ELSE started_at END,
                 ended_at = CASE WHEN ?4 = 1 THEN ?3 ELSE ended_at END
             WHERE run_id = ?1",
            params![run_id, to.as_str(), now.0, to.is_terminal()],
        )?;
        insert_event(
            &tx,
            &EventInput {
                kind: "run_state",
                from_state: Some(from.as_str()),
                to_state: Some(to.as_str()),
                ..EventInput::new(run_id, &self.actor, now)
            },
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Claim a `ready` task: create a `running` attempt with a lease and a new
    /// fence, and move the task to `running`, atomically.
    ///
    /// Of two concurrent claims on the same task exactly one succeeds; the
    /// other fails with [`StoreError::Conflict`].
    pub fn claim(
        &mut self,
        run_id: &str,
        task_id: &str,
        worker_id: &str,
        lease_until: UnixMillis,
        now: UnixMillis,
    ) -> Result<Claim> {
        self.claim_limited(run_id, task_id, worker_id, lease_until, now, None)
    }

    /// Like [`Store::claim`], and also refuse with
    /// [`StoreError::LimitReached`] when `max_concurrency` attempts of this
    /// task (its mapped copies included) already run across the runs of the
    /// pipeline, counted in the same transaction (RF-115).
    pub fn claim_limited(
        &mut self,
        run_id: &str,
        task_id: &str,
        worker_id: &str,
        lease_until: UnixMillis,
        now: UnixMillis,
        max_concurrency: Option<u32>,
    ) -> Result<Claim> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row: Option<(String, u32, u32, i64)> = tx
            .query_row(
                "SELECT state, attempts, max_attempts, fence FROM task_instance
                 WHERE run_id = ?1 AND task_id = ?2",
                [run_id, task_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        let (state, attempts, max_attempts, fence) =
            row.ok_or_else(|| StoreError::NotFound(format!("task {run_id}/{task_id}")))?;
        if state != TaskState::Ready.as_str() {
            return Err(StoreError::Conflict(format!(
                "task {run_id}/{task_id} is {state}, not ready"
            )));
        }
        if attempts >= max_attempts {
            return Err(StoreError::AttemptsExhausted {
                task_id: task_id.to_owned(),
                max_attempts,
            });
        }
        if let Some(limit) = max_concurrency {
            let base = base_task_id(task_id);
            // Running attempts mirror running task instances (claim and
            // finish change both together), and `attempt_by_state` keeps
            // this count independent of how much history is stored.
            let running: u32 = tx.query_row(
                "SELECT COUNT(*) FROM attempt a
                 JOIN run r ON r.run_id = a.run_id
                 WHERE a.state = 'running'
                   AND r.workflow = (SELECT workflow FROM run WHERE run_id = ?1)
                   AND (a.task_id = ?2 OR substr(a.task_id, 1, length(?2) + 1) = ?2 || '[')",
                [run_id, base],
                |r| r.get(0),
            )?;
            if running >= limit {
                return Err(StoreError::LimitReached(format!(
                    "task `{base}` already has {running} running attempt(s) (max_concurrency {limit})"
                )));
            }
        }
        let number = attempts + 1;
        let fence = fence + 1;
        tx.execute(
            "UPDATE task_instance SET state = 'running', attempts = ?3, fence = ?4,
                 eligible_at = NULL, updated_at = ?5
             WHERE run_id = ?1 AND task_id = ?2",
            params![run_id, task_id, number, fence, now.0],
        )?;
        let attempt_id: i64 = tx.query_row(
            "INSERT INTO attempt (run_id, task_id, number, fence, worker_id, state,
                                  lease_expires_at, started_at)
             VALUES (?1, ?2, ?3, ?4, ?5, 'running', ?6, ?7)
             RETURNING attempt_id",
            params![
                run_id,
                task_id,
                number,
                fence,
                worker_id,
                lease_until.0,
                now.0
            ],
            |r| r.get(0),
        )?;
        let detail = format!("attempt {number} fence {fence} worker {worker_id}");
        insert_event(
            &tx,
            &EventInput {
                task_id: Some(task_id),
                attempt_id: Some(attempt_id),
                kind: "claim",
                from_state: Some(TaskState::Ready.as_str()),
                to_state: Some(TaskState::Running.as_str()),
                detail: Some(&detail),
                ..EventInput::new(run_id, &self.actor, now)
            },
        )?;
        tx.commit()?;
        Ok(Claim {
            attempt_id,
            number,
            fence,
        })
    }

    /// Extend the lease of a running attempt. Returns `false` (and changes
    /// nothing) if the attempt is no longer current.
    pub fn heartbeat(
        &mut self,
        attempt_id: i64,
        fence: i64,
        lease_until: UnixMillis,
    ) -> Result<bool> {
        // Under the write lock, like every write that races with lease
        // expiry: on PostgreSQL a plain UPDATE would not wait for it.
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let n = tx.execute(
            "UPDATE attempt SET lease_expires_at = ?3
             WHERE attempt_id = ?1 AND fence = ?2 AND state = 'running'
               AND fence = (SELECT t.fence FROM task_instance t
                            WHERE t.run_id = attempt.run_id AND t.task_id = attempt.task_id
                              AND t.state = 'running')",
            params![attempt_id, fence, lease_until.0],
        )?;
        tx.commit()?;
        Ok(n == 1)
    }

    /// Record how an attempt ended and move its task, if the attempt is still
    /// current (running, matching fence). Otherwise record a `stale_result`
    /// event and return [`FinishOutcome::Stale`].
    ///
    /// A [`AttemptState::Lost`] finish also advances the task's fence, so a
    /// result arriving later from the lost process is rejected.
    pub fn finish_attempt(
        &mut self,
        attempt_id: i64,
        fence: i64,
        finish: &Finish,
        now: UnixMillis,
    ) -> Result<FinishOutcome> {
        self.finish_checked(attempt_id, fence, finish, Produced::NONE, now, false)
    }

    /// Like [`Store::finish_attempt`], also storing `output` (JSON text, at
    /// most [`MAX_OUTPUT_BYTES`]) in the same transaction when the task
    /// becomes `succeeded` (RF-111). The caller validates the JSON; an
    /// output on any other outcome is ignored.
    pub fn finish_attempt_with_output(
        &mut self,
        attempt_id: i64,
        fence: i64,
        finish: &Finish,
        output: Option<&str>,
        now: UnixMillis,
    ) -> Result<FinishOutcome> {
        if output.is_some_and(|o| o.is_empty() || o.len() > MAX_OUTPUT_BYTES) {
            return Err(StoreError::Conflict(format!(
                "an output must be 1 to {MAX_OUTPUT_BYTES} bytes"
            )));
        }
        self.finish_checked(
            attempt_id,
            fence,
            finish,
            Produced {
                output,
                produces: &[],
            },
            now,
            false,
        )
    }

    /// Like [`Store::finish_attempt_with_output`], also recording one
    /// dataset event per name in `produces` in the same transaction when the
    /// task becomes `succeeded` (RF-121).
    pub fn finish_attempt_producing(
        &mut self,
        attempt_id: i64,
        fence: i64,
        finish: &Finish,
        output: Option<&str>,
        produces: &[String],
        now: UnixMillis,
    ) -> Result<FinishOutcome> {
        if output.is_some_and(|o| o.is_empty() || o.len() > MAX_OUTPUT_BYTES) {
            return Err(StoreError::Conflict(format!(
                "an output must be 1 to {MAX_OUTPUT_BYTES} bytes"
            )));
        }
        self.finish_checked(
            attempt_id,
            fence,
            finish,
            Produced { output, produces },
            now,
            false,
        )
    }

    /// Finish an attempt as lost because its lease expired, checking in the
    /// same transaction that it is still current and that its lease ended
    /// before `now`. If either check fails (a result or heartbeat won the
    /// race) nothing is written, not even an event, and the call returns
    /// [`FinishOutcome::Stale`]. `finish.attempt_state` must be `lost`.
    pub fn expire_attempt(
        &mut self,
        attempt_id: i64,
        fence: i64,
        finish: &Finish,
        now: UnixMillis,
    ) -> Result<FinishOutcome> {
        if finish.attempt_state != AttemptState::Lost {
            return Err(StoreError::InvalidTransition {
                subject: format!("attempt {attempt_id} expiry"),
                from: AttemptState::Running.to_string(),
                to: finish.attempt_state.to_string(),
            });
        }
        self.finish_checked(attempt_id, fence, finish, Produced::NONE, now, true)
    }

    fn finish_checked(
        &mut self,
        attempt_id: i64,
        fence: i64,
        finish: &Finish,
        produced: Produced<'_>,
        now: UnixMillis,
        only_if_expired: bool,
    ) -> Result<FinishOutcome> {
        let Produced { output, produces } = produced;
        if !finish.attempt_state.allows_task_outcome(finish.task_state) {
            return Err(StoreError::InvalidTransition {
                subject: format!(
                    "attempt {attempt_id} ending {} (task outcome)",
                    finish.attempt_state
                ),
                from: TaskState::Running.to_string(),
                to: finish.task_state.to_string(),
            });
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row: Option<(String, String, String, i64, String, i64, i64)> = tx
            .query_row(
                "SELECT a.run_id, a.task_id, a.state, a.fence, t.state, t.fence, a.lease_expires_at
                 FROM attempt a
                 JOIN task_instance t ON t.run_id = a.run_id AND t.task_id = a.task_id
                 WHERE a.attempt_id = ?1",
                [attempt_id],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                    ))
                },
            )
            .optional()?;
        let (run_id, task_id, attempt_state, attempt_fence, task_state, task_fence, lease) =
            row.ok_or_else(|| StoreError::NotFound(format!("attempt {attempt_id}")))?;

        let current = attempt_state == AttemptState::Running.as_str()
            && attempt_fence == fence
            && task_fence == fence
            && task_state == TaskState::Running.as_str();
        if only_if_expired && !(current && lease < now.0) {
            // Nothing to expire: the attempt finished or renewed its lease.
            return Ok(FinishOutcome::Stale);
        }
        if !current {
            let detail = format!(
                "fence {fence}, current fence {task_fence}, attempt {attempt_state}, task {task_state}"
            );
            insert_event(
                &tx,
                &EventInput {
                    task_id: Some(&task_id),
                    attempt_id: Some(attempt_id),
                    kind: "stale_result",
                    to_state: Some(finish.attempt_state.as_str()),
                    detail: Some(&detail),
                    ..EventInput::new(&run_id, &self.actor, now)
                },
            )?;
            tx.commit()?;
            return Ok(FinishOutcome::Stale);
        }
        check_task_change(
            &run_id,
            &task_id,
            TaskState::Running,
            TaskState::Running,
            finish.task_state,
        )?;
        tx.execute(
            "UPDATE attempt SET state = ?2, ended_at = ?3, exit_code = ?4, error = ?5
             WHERE attempt_id = ?1",
            params![
                attempt_id,
                finish.attempt_state.as_str(),
                now.0,
                finish.exit_code,
                finish.error
            ],
        )?;
        let new_fence = if finish.attempt_state == AttemptState::Lost {
            task_fence + 1
        } else {
            task_fence
        };
        tx.execute(
            "UPDATE task_instance SET state = ?3, eligible_at = ?4, fence = ?5, updated_at = ?6
             WHERE run_id = ?1 AND task_id = ?2",
            params![
                run_id,
                task_id,
                finish.task_state.as_str(),
                finish.eligible_at.map(|e| e.0),
                new_fence,
                now.0
            ],
        )?;
        if let Some(value) = output
            && finish.task_state == TaskState::Succeeded
        {
            tx.execute(
                "INSERT INTO task_output (run_id, task_id, attempt_id, value, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT (run_id, task_id) DO UPDATE SET
                     attempt_id = excluded.attempt_id, value = excluded.value,
                     created_at = excluded.created_at",
                params![run_id, task_id, attempt_id, value, now.0],
            )?;
        }
        if finish.task_state == TaskState::Succeeded && !produces.is_empty() {
            datasets::insert_dataset_events(&tx, &run_id, &task_id, produces, now)?;
        }
        let mut detail = finish.attempt_state.as_str().to_owned();
        if let Some(code) = finish.exit_code {
            detail.push_str(&format!("; exit {code}"));
        }
        if let Some(err) = &finish.error {
            detail.push_str("; ");
            detail.push_str(err);
        }
        insert_event(
            &tx,
            &EventInput {
                task_id: Some(&task_id),
                attempt_id: Some(attempt_id),
                kind: "attempt_finished",
                from_state: Some(TaskState::Running.as_str()),
                to_state: Some(finish.task_state.as_str()),
                detail: Some(&detail),
                ..EventInput::new(&run_id, &self.actor, now)
            },
        )?;
        tx.commit()?;
        Ok(FinishOutcome::Accepted)
    }

    /// Move a `queued` run to `running` if its pipeline has fewer than
    /// `max_active_runs` active runs (`running` or `needs_review`) and no
    /// older queued run of the pipeline is waiting, checked and applied in
    /// one transaction (RF-115). `None` means no limit, but the run still
    /// waits behind older queued runs of the pipeline only when a limit is
    /// set.
    pub fn admit_run(
        &mut self,
        run_id: &str,
        max_active_runs: Option<u32>,
        now: UnixMillis,
    ) -> Result<Admission> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row: Option<(String, String, bool, i64, i64)> = tx
            .query_row(
                "SELECT workflow, state, cancel_requested, created_at, rowid
                 FROM run WHERE run_id = ?1",
                [run_id],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get::<_, i64>(2)? != 0,
                        r.get(3)?,
                        r.get(4)?,
                    ))
                },
            )
            .optional()?;
        let (workflow, state, cancel_requested, created_at, rowid) =
            row.ok_or_else(|| StoreError::NotFound(format!("run {run_id}")))?;
        if state != RunState::Queued.as_str() {
            return Ok(Admission::NotQueued);
        }
        if cancel_requested {
            return Ok(Admission::CancelRequested);
        }
        if let Some(limit) = max_active_runs {
            let active: u32 = tx.query_row(
                "SELECT COUNT(*) FROM run
                 WHERE workflow = ?1 AND state IN ('running', 'needs_review')",
                [&workflow],
                |r| r.get(0),
            )?;
            if active >= limit {
                return Ok(Admission::Waiting(WaitReason::AtLimit { active, limit }));
            }
            let older: bool = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM run
                     WHERE workflow = ?1 AND state = 'queued' AND cancel_requested = 0
                       AND (created_at < ?2 OR (created_at = ?2 AND rowid < ?3)))",
                params![workflow, created_at, rowid],
                |r| r.get(0),
            )?;
            if older {
                return Ok(Admission::Waiting(WaitReason::BehindOlderRun));
            }
        }
        tx.execute(
            "UPDATE run SET state = 'running', started_at = COALESCE(started_at, ?2)
             WHERE run_id = ?1",
            params![run_id, now.0],
        )?;
        let detail = match max_active_runs {
            Some(limit) => format!("admitted (max_active_runs {limit})"),
            None => "admitted".to_owned(),
        };
        insert_event(
            &tx,
            &EventInput {
                kind: "run_state",
                from_state: Some(RunState::Queued.as_str()),
                to_state: Some(RunState::Running.as_str()),
                detail: Some(&detail),
                ..EventInput::new(run_id, &self.actor, now)
            },
        )?;
        tx.commit()?;
        Ok(Admission::Admitted)
    }

    /// Expand a `pending` mapped task, in one transaction (RF-117): create
    /// its copies (each `ready`, with `max_attempts`) and move it to
    /// `mapped`, or move it to `skipped` or `failed`. Fails with
    /// [`StoreError::Conflict`] if the task is no longer `pending`.
    pub fn expand_task(
        &mut self,
        run_id: &str,
        task_id: &str,
        expansion: Expansion<'_>,
        max_attempts: u32,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current = current_task_state(&tx, run_id, task_id)?;
        if current != TaskState::Pending {
            return Err(StoreError::Conflict(format!(
                "task {run_id}/{task_id} is {current}, expected pending"
            )));
        }
        let set = |to: TaskState| -> Result<()> {
            tx.execute(
                "UPDATE task_instance SET state = ?3, updated_at = ?4
                 WHERE run_id = ?1 AND task_id = ?2",
                params![run_id, task_id, to.as_str(), now.0],
            )?;
            Ok(())
        };
        let event = |from: TaskState, to: TaskState, detail: &str| -> Result<()> {
            insert_event(
                &tx,
                &EventInput {
                    task_id: Some(task_id),
                    kind: "task_state",
                    from_state: Some(from.as_str()),
                    to_state: Some(to.as_str()),
                    detail: Some(detail),
                    ..EventInput::new(run_id, &self.actor, now)
                },
            )
        };
        match expansion {
            Expansion::Copies(n) => {
                for i in 0..n {
                    tx.execute(
                        "INSERT INTO task_instance (run_id, task_id, state, max_attempts, updated_at)
                         VALUES (?1, ?2, 'ready', ?3, ?4)",
                        params![run_id, copy_task_id(task_id, i), max_attempts.max(1), now.0],
                    )?;
                }
                set(TaskState::Mapped)?;
                event(
                    TaskState::Pending,
                    TaskState::Mapped,
                    &format!("expanded into {n} cop{}", if n == 1 { "y" } else { "ies" }),
                )?;
            }
            Expansion::Empty => {
                set(TaskState::Skipped)?;
                event(
                    TaskState::Pending,
                    TaskState::Skipped,
                    "no elements to map over (an empty list, or the listing task was skipped)",
                )?;
            }
            Expansion::UpstreamFailed => {
                set(TaskState::UpstreamFailed)?;
                event(
                    TaskState::Pending,
                    TaskState::UpstreamFailed,
                    "the task it maps over failed",
                )?;
            }
            Expansion::Fail(reason) => {
                set(TaskState::Failed)?;
                event(TaskState::Pending, TaskState::Mapped, "expanding")?;
                event(TaskState::Mapped, TaskState::Failed, reason)?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Durably request cancellation of a run. Returns `false` if the run is
    /// already terminal.
    pub fn request_cancel(&mut self, run_id: &str, now: UnixMillis) -> Result<bool> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let state = current_run_state(&tx, run_id)?;
        if state.is_terminal() {
            return Ok(false);
        }
        tx.execute(
            "UPDATE run SET cancel_requested = 1 WHERE run_id = ?1",
            [run_id],
        )?;
        insert_event(
            &tx,
            &EventInput {
                kind: "cancel_requested",
                ..EventInput::new(run_id, &self.actor, now)
            },
        )?;
        tx.commit()?;
        Ok(true)
    }

    /// Durably start a run's timeout (RF-003, ADR-027). Only a `running`
    /// run with no cancel request yet gets the flag and a `run_timeout`
    /// event; returns `false` otherwise, changing nothing.
    pub fn request_timeout(&mut self, run_id: &str, now: UnixMillis, detail: &str) -> Result<bool> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let state = current_run_state(&tx, run_id)?;
        if state != RunState::Running {
            return Ok(false);
        }
        let requested: bool = tx.query_row(
            "SELECT cancel_requested FROM run WHERE run_id = ?1",
            [run_id],
            |r| r.get::<_, i64>(0),
        )? != 0;
        if requested {
            return Ok(false);
        }
        tx.execute(
            "UPDATE run SET cancel_requested = 1 WHERE run_id = ?1",
            [run_id],
        )?;
        insert_event(
            &tx,
            &EventInput {
                kind: "run_timeout",
                detail: Some(detail),
                ..EventInput::new(run_id, &self.actor, now)
            },
        )?;
        tx.commit()?;
        Ok(true)
    }

    /// Whether a run's timeout fired: a `run_timeout` event is recorded
    /// (RF-003, ADR-027).
    pub fn timed_out(&self, run_id: &str) -> Result<bool> {
        let found: bool = self.conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM event WHERE run_id = ?1 AND kind = 'run_timeout')",
            [run_id],
            |r| r.get(0),
        )?;
        Ok(found)
    }
}

const RUN_SELECT: &str = "SELECT run_id, workflow, version_id, run_key, trigger_kind,
    logical_start, logical_end, state, cancel_requested, created_at, started_at, ended_at,
    params FROM run";

const TASK_SELECT: &str = "SELECT run_id, task_id, state, max_attempts, attempts, fence,
    eligible_at, updated_at FROM task_instance";

const ATTEMPT_SELECT: &str = "SELECT attempt_id, run_id, task_id, number, fence, worker_id,
    state, lease_expires_at, started_at, ended_at, exit_code, error FROM attempt";

fn parsed<T>(row: &Row<'_>, idx: usize, what: &str, parse: fn(&str) -> Option<T>) -> db::Result<T> {
    let s: String = row.get(idx)?;
    parse(&s).ok_or_else(|| DbError::Conversion(format!("column {idx}: unknown {what} `{s}`")))
}

fn opt_ms(row: &Row<'_>, idx: usize) -> db::Result<Option<UnixMillis>> {
    Ok(row.get::<_, Option<i64>>(idx)?.map(UnixMillis))
}

fn run_from_row(r: &Row<'_>) -> db::Result<RunRecord> {
    Ok(RunRecord {
        run_id: r.get(0)?,
        workflow: r.get(1)?,
        version_id: r.get(2)?,
        run_key: r.get(3)?,
        trigger: parsed(r, 4, "trigger", Trigger::parse)?,
        logical_start: opt_ms(r, 5)?,
        logical_end: opt_ms(r, 6)?,
        state: parsed(r, 7, "run state", RunState::parse)?,
        cancel_requested: r.get::<_, i64>(8)? != 0,
        created_at: UnixMillis(r.get(9)?),
        started_at: opt_ms(r, 10)?,
        ended_at: opt_ms(r, 11)?,
        params: r.get(12)?,
    })
}

fn output_from_row(r: &Row<'_>) -> db::Result<TaskOutput> {
    Ok(TaskOutput {
        run_id: r.get(0)?,
        task_id: r.get(1)?,
        attempt_id: r.get(2)?,
        value: r.get(3)?,
        created_at: UnixMillis(r.get(4)?),
    })
}

fn task_from_row(r: &Row<'_>) -> db::Result<TaskRecord> {
    Ok(TaskRecord {
        run_id: r.get(0)?,
        task_id: r.get(1)?,
        state: parsed(r, 2, "task state", TaskState::parse)?,
        max_attempts: r.get(3)?,
        attempts: r.get(4)?,
        fence: r.get(5)?,
        eligible_at: opt_ms(r, 6)?,
        updated_at: UnixMillis(r.get(7)?),
    })
}

fn attempt_from_row(r: &Row<'_>) -> db::Result<AttemptRecord> {
    Ok(AttemptRecord {
        attempt_id: r.get(0)?,
        run_id: r.get(1)?,
        task_id: r.get(2)?,
        number: r.get(3)?,
        fence: r.get(4)?,
        worker_id: r.get(5)?,
        state: parsed(r, 6, "attempt state", AttemptState::parse)?,
        lease_expires_at: UnixMillis(r.get(7)?),
        started_at: UnixMillis(r.get(8)?),
        ended_at: opt_ms(r, 9)?,
        exit_code: r.get(10)?,
        error: r.get(11)?,
    })
}

/// `path` for a `file:` URI: every byte but letters, digits and `/._-~`
/// percent-encoded.
fn uri_path(path: &Path) -> String {
    let mut out = String::new();
    for b in path.as_os_str().as_encoded_bytes() {
        if b.is_ascii_alphanumeric() || b"/._-~".contains(b) {
            out.push(char::from(*b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Highest version in `schema_migrations`, or 0 if the table does not exist.
/// Read as `i64` so an out-of-range value is reported, not a decode error.
fn read_schema_version(conn: &Conn) -> Result<i64> {
    let exists: bool = conn.query_row(
        match conn.engine() {
            Engine::Sqlite => {
                "SELECT EXISTS (SELECT 1 FROM sqlite_master
                                WHERE type = 'table' AND name = 'schema_migrations')"
            }
            Engine::Postgres => "SELECT to_regclass('schema_migrations') IS NOT NULL",
        },
        (),
        |r| r.get(0),
    )?;
    if !exists {
        return Ok(0);
    }
    Ok(conn.query_row(
        "SELECT COALESCE(MAX(version), 0) FROM schema_migrations",
        (),
        |r| r.get(0),
    )?)
}

fn check_not_too_new(version: i64) -> Result<u32> {
    if version < 0 {
        return Err(StoreError::Corrupt(format!(
            "negative schema version {version}"
        )));
    }
    match u32::try_from(version) {
        Ok(v) if v <= LATEST_SCHEMA_VERSION => Ok(v),
        _ => Err(StoreError::SchemaTooNew {
            found: u32::try_from(version).unwrap_or(u32::MAX),
            supported: LATEST_SCHEMA_VERSION,
        }),
    }
}

fn current_task_state(conn: &Conn, run_id: &str, task_id: &str) -> Result<TaskState> {
    let state: Option<String> = conn
        .query_row(
            "SELECT state FROM task_instance WHERE run_id = ?1 AND task_id = ?2",
            [run_id, task_id],
            |r| r.get(0),
        )
        .optional()?;
    let state = state.ok_or_else(|| StoreError::NotFound(format!("task {run_id}/{task_id}")))?;
    TaskState::parse(&state).ok_or_else(|| StoreError::Corrupt(format!("task state `{state}`")))
}

fn current_run_state(conn: &Conn, run_id: &str) -> Result<RunState> {
    let state: Option<String> = conn
        .query_row("SELECT state FROM run WHERE run_id = ?1", [run_id], |r| {
            r.get(0)
        })
        .optional()?;
    let state = state.ok_or_else(|| StoreError::NotFound(format!("run {run_id}")))?;
    RunState::parse(&state).ok_or_else(|| StoreError::Corrupt(format!("run state `{state}`")))
}

fn check_task_change(
    run_id: &str,
    task_id: &str,
    current: TaskState,
    from: TaskState,
    to: TaskState,
) -> Result<()> {
    if current != from {
        return Err(StoreError::Conflict(format!(
            "task {run_id}/{task_id} is {current}, expected {from}"
        )));
    }
    if !from.can_transition_to(to) {
        return Err(StoreError::InvalidTransition {
            subject: format!("task {run_id}/{task_id}"),
            from: from.to_string(),
            to: to.to_string(),
        });
    }
    Ok(())
}

struct EventInput<'a> {
    run_id: &'a str,
    task_id: Option<&'a str>,
    attempt_id: Option<i64>,
    at: UnixMillis,
    actor: &'a str,
    kind: &'a str,
    from_state: Option<&'a str>,
    to_state: Option<&'a str>,
    detail: Option<&'a str>,
}

impl<'a> EventInput<'a> {
    fn new(run_id: &'a str, actor: &'a str, at: UnixMillis) -> Self {
        Self {
            run_id,
            task_id: None,
            attempt_id: None,
            at,
            actor,
            kind: "",
            from_state: None,
            to_state: None,
            detail: None,
        }
    }
}

fn insert_event(conn: &Conn, e: &EventInput<'_>) -> Result<()> {
    conn.execute(
        "INSERT INTO event (run_id, task_id, attempt_id, at, actor, kind,
                            from_state, to_state, detail)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            e.run_id,
            e.task_id,
            e.attempt_id,
            e.at.0,
            e.actor,
            e.kind,
            e.from_state,
            e.to_state,
            e.detail
        ],
    )?;
    Ok(())
}

/// The version row holding exactly `snapshot` for `workflow`, created if
/// missing.
/// The body of [`Store::create_run`], inside a transaction the caller owns.
pub(crate) fn create_run_in(
    tx: &Conn,
    actor: &str,
    new: &NewRun,
    params: Option<&str>,
    now: UnixMillis,
) -> Result<CreatedRun> {
    if new.tasks.iter().any(|t| t.max_attempts == 0) {
        return Err(StoreError::Conflict(
            "max_attempts must be at least 1".to_owned(),
        ));
    }
    type Existing = (
        String,
        String,
        String,
        Option<i64>,
        Option<i64>,
        Option<String>,
    );
    let existing: Option<Existing> = tx
        .query_row(
            "SELECT r.run_id, v.snapshot, r.trigger_kind, r.logical_start, r.logical_end,
                    r.params
             FROM run r
             JOIN workflow_version v ON v.version_id = r.version_id
             WHERE r.workflow = ?1 AND r.run_key = ?2",
            [&new.workflow, &new.run_key],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            },
        )
        .optional()?;
    if let Some((run_id, snapshot, trigger, start, end, stored_params)) = existing {
        let mismatch = if snapshot != new.snapshot {
            Some("a different pipeline")
        } else if trigger != new.trigger.as_str() {
            Some("a different trigger")
        } else if start != new.logical_start.map(|t| t.0) || end != new.logical_end.map(|t| t.0) {
            Some("a different logical interval")
        } else if stored_params.as_deref() != params {
            Some("different parameters")
        } else {
            None
        };
        return match mismatch {
            None => Ok(CreatedRun::Existing(run_id)),
            Some(what) => Err(StoreError::Conflict(format!(
                "run key `{}` of workflow `{}` is already used by run {run_id} with {what}",
                new.run_key, new.workflow
            ))),
        };
    }
    // One run per workflow and logical date, whatever trigger created it
    // (RF-102): a run already holding the logical date counts as this run.
    if let Some(start) = new.logical_start {
        let taken: Option<String> = tx
            .query_row(
                "SELECT run_id FROM run WHERE workflow = ?1 AND logical_start = ?2",
                params![new.workflow, start.0],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(run_id) = taken {
            return Ok(CreatedRun::Existing(run_id));
        }
    }

    let version_id = version_for(tx, &new.workflow, &new.snapshot, &new.project, now)?;

    let run_id = new_run_id();
    tx.execute(
        "INSERT INTO run (run_id, workflow, version_id, run_key, trigger_kind,
                          logical_start, logical_end, state, created_at, params)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            run_id,
            new.workflow,
            version_id,
            new.run_key,
            new.trigger.as_str(),
            new.logical_start.map(|t| t.0),
            new.logical_end.map(|t| t.0),
            RunState::Queued.as_str(),
            now.0,
            params
        ],
    )?;
    for t in &new.tasks {
        tx.execute(
            "INSERT INTO task_instance (run_id, task_id, state, max_attempts, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                run_id,
                t.task_id,
                TaskState::Pending.as_str(),
                t.max_attempts,
                now.0
            ],
        )?;
    }
    let detail = format!("trigger={} key={}", new.trigger.as_str(), new.run_key);
    insert_event(
        tx,
        &EventInput {
            kind: "run_created",
            to_state: Some(RunState::Queued.as_str()),
            detail: Some(&detail),
            ..EventInput::new(&run_id, actor, now)
        },
    )?;
    Ok(CreatedRun::Created(run_id))
}

pub(crate) fn version_for(
    conn: &Conn,
    workflow: &str,
    snapshot: &str,
    project: &str,
    now: UnixMillis,
) -> Result<i64> {
    let fp = fingerprint(snapshot);
    {
        let mut stmt = conn.prepare(
            "SELECT version_id, snapshot FROM workflow_version
             WHERE workflow = ?1 AND fingerprint = ?2 ORDER BY version_id",
        )?;
        let rows = stmt.query_map(params![workflow, fp], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
        })?;
        for row in rows {
            let (id, text) = row?;
            if text == snapshot {
                return Ok(id);
            }
        }
    }
    Ok(conn.query_row(
        "INSERT INTO workflow_version (workflow, fingerprint, snapshot, project, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5) RETURNING version_id",
        params![workflow, fp, snapshot, project, now.0],
        |r| r.get(0),
    )?)
}

/// The pipeline task a task instance belongs to: `process` for a mapped
/// copy `process[3]` (RF-117), the ID itself otherwise.
pub fn base_task_id(task_id: &str) -> &str {
    match task_id.find('[') {
        Some(i) if task_id.ends_with(']') => &task_id[..i],
        _ => task_id,
    }
}

/// Non-cryptographic 64-bit FNV-1a fingerprint used only to find candidate
/// snapshot rows; equality is always confirmed on the full text.
fn fingerprint(text: &str) -> String {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in text.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("fnv1a64:{h:016x}")
}

fn wall_clock_ms() -> i64 {
    use rustflow_core::Clock;
    rustflow_core::SystemClock.now().0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprint_is_stable() {
        assert_eq!(fingerprint(""), "fnv1a64:cbf29ce484222325");
        assert_eq!(fingerprint("a"), "fnv1a64:af63dc4c8601ec8c");
        assert_ne!(fingerprint("ab"), fingerprint("ba"));
    }

    #[test]
    fn state_columns_accept_exactly_the_known_states() -> Result<()> {
        let mut store = Store::open_in_memory()?;
        let run = NewRun {
            workflow: "w".into(),
            snapshot: "s".into(),
            project: "default".into(),
            run_key: "k".into(),
            trigger: Trigger::Manual,
            logical_start: None,
            logical_end: None,
            tasks: vec![NewTask {
                task_id: "t".into(),
                max_attempts: 1,
            }],
        };
        let run_id = store.create_run(&run, UnixMillis(0))?.run_id().to_owned();
        store.conn.execute(
            "INSERT INTO attempt (run_id, task_id, number, fence, worker_id, state,
                                  lease_expires_at, started_at)
             VALUES (?1, 't', 1, 1, 'w', 'running', 0, 0)",
            [&run_id],
        )?;
        let set = |store: &Store, sql: &str, value: &str| {
            store.conn.execute(sql, params![value, run_id]).is_ok()
        };
        let run_sql = "UPDATE run SET state = ?1 WHERE run_id = ?2";
        let task_sql = "UPDATE task_instance SET state = ?1 WHERE run_id = ?2";
        let attempt_sql = "UPDATE attempt SET state = ?1 WHERE run_id = ?2";
        for s in RunState::ALL {
            assert!(set(&store, run_sql, s.as_str()), "{s}");
        }
        for s in TaskState::ALL {
            assert!(set(&store, task_sql, s.as_str()), "{s}");
        }
        // RF-121: a dataset-triggered run kind is accepted.
        assert!(set(
            &store,
            "UPDATE run SET trigger_kind = ?1 WHERE run_id = ?2",
            "dataset"
        ));
        for s in AttemptState::ALL {
            assert!(set(&store, attempt_sql, s.as_str()), "{s}");
        }
        for sql in [run_sql, task_sql, attempt_sql] {
            assert!(!set(&store, sql, "bogus"), "{sql}");
        }
        assert!(
            store
                .conn
                .execute("UPDATE run SET cancel_requested = 2", ())
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn schema_versions_out_of_range_are_too_new() {
        assert!(matches!(check_not_too_new(0), Ok(0)));
        assert!(matches!(
            check_not_too_new(i64::from(LATEST_SCHEMA_VERSION) + 1),
            Err(StoreError::SchemaTooNew { .. })
        ));
        assert!(matches!(
            check_not_too_new(5_000_000_000),
            Err(StoreError::SchemaTooNew {
                found: u32::MAX,
                ..
            })
        ));
        assert!(matches!(check_not_too_new(-1), Err(StoreError::Corrupt(_))));
    }

    /// A database at schema 3 with data in every table keeps all of it,
    /// rowids and references included, when migration 4 rebuilds tables.
    #[test]
    fn migration_4_rebuild_keeps_rows_and_references() -> Result<()> {
        let dir = std::env::temp_dir().join(format!(
            "rustflow-mig4-{}-{}",
            std::process::id(),
            wall_clock_ms()
        ));
        std::fs::create_dir_all(&dir).map_err(|e| StoreError::Corrupt(e.to_string()))?;
        let path = dir.join("state.db");
        {
            let conn = rusqlite::Connection::open(&path)?;
            conn.pragma_update(None, "foreign_keys", "ON")?;
            conn.execute_batch(
                "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY,
                     name TEXT NOT NULL DEFAULT '', applied_at INTEGER NOT NULL);",
            )?;
            for m in MIGRATIONS.iter().filter(|m| m.version <= 3) {
                conn.execute_batch(m.sql)?;
                conn.execute(
                    "INSERT INTO schema_migrations (version, name, applied_at) VALUES (?1, ?2, 0)",
                    rusqlite::params![m.version, m.name],
                )?;
            }
            conn.execute_batch(
                "INSERT INTO workflow_version (version_id, workflow, fingerprint, snapshot, created_at)
                     VALUES (1, 'w', 'f', 's', 0);
                 INSERT INTO run (run_id, workflow, version_id, run_key, trigger_kind, state, created_at)
                     VALUES ('r2', 'w', 1, 'k2', 'manual', 'running', 5);
                 INSERT INTO run (run_id, workflow, version_id, run_key, trigger_kind, state, created_at)
                     VALUES ('r1', 'w', 1, 'k1', 'schedule', 'succeeded', 5);
                 INSERT INTO task_instance (run_id, task_id, state, max_attempts, attempts, fence, updated_at)
                     VALUES ('r2', 't', 'running', 2, 1, 1, 6);
                 INSERT INTO attempt (run_id, task_id, number, fence, worker_id, state,
                                      lease_expires_at, started_at)
                     VALUES ('r2', 't', 1, 1, 'w', 'running', 9, 6);
                 INSERT INTO log_chunk (attempt_id, seq, stream, at, data)
                     VALUES (1, 0, 'stdout', 7, x'68690a');",
            )?;
        }
        let store = Store::open(&path)?;
        assert_eq!(store.schema_version()?, LATEST_SCHEMA_VERSION);
        let order: Vec<String> = {
            let mut stmt = store
                .conn
                .prepare("SELECT run_id FROM run ORDER BY rowid")?;
            let rows = stmt.query_map((), |r| r.get(0))?;
            rows.collect::<db::Result<Vec<String>>>()?
        };
        assert_eq!(order, ["r2", "r1"], "rowids kept");
        let t = store
            .task("r2", "t")?
            .ok_or(StoreError::NotFound("t".into()))?;
        assert_eq!((t.state, t.attempts, t.fence), (TaskState::Running, 1, 1));
        assert_eq!(store.attempts("r2")?.len(), 1);
        let fk_on: i64 = store
            .conn
            .query_row("PRAGMA foreign_keys", (), |r| r.get(0))?;
        assert_eq!(fk_on, 1, "foreign keys are on again");
        // References still enforced against the rebuilt tables.
        assert!(
            store
                .conn
                .execute(
                    "INSERT INTO task_instance (run_id, task_id, state, max_attempts, updated_at)
                     VALUES ('nope', 'x', 'pending', 1, 0)",
                    (),
                )
                .is_err()
        );
        assert!(
            store
                .conn
                .execute(
                    "INSERT INTO attempt (run_id, task_id, number, fence, worker_id, state,
                                          lease_expires_at, started_at)
                     VALUES ('r2', 'missing', 1, 1, 'w', 'running', 0, 0)",
                    (),
                )
                .is_err()
        );
        store.conn.execute(
            "UPDATE task_instance SET state = 'skipped' WHERE run_id = 'r2'",
            (),
        )?;
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn mapped_copies_belong_to_their_task() {
        assert_eq!(base_task_id("process"), "process");
        assert_eq!(base_task_id("process[3]"), "process");
        assert_eq!(base_task_id("process[12]"), "process");
        assert_eq!(base_task_id("odd["), "odd[");
    }

    #[test]
    fn trigger_round_trip() {
        for t in [Trigger::Manual, Trigger::Schedule] {
            assert_eq!(Trigger::parse(t.as_str()), Some(t));
        }
        assert_eq!(Trigger::parse("cron"), None);
    }
}
