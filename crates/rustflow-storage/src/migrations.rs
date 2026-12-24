//! Versioned schema migrations. Append only: never edit a released entry.

/// One migration: its version and the SQL it runs.
pub(crate) struct Migration {
    pub version: u32,
    pub name: &'static str,
    pub sql: &'static str,
    /// Rebuilds tables that others reference: applied with foreign keys
    /// off (SQLite's documented table-rebuild procedure) and checked with
    /// `PRAGMA foreign_key_check` before commit.
    pub rebuilds_tables: bool,
}

/// All migrations, in order. Versions start at 1 and have no gaps.
pub(crate) const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "runs, tasks, attempts and events",
        sql: r#"
CREATE TABLE workflow_version (
    version_id  INTEGER PRIMARY KEY,
    workflow    TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    snapshot    TEXT NOT NULL,
    created_at  INTEGER NOT NULL
);
CREATE INDEX workflow_version_lookup ON workflow_version (workflow, fingerprint);

CREATE TABLE run (
    run_id           TEXT PRIMARY KEY,
    workflow         TEXT NOT NULL,
    version_id       INTEGER NOT NULL REFERENCES workflow_version (version_id),
    run_key          TEXT NOT NULL,
    trigger_kind     TEXT NOT NULL CHECK (trigger_kind IN ('manual', 'schedule')),
    logical_start    INTEGER,
    logical_end      INTEGER,
    state            TEXT NOT NULL CHECK (state IN
                         ('queued', 'running', 'succeeded', 'failed', 'canceled', 'needs_review')),
    cancel_requested INTEGER NOT NULL DEFAULT 0 CHECK (cancel_requested IN (0, 1)),
    created_at       INTEGER NOT NULL,
    started_at       INTEGER,
    ended_at         INTEGER,
    UNIQUE (workflow, run_key)
);
CREATE INDEX run_by_workflow ON run (workflow, created_at);
CREATE INDEX run_by_state ON run (state);

CREATE TABLE task_instance (
    run_id       TEXT NOT NULL REFERENCES run (run_id),
    task_id      TEXT NOT NULL,
    state        TEXT NOT NULL CHECK (state IN
                     ('pending', 'ready', 'running', 'retry_wait', 'succeeded', 'failed',
                      'upstream_failed', 'canceled', 'needs_review')),
    max_attempts INTEGER NOT NULL CHECK (max_attempts >= 1),
    attempts     INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0 AND attempts <= max_attempts),
    fence        INTEGER NOT NULL DEFAULT 0 CHECK (fence >= 0),
    eligible_at  INTEGER,
    updated_at   INTEGER NOT NULL,
    PRIMARY KEY (run_id, task_id)
);

CREATE TABLE attempt (
    attempt_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id           TEXT NOT NULL,
    task_id          TEXT NOT NULL,
    number           INTEGER NOT NULL CHECK (number >= 1),
    fence            INTEGER NOT NULL,
    worker_id        TEXT NOT NULL,
    state            TEXT NOT NULL CHECK (state IN
                         ('running', 'succeeded', 'failed', 'timed_out', 'canceled', 'lost')),
    lease_expires_at INTEGER NOT NULL,
    started_at       INTEGER NOT NULL,
    ended_at         INTEGER,
    exit_code        INTEGER,
    error            TEXT,
    UNIQUE (run_id, task_id, number),
    FOREIGN KEY (run_id, task_id) REFERENCES task_instance (run_id, task_id)
);
CREATE INDEX attempt_by_state ON attempt (state);

CREATE TABLE event (
    event_id   INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id     TEXT NOT NULL,
    task_id    TEXT,
    attempt_id INTEGER,
    at         INTEGER NOT NULL,
    actor      TEXT NOT NULL,
    kind       TEXT NOT NULL,
    from_state TEXT,
    to_state   TEXT,
    detail     TEXT
);
CREATE INDEX event_by_run ON event (run_id, event_id);
"#,
        rebuilds_tables: false,
    },
    Migration {
        version: 2,
        name: "schedules",
        sql: r#"
CREATE UNIQUE INDEX workflow_version_owner ON workflow_version (workflow, version_id);

CREATE TABLE schedule (
    workflow        TEXT PRIMARY KEY,
    version_id      INTEGER NOT NULL,
    cron            TEXT NOT NULL,
    timezone        TEXT NOT NULL,
    catchup         INTEGER NOT NULL CHECK (catchup IN (0, 1)),
    paused          INTEGER NOT NULL DEFAULT 0 CHECK (paused IN (0, 1)),
    cursor          INTEGER NOT NULL,
    missed_total    INTEGER NOT NULL DEFAULT 0 CHECK (missed_total >= 0),
    missed_count    INTEGER CHECK (missed_count >= 1),
    missed_at_least INTEGER CHECK (missed_at_least IN (0, 1)),
    missed_first    INTEGER,
    missed_last     INTEGER,
    missed_reason   TEXT CHECK (missed_reason IN ('catchup_off', 'catchup_limit', 'paused')),
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL,
    -- The last missed batch is either wholly present or wholly absent.
    CHECK ((missed_count IS NULL) = (missed_reason IS NULL)
       AND (missed_count IS NULL) = (missed_at_least IS NULL)
       AND (missed_count IS NULL) = (missed_first IS NULL)
       AND (missed_count IS NULL) = (missed_last IS NULL)),
    CHECK (missed_first <= missed_last),
    -- The version must belong to this schedule's workflow.
    FOREIGN KEY (workflow, version_id) REFERENCES workflow_version (workflow, version_id)
);
"#,
        rebuilds_tables: false,
    },
    Migration {
        version: 3,
        name: "log_chunk",
        sql: r#"
-- Captured task output (RF-007): chunks of at most 8 KiB per attempt, in
-- capture order. Retention and redaction are RF-008.
CREATE TABLE log_chunk (
    attempt_id INTEGER NOT NULL REFERENCES attempt (attempt_id),
    seq        INTEGER NOT NULL CHECK (seq >= 0),
    stream     TEXT NOT NULL CHECK (stream IN ('stdout', 'stderr', 'system')),
    at         INTEGER NOT NULL,
    data       BLOB NOT NULL CHECK (length(data) BETWEEN 1 AND 8192),
    PRIMARY KEY (attempt_id, seq)
) WITHOUT ROWID;
"#,
        rebuilds_tables: false,
    },
    Migration {
        version: 4,
        name: "skipped and mapped task states, dataset trigger",
        sql: r#"
-- RF-112 (skipped), RF-117 (mapped) and RF-121 (dataset-triggered runs)
-- widen CHECK constraints, which SQLite cannot alter: rebuild both tables,
-- keeping every row and rowid.
CREATE TABLE run_new (
    run_id           TEXT PRIMARY KEY,
    workflow         TEXT NOT NULL,
    version_id       INTEGER NOT NULL REFERENCES workflow_version (version_id),
    run_key          TEXT NOT NULL,
    trigger_kind     TEXT NOT NULL CHECK (trigger_kind IN ('manual', 'schedule', 'dataset')),
    logical_start    INTEGER,
    logical_end      INTEGER,
    state            TEXT NOT NULL CHECK (state IN
                         ('queued', 'running', 'succeeded', 'failed', 'canceled', 'needs_review')),
    cancel_requested INTEGER NOT NULL DEFAULT 0 CHECK (cancel_requested IN (0, 1)),
    created_at       INTEGER NOT NULL,
    started_at       INTEGER,
    ended_at         INTEGER,
    UNIQUE (workflow, run_key)
);
INSERT INTO run_new (rowid, run_id, workflow, version_id, run_key, trigger_kind,
                     logical_start, logical_end, state, cancel_requested,
                     created_at, started_at, ended_at)
    SELECT rowid, run_id, workflow, version_id, run_key, trigger_kind,
           logical_start, logical_end, state, cancel_requested,
           created_at, started_at, ended_at
    FROM run ORDER BY rowid;
DROP TABLE run;
ALTER TABLE run_new RENAME TO run;
CREATE INDEX run_by_workflow ON run (workflow, created_at);
CREATE INDEX run_by_state ON run (state);

CREATE TABLE task_instance_new (
    run_id       TEXT NOT NULL REFERENCES run (run_id),
    task_id      TEXT NOT NULL,
    state        TEXT NOT NULL CHECK (state IN
                     ('pending', 'ready', 'running', 'retry_wait', 'succeeded', 'failed',
                      'upstream_failed', 'canceled', 'needs_review', 'skipped', 'mapped')),
    max_attempts INTEGER NOT NULL CHECK (max_attempts >= 1),
    attempts     INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0 AND attempts <= max_attempts),
    fence        INTEGER NOT NULL DEFAULT 0 CHECK (fence >= 0),
    eligible_at  INTEGER,
    updated_at   INTEGER NOT NULL,
    PRIMARY KEY (run_id, task_id)
);
INSERT INTO task_instance_new (rowid, run_id, task_id, state, max_attempts, attempts,
                               fence, eligible_at, updated_at)
    SELECT rowid, run_id, task_id, state, max_attempts, attempts,
           fence, eligible_at, updated_at
    FROM task_instance ORDER BY rowid;
DROP TABLE task_instance;
ALTER TABLE task_instance_new RENAME TO task_instance;
CREATE INDEX task_instance_by_state ON task_instance (state);
"#,
        rebuilds_tables: true,
    },
    Migration {
        version: 5,
        name: "run parameters and task outputs",
        sql: r#"
-- RF-119: parameters a run was started with, as a JSON object; NULL means
-- the pipeline's defaults.
ALTER TABLE run ADD COLUMN params TEXT;

-- RF-111: the small JSON value a succeeded attempt reported, one per task
-- instance.
CREATE TABLE task_output (
    run_id     TEXT NOT NULL,
    task_id    TEXT NOT NULL,
    attempt_id INTEGER NOT NULL REFERENCES attempt (attempt_id),
    value      TEXT NOT NULL CHECK (length(CAST(value AS BLOB)) BETWEEN 1 AND 65536),
    created_at INTEGER NOT NULL,
    PRIMARY KEY (run_id, task_id),
    FOREIGN KEY (run_id, task_id) REFERENCES task_instance (run_id, task_id)
);
"#,
        rebuilds_tables: false,
    },
    Migration {
        version: 6,
        name: "run end-time index",
        sql: r#"
-- RF-118: history retention reads finished runs in end-time order.
CREATE INDEX run_by_end ON run (ended_at) WHERE ended_at IS NOT NULL;
"#,
        rebuilds_tables: false,
    },
    Migration {
        version: 7,
        name: "dataset events and triggers",
        sql: r#"
-- RF-121: one row per dataset a succeeded task updated. run_id is kept as
-- text (no foreign key) so history retention can delete the run first.
CREATE TABLE dataset_event (
    event_id   INTEGER PRIMARY KEY AUTOINCREMENT,
    dataset    TEXT NOT NULL CHECK (length(dataset) BETWEEN 1 AND 200),
    workflow   TEXT NOT NULL,
    run_id     TEXT NOT NULL,
    task_id    TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE INDEX dataset_event_by_name ON dataset_event (dataset, event_id);

-- RF-121: pipelines started by dataset events. cursor is the highest event
-- ID already used; datasets is a newline-separated list.
CREATE TABLE dataset_consumer (
    workflow   TEXT PRIMARY KEY,
    version_id INTEGER NOT NULL,
    datasets   TEXT NOT NULL CHECK (length(datasets) >= 1),
    mode       TEXT NOT NULL CHECK (mode IN ('all', 'any')),
    paused     INTEGER NOT NULL DEFAULT 0 CHECK (paused IN (0, 1)),
    cursor     INTEGER NOT NULL CHECK (cursor >= 0),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    FOREIGN KEY (workflow, version_id) REFERENCES workflow_version (workflow, version_id)
);
"#,
        rebuilds_tables: false,
    },
    Migration {
        version: 8,
        name: "scheduler leadership",
        sql: r#"
-- RF-130: which serve process schedules; one row per role.
CREATE TABLE leader (
    name        TEXT PRIMARY KEY,
    holder      TEXT NOT NULL,
    acquired_at INTEGER NOT NULL,
    expires_at  INTEGER NOT NULL
);
"#,
        rebuilds_tables: false,
    },
    Migration {
        version: 9,
        name: "metrics indexes",
        sql: r#"
-- RF-131: attempts that ended recently, and the longest-waiting ready task.
CREATE INDEX attempt_by_end ON attempt (ended_at) WHERE ended_at IS NOT NULL;
CREATE INDEX task_instance_by_state_time ON task_instance (state, updated_at);
"#,
        rebuilds_tables: false,
    },
    Migration {
        version: 10,
        name: "schedule start date and one run per logical date",
        sql: r#"
-- RF-102: a schedule may start at a fixed date instead of at registration.
-- NULL means registration time, as before. The table is rebuilt because
-- SQLite has no conditional ADD COLUMN, which also lets this migration run
-- again on a database restored to an earlier state.
CREATE TABLE schedule_new (
    workflow        TEXT PRIMARY KEY,
    version_id      INTEGER NOT NULL,
    cron            TEXT NOT NULL,
    timezone        TEXT NOT NULL,
    catchup         INTEGER NOT NULL CHECK (catchup IN (0, 1)),
    paused          INTEGER NOT NULL DEFAULT 0 CHECK (paused IN (0, 1)),
    cursor          INTEGER NOT NULL,
    missed_total    INTEGER NOT NULL DEFAULT 0 CHECK (missed_total >= 0),
    missed_count    INTEGER CHECK (missed_count >= 1),
    missed_at_least INTEGER CHECK (missed_at_least IN (0, 1)),
    missed_first    INTEGER,
    missed_last     INTEGER,
    missed_reason   TEXT CHECK (missed_reason IN ('catchup_off', 'catchup_limit', 'paused')),
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL,
    start_date      INTEGER,
    CHECK ((missed_count IS NULL) = (missed_reason IS NULL)
       AND (missed_count IS NULL) = (missed_at_least IS NULL)
       AND (missed_count IS NULL) = (missed_first IS NULL)
       AND (missed_count IS NULL) = (missed_last IS NULL)),
    CHECK (missed_first <= missed_last),
    FOREIGN KEY (workflow, version_id) REFERENCES workflow_version (workflow, version_id)
);
INSERT INTO schedule_new (workflow, version_id, cron, timezone, catchup, paused, cursor,
                          missed_total, missed_count, missed_at_least, missed_first,
                          missed_last, missed_reason, created_at, updated_at, start_date)
    SELECT workflow, version_id, cron, timezone, catchup, paused, cursor,
           missed_total, missed_count, missed_at_least, missed_first,
           missed_last, missed_reason, created_at, updated_at, NULL
    FROM schedule;
DROP TABLE schedule;
ALTER TABLE schedule_new RENAME TO schedule;

-- One run per workflow and logical date (the start of its data interval),
-- whatever trigger created it. Manual runs without a logical date are NULL
-- and not restricted here.
CREATE UNIQUE INDEX run_by_logical_date ON run (workflow, logical_start)
    WHERE logical_start IS NOT NULL;
"#,
        rebuilds_tables: true,
    },
    Migration {
        version: 11,
        name: "variables and their change history",
        sql: r#"
-- RF-116: non-secret configuration variables and their change history.
CREATE TABLE variable (
    name       TEXT PRIMARY KEY,
    value      TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE variable_audit (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    name       TEXT NOT NULL,
    changed_at INTEGER NOT NULL,
    actor      TEXT NOT NULL,
    old_value  TEXT,
    new_value  TEXT
);
CREATE INDEX variable_audit_by_name ON variable_audit (name, id);
"#,
        rebuilds_tables: false,
    },
    Migration {
        version: 12,
        name: "named API tokens and their roles",
        sql: r#"
-- RF-105 part 1: named API tokens. Only the SHA-256 hash of a token value is
-- stored; the value is shown once when the token is created.
CREATE TABLE api_token (
    name       TEXT PRIMARY KEY,
    role       TEXT NOT NULL CHECK (role IN ('admin', 'operator', 'viewer')),
    token_hash TEXT NOT NULL UNIQUE,
    created_at INTEGER NOT NULL,
    revoked_at INTEGER
);
"#,
        rebuilds_tables: false,
    },
    Migration {
        version: 13,
        name: "optional token expiry",
        sql: r#"
-- RF-105 part 2: an optional expiry per named API token, in Unix
-- milliseconds. NULL means the token does not expire (ADR-014).
ALTER TABLE api_token ADD COLUMN expires_at INTEGER;
"#,
        rebuilds_tables: false,
    },
    Migration {
        version: 14,
        name: "token management audit trail",
        sql: r#"
-- RF-105 part 3: one row per named token creation and per first revocation
-- (ADR-015). The token value and its hash are never recorded.
CREATE TABLE token_audit (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    name       TEXT NOT NULL,
    action     TEXT NOT NULL CHECK (action IN ('created', 'revoked')),
    at         INTEGER NOT NULL,
    actor      TEXT NOT NULL,
    role       TEXT NOT NULL CHECK (role IN ('admin', 'operator', 'viewer')),
    expires_at INTEGER
);
CREATE INDEX token_audit_by_name ON token_audit (name, id);
"#,
        rebuilds_tables: false,
    },
    Migration {
        version: 15,
        name: "standing worker registry",
        sql: r#"
-- RF-113: the worker registry (ADR-016). One row per standing worker that
-- runs tasks, refreshed by its heartbeat; pools is a comma-separated list
-- and empty means every pool.
CREATE TABLE worker (
    worker_id    TEXT PRIMARY KEY,
    pools        TEXT NOT NULL,
    slots        INTEGER NOT NULL CHECK (slots >= 1),
    started_at   INTEGER NOT NULL,
    last_seen_at INTEGER NOT NULL
);
CREATE INDEX worker_by_seen ON worker (last_seen_at);
"#,
        rebuilds_tables: false,
    },
    Migration {
        version: 16,
        name: "external dataset events",
        sql: r#"
-- RF-121 (ADR-017): an event recorded from outside RustFlow has no
-- producing pipeline, run or task. SQLite cannot drop NOT NULL, so rebuild
-- the table keeping every row and event_id; the three origin columns are
-- either all null or all set.
CREATE TABLE dataset_event_new (
    event_id   INTEGER PRIMARY KEY AUTOINCREMENT,
    dataset    TEXT NOT NULL CHECK (length(dataset) BETWEEN 1 AND 200),
    workflow   TEXT,
    run_id     TEXT,
    task_id    TEXT,
    created_at INTEGER NOT NULL,
    CHECK ((workflow IS NULL) = (run_id IS NULL)
       AND (workflow IS NULL) = (task_id IS NULL))
);
INSERT INTO dataset_event_new (event_id, dataset, workflow, run_id, task_id, created_at)
    SELECT event_id, dataset, workflow, run_id, task_id, created_at
    FROM dataset_event ORDER BY event_id;
DROP TABLE dataset_event;
ALTER TABLE dataset_event_new RENAME TO dataset_event;
CREATE INDEX dataset_event_by_name ON dataset_event (dataset, event_id);
"#,
        rebuilds_tables: true,
    },
    Migration {
        version: 17,
        name: "worker registry bundle label",
        sql: r#"
-- RF-113 (ADR-021): a runner started with --bundle serves one bundle label;
-- the registry records it so an operator sees which labels are up. NULL
-- means the runner has no label.
ALTER TABLE worker ADD COLUMN bundle TEXT;
"#,
        rebuilds_tables: false,
    },
    Migration {
        version: 18,
        name: "variable last used",
        sql: r#"
-- RF-116 part 4: when a task last resolved the variable; NULL until the
-- first recorded use.
ALTER TABLE variable ADD COLUMN last_used_at INTEGER;
"#,
        rebuilds_tables: false,
    },
    Migration {
        version: 19,
        name: "token audit rotation action",
        sql: r#"
-- RF-105 part 4 (ADR-026): a rotation is recorded in token_audit as
-- `rotated`. SQLite cannot change a CHECK constraint in place, so rebuild
-- the table keeping every row and its id; the fact it was a rebuild also
-- lets this run again on a database already in the new shape.
CREATE TABLE token_audit_new (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    name       TEXT NOT NULL,
    action     TEXT NOT NULL CHECK (action IN ('created', 'revoked', 'rotated')),
    at         INTEGER NOT NULL,
    actor      TEXT NOT NULL,
    role       TEXT NOT NULL CHECK (role IN ('admin', 'operator', 'viewer')),
    expires_at INTEGER
);
INSERT INTO token_audit_new (id, name, action, at, actor, role, expires_at)
    SELECT id, name, action, at, actor, role, expires_at
    FROM token_audit ORDER BY id;
DROP TABLE token_audit;
ALTER TABLE token_audit_new RENAME TO token_audit;
CREATE INDEX token_audit_by_name ON token_audit (name, id);
"#,
        rebuilds_tables: true,
    },
    Migration {
        version: 20,
        name: "token audit role change action",
        sql: r#"
-- RF-105 part 5 (ADR-029): a role change is recorded in token_audit as
-- `role_changed`. SQLite cannot change a CHECK constraint in place, so
-- rebuild the table keeping every row and its id; the fact it was a rebuild
-- also lets this run again on a database already in the new shape.
CREATE TABLE token_audit_new (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    name       TEXT NOT NULL,
    action     TEXT NOT NULL CHECK (action IN ('created', 'revoked', 'rotated', 'role_changed')),
    at         INTEGER NOT NULL,
    actor      TEXT NOT NULL,
    role       TEXT NOT NULL CHECK (role IN ('admin', 'operator', 'viewer')),
    expires_at INTEGER
);
INSERT INTO token_audit_new (id, name, action, at, actor, role, expires_at)
    SELECT id, name, action, at, actor, role, expires_at
    FROM token_audit ORDER BY id;
DROP TABLE token_audit;
ALTER TABLE token_audit_new RENAME TO token_audit;
CREATE INDEX token_audit_by_name ON token_audit (name, id);
"#,
        rebuilds_tables: true,
    },
    Migration {
        version: 21,
        name: "run dataset events",
        sql: r#"
-- RF-121 (ADR-030): the dataset events a dataset-triggered run was started
-- for, snapshotted when the run is created so pruning the events later
-- leaves the record intact. Rows go with the run when history retention
-- deletes it.
CREATE TABLE run_dataset_event (
    run_id     TEXT NOT NULL,
    event_id   INTEGER NOT NULL,
    dataset    TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (run_id, event_id)
);
"#,
        rebuilds_tables: false,
    },
    Migration {
        version: 22,
        name: "token audit rename action",
        sql: r#"
-- RF-105 part 6 (ADR-031): a rename is recorded in token_audit as
-- `renamed`. SQLite cannot change a CHECK constraint in place, so rebuild
-- the table keeping every row and its id; the fact it was a rebuild also
-- lets this run again on a database already in the new shape.
CREATE TABLE token_audit_new (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    name       TEXT NOT NULL,
    action     TEXT NOT NULL CHECK (action IN ('created', 'revoked', 'rotated', 'role_changed', 'renamed')),
    at         INTEGER NOT NULL,
    actor      TEXT NOT NULL,
    role       TEXT NOT NULL CHECK (role IN ('admin', 'operator', 'viewer')),
    expires_at INTEGER
);
INSERT INTO token_audit_new (id, name, action, at, actor, role, expires_at)
    SELECT id, name, action, at, actor, role, expires_at
    FROM token_audit ORDER BY id;
DROP TABLE token_audit;
ALTER TABLE token_audit_new RENAME TO token_audit;
CREATE INDEX token_audit_by_name ON token_audit (name, id);
"#,
        rebuilds_tables: true,
    },
    Migration {
        version: 23,
        name: "token scopes",
        sql: r#"
-- RF-105 part 7 (ADR-034): a named token may carry an optional allowlist of
-- API groups, stored as their sorted names joined with commas; NULL means
-- the token keeps its role's full access.
ALTER TABLE api_token ADD COLUMN scopes TEXT;
"#,
        rebuilds_tables: false,
    },
    Migration {
        version: 24,
        name: "project permissions",
        sql: r#"
-- RF-105 part 8 (ADR-035): every workflow version belongs to a project
-- (`default` for rows stored before this migration), and a named token may
-- carry an optional allowlist of project names, stored sorted and joined
-- with commas; NULL means the token reaches every project.
ALTER TABLE workflow_version ADD COLUMN project TEXT NOT NULL DEFAULT 'default';
ALTER TABLE api_token ADD COLUMN projects TEXT;
"#,
        rebuilds_tables: false,
    },
];

/// The schema version this build creates and understands.
pub const LATEST_SCHEMA_VERSION: u32 = 24;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_are_contiguous_and_latest_matches() {
        for (i, m) in MIGRATIONS.iter().enumerate() {
            assert_eq!(m.version as usize, i + 1, "{}", m.name);
        }
        assert_eq!(
            MIGRATIONS.last().map(|m| m.version),
            Some(LATEST_SCHEMA_VERSION)
        );
    }
}
