//! Versioned schema migrations. Append only: never edit a released entry.

/// One migration: its version and the SQL it runs.
pub(crate) struct Migration {
    pub version: u32,
    pub name: &'static str,
    pub sql: &'static str,
}

/// All migrations, in order. Versions start at 1 and have no gaps.
pub(crate) const MIGRATIONS: &[Migration] = &[Migration {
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
}];

/// The schema version this build creates and understands.
pub const LATEST_SCHEMA_VERSION: u32 = 1;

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
