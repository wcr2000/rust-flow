//! RF-121 external dataset events (ADR-017): the store side.
//! See specs/RF-121-dataset-triggers.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;

use rustflow_core::{MAX_DATASET_NAME_LEN, UnixMillis};
use rustflow_storage::{Store, StoreError};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);

fn at(ms: i64) -> UnixMillis {
    UnixMillis(T0.0 + ms)
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!("rustflow-{tag}-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }
    fn db(&self) -> PathBuf {
        self.0.join("rustflow.db")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Put the store back to the version 15 shape of `dataset_event` and forget
/// migration 16, so the next open runs it again.
fn revert_to_v15(db: &std::path::Path) {
    let conn = rusqlite::Connection::open(db).unwrap();
    conn.execute_batch(
        "CREATE TABLE dataset_event_old (
             event_id   INTEGER PRIMARY KEY AUTOINCREMENT,
             dataset    TEXT NOT NULL CHECK (length(dataset) BETWEEN 1 AND 200),
             workflow   TEXT NOT NULL,
             run_id     TEXT NOT NULL,
             task_id    TEXT NOT NULL,
             created_at INTEGER NOT NULL
         );
         DROP TABLE dataset_event;
         ALTER TABLE dataset_event_old RENAME TO dataset_event;
         CREATE INDEX dataset_event_by_name ON dataset_event (dataset, event_id);
         DROP TABLE run_dataset_event;
         -- Undo migrations 17, 18, 23 and 24 as well (the worker bundle
         -- label, the variable last-used column, the token scopes column and
         -- the project columns), so opening the store applies 16 to 24 again.
         ALTER TABLE worker DROP COLUMN bundle;
         ALTER TABLE variable DROP COLUMN last_used_at;
         ALTER TABLE api_token DROP COLUMN scopes;
         ALTER TABLE api_token DROP COLUMN projects;
         ALTER TABLE workflow_version DROP COLUMN project;
         DELETE FROM schema_migrations WHERE version > 15;",
    )
    .unwrap();
}

#[test]
fn an_external_event_has_no_producer_and_takes_the_next_event_id() {
    let mut s = Store::open_for_tests().unwrap();
    let first = s
        .record_external_dataset_event("warehouse/orders", T0)
        .unwrap();
    assert_eq!(first.event_id, 1);
    assert_eq!(first.dataset, "warehouse/orders");
    assert_eq!(first.workflow, None);
    assert_eq!(first.run_id, None);
    assert_eq!(first.task_id, None);
    assert_eq!(first.created_at, T0);

    let second = s
        .record_external_dataset_event("warehouse/orders", at(60_000))
        .unwrap();
    assert_eq!(second.event_id, 2);
    let other = s
        .record_external_dataset_event("customers", at(120_000))
        .unwrap();
    assert_eq!(other.event_id, 3, "event IDs are shared by every dataset");

    let all = s.datasets().unwrap();
    assert_eq!(all.len(), 2);
    let orders = all.iter().find(|d| d.name == "warehouse/orders").unwrap();
    assert_eq!(orders.events, 2);
    assert_eq!(orders.last.event_id, 2);
    assert_eq!(orders.last.workflow, None);
    assert_eq!(orders.last.run_id, None);
    assert_eq!(orders.last.task_id, None);
    assert_eq!(orders.last.created_at, at(60_000));

    let events = s.dataset_events("warehouse/orders", 10).unwrap();
    let ids: Vec<i64> = events.iter().map(|e| e.event_id).collect();
    assert_eq!(ids, [2, 1], "newest first");
    assert!(events.iter().all(|e| e.workflow.is_none()));
}

#[test]
fn bad_dataset_names_are_refused_and_record_nothing() {
    let mut s = Store::open_for_tests().unwrap();
    let too_long = "x".repeat(MAX_DATASET_NAME_LEN + 1);
    for bad in [
        "",
        "has space",
        "a\nb",
        "-starts-with-dash",
        too_long.as_str(),
    ] {
        let err = s.record_external_dataset_event(bad, T0).unwrap_err();
        assert!(matches!(err, StoreError::Invalid(_)), "{bad:?}: {err}");
    }
    assert!(s.datasets().unwrap().is_empty(), "nothing recorded");
    let events = s.dataset_events("has space", 10).unwrap();
    assert!(events.is_empty());
    // The limits themselves are accepted.
    let longest = "x".repeat(MAX_DATASET_NAME_LEN);
    s.record_external_dataset_event(&longest, T0).unwrap();
    s.record_external_dataset_event("_a.b:c/d-1", at(1))
        .unwrap();
}

#[test]
fn the_table_keeps_producers_all_or_none() {
    let dir = TempDir::new("rf121-origin");
    drop(Store::open(dir.db()).unwrap());
    let conn = rusqlite::Connection::open(dir.db()).unwrap();
    for (sql, ok) in [
        (
            "INSERT INTO dataset_event (dataset, workflow, run_id, task_id, created_at)
             VALUES ('d', NULL, NULL, NULL, 1)",
            true,
        ),
        (
            "INSERT INTO dataset_event (dataset, workflow, run_id, task_id, created_at)
             VALUES ('d', 'w', 'r', 't', 1)",
            true,
        ),
        (
            "INSERT INTO dataset_event (dataset, workflow, run_id, task_id, created_at)
             VALUES ('d', 'w', NULL, 't', 1)",
            false,
        ),
        (
            "INSERT INTO dataset_event (dataset, workflow, run_id, task_id, created_at)
             VALUES ('d', NULL, NULL, 't', 1)",
            false,
        ),
    ] {
        let res = conn.execute(sql, []);
        assert_eq!(res.is_ok(), ok, "{sql}: {res:?}");
    }
}

#[test]
fn migration_16_keeps_earlier_events_and_their_producers() {
    let dir = TempDir::new("rf121-mig16");
    {
        let mut store = Store::open(dir.db()).unwrap();
        store.record_external_dataset_event("orders", T0).unwrap();
    }
    revert_to_v15(&dir.db());
    {
        let conn = rusqlite::Connection::open(dir.db()).unwrap();
        conn.execute_batch(
            "INSERT INTO dataset_event (dataset, workflow, run_id, task_id, created_at)
             VALUES ('orders', 'load', 'r1', 'write', 100),
                    ('customers', 'load', 'r2', 'copy', 200);",
        )
        .unwrap();
    }
    let mut store = Store::open(dir.db()).unwrap();
    let events = store.dataset_events("orders", 10).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event_id, 1);
    assert_eq!(events[0].workflow.as_deref(), Some("load"));
    assert_eq!(events[0].run_id.as_deref(), Some("r1"));
    assert_eq!(events[0].task_id.as_deref(), Some("write"));
    assert_eq!(events[0].created_at, UnixMillis(100));
    let customers = store.dataset_events("customers", 10).unwrap();
    assert_eq!(customers[0].event_id, 2, "existing IDs kept");
    assert_eq!(customers[0].task_id.as_deref(), Some("copy"));

    let next = store
        .record_external_dataset_event("orders", at(1))
        .unwrap();
    assert_eq!(next.event_id, 3, "the counter carries on after the rebuild");
}
