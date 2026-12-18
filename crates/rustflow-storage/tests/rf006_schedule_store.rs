//! RF-006: schedule rows, cursor compare-and-set, missed reports and
//! migration 2.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;

use rustflow_core::UnixMillis;
use rustflow_storage::{
    LATEST_SCHEMA_VERSION, MissedBatch, MissedReason, NewRun, NewTask, ScheduleDef, Store,
    StoreError, Trigger,
};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);
const HOUR: i64 = 3_600_000;
const SNAPSHOT: &str =
    "version: 1\nname: etl\nschedule: \"0 * * * *\"\ntasks:\n  a:\n    command: [\"true\"]\n";

fn at(hours: i64) -> UnixMillis {
    UnixMillis(T0.0 + hours * HOUR)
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

fn def(cron: &str, snapshot: &str) -> ScheduleDef {
    ScheduleDef {
        workflow: "etl".into(),
        snapshot: snapshot.into(),
        cron: cron.into(),
        timezone: "UTC".into(),
        catchup: false,
    }
}

fn batch(count: u64, reason: MissedReason) -> MissedBatch {
    MissedBatch {
        count,
        at_least: false,
        first: at(1),
        last: at(i64::try_from(count).unwrap()),
        reason,
    }
}

#[test]
fn a_new_schedule_starts_at_registration_and_updates_keep_the_cursor() {
    let mut store = Store::open_in_memory().unwrap();
    assert!(store.schedule("etl").unwrap().is_none());
    let rec = store
        .upsert_schedule(&def("0 * * * *", SNAPSHOT), at(0))
        .unwrap();
    assert_eq!(rec.cursor, at(0));
    assert_eq!((rec.created_at, rec.updated_at), (at(0), at(0)));
    assert!(!rec.paused && !rec.catchup);
    assert_eq!(rec.snapshot, SNAPSHOT);
    assert_eq!((rec.missed_total, rec.last_missed), (0, None));

    store
        .advance_schedule("etl", at(0), at(2), None, at(2))
        .unwrap();
    assert!(store.pause_schedule("etl", at(2)).unwrap());
    let changed = SNAPSHOT.replace("0 * * * *", "*/5 * * * *");
    let mut d = def("*/5 * * * *", &changed);
    d.catchup = true;
    d.timezone = "Asia/Bangkok".into();
    let rec2 = store.upsert_schedule(&d, at(3)).unwrap();
    assert_eq!(rec2.cursor, at(2), "cursor kept");
    assert!(rec2.paused, "paused flag kept");
    assert_eq!(rec2.created_at, at(0));
    assert_eq!(rec2.updated_at, at(3));
    assert_eq!(
        (rec2.cron.as_str(), rec2.timezone.as_str()),
        ("*/5 * * * *", "Asia/Bangkok")
    );
    assert!(rec2.catchup);
    assert_ne!(rec2.version_id, rec.version_id);
    assert_eq!(rec2.snapshot, changed);

    assert_eq!(store.schedules().unwrap(), vec![rec2]);
    assert!(store.delete_schedule("etl").unwrap());
    assert!(!store.delete_schedule("etl").unwrap());
    assert!(store.schedules().unwrap().is_empty());
}

#[test]
fn a_schedule_and_its_runs_share_one_stored_version() {
    let mut store = Store::open_in_memory().unwrap();
    let rec = store
        .upsert_schedule(&def("0 * * * *", SNAPSHOT), at(0))
        .unwrap();
    let run = NewRun {
        workflow: "etl".into(),
        snapshot: SNAPSHOT.into(),
        run_key: "schedule:x".into(),
        trigger: Trigger::Schedule,
        logical_start: Some(at(0)),
        logical_end: Some(at(1)),
        tasks: vec![NewTask {
            task_id: "a".into(),
            max_attempts: 1,
        }],
    };
    let id = store.create_run(&run, at(1)).unwrap();
    let stored = store.run(id.run_id()).unwrap().unwrap();
    assert_eq!(stored.version_id, rec.version_id);
}

#[test]
fn the_cursor_moves_only_forward_from_the_value_seen() {
    let mut store = Store::open_in_memory().unwrap();
    store
        .upsert_schedule(&def("0 * * * *", SNAPSHOT), at(0))
        .unwrap();
    store
        .advance_schedule("etl", at(0), at(1), None, at(1))
        .unwrap();
    for (expected, new) in [(at(0), at(2)), (at(1), at(0))] {
        let err = store
            .advance_schedule("etl", expected, new, None, at(2))
            .unwrap_err();
        assert!(matches!(err, StoreError::Conflict(_)), "{err}");
    }
    assert_eq!(store.schedule("etl").unwrap().unwrap().cursor, at(1));
    let err = store
        .advance_schedule("nope", at(0), at(1), None, at(1))
        .unwrap_err();
    assert!(matches!(err, StoreError::NotFound(_)), "{err}");
}

#[test]
fn a_paused_schedule_cannot_advance_and_resume_checks_the_cursor() {
    let mut store = Store::open_in_memory().unwrap();
    store
        .upsert_schedule(&def("0 * * * *", SNAPSHOT), at(0))
        .unwrap();
    assert!(store.pause_schedule("etl", at(0)).unwrap());
    assert!(!store.pause_schedule("etl", at(0)).unwrap());
    let err = store
        .advance_schedule("etl", at(0), at(1), None, at(1))
        .unwrap_err();
    assert!(matches!(err, StoreError::Conflict(_)), "{err}");

    let err = store
        .resume_schedule("etl", at(5), at(6), None, at(6))
        .unwrap_err();
    assert!(matches!(err, StoreError::Conflict(_)), "{err}");
    let missed = batch(3, MissedReason::Paused);
    assert!(
        store
            .resume_schedule("etl", at(0), at(3), Some(&missed), at(3))
            .unwrap()
    );
    assert!(
        !store
            .resume_schedule("etl", at(3), at(4), None, at(4))
            .unwrap(),
        "not paused"
    );
    let rec = store.schedule("etl").unwrap().unwrap();
    assert!(!rec.paused);
    assert_eq!(rec.cursor, at(3));
    assert_eq!(rec.last_missed, Some(missed));
    assert_eq!(rec.missed_total, 3);

    for err in [
        store.pause_schedule("nope", at(0)).unwrap_err(),
        store
            .resume_schedule("nope", at(0), at(1), None, at(1))
            .unwrap_err(),
    ] {
        assert!(matches!(err, StoreError::NotFound(_)), "{err}");
    }
}

#[test]
fn missed_totals_add_up_and_the_last_batch_is_kept() {
    let mut store = Store::open_in_memory().unwrap();
    store
        .upsert_schedule(&def("0 * * * *", SNAPSHOT), at(0))
        .unwrap();
    let first = batch(2, MissedReason::CatchupOff);
    store
        .advance_schedule("etl", at(0), at(3), Some(&first), at(3))
        .unwrap();
    let mut second = batch(5, MissedReason::CatchupOff);
    second.at_least = true;
    store
        .advance_schedule("etl", at(3), at(9), Some(&second), at(9))
        .unwrap();
    // An empty batch records nothing.
    let empty = MissedBatch { count: 0, ..second };
    store
        .advance_schedule("etl", at(9), at(10), Some(&empty), at(10))
        .unwrap();
    let rec = store.schedule("etl").unwrap().unwrap();
    assert_eq!(rec.missed_total, 7);
    assert_eq!(rec.last_missed, Some(second));
    // The total saturates instead of overflowing.
    let huge = MissedBatch {
        count: u64::MAX,
        ..second
    };
    store
        .advance_schedule("etl", at(10), at(11), Some(&huge), at(11))
        .unwrap();
    let rec = store.schedule("etl").unwrap().unwrap();
    assert_eq!(rec.missed_total, i64::MAX as u64);
}

#[test]
fn migration_2_adds_schedules_to_an_existing_database() {
    let dir = TempDir::new("rf006-migrate");
    let run_id = {
        let mut store = Store::open(dir.db()).unwrap();
        let run = NewRun {
            workflow: "etl".into(),
            snapshot: SNAPSHOT.into(),
            run_key: "manual:1".into(),
            trigger: Trigger::Manual,
            logical_start: None,
            logical_end: None,
            tasks: vec![NewTask {
                task_id: "a".into(),
                max_attempts: 1,
            }],
        };
        store.create_run(&run, at(0)).unwrap().run_id().to_owned()
    };
    // Turn the file back into a version 1 database.
    {
        let conn = rusqlite::Connection::open(dir.db()).unwrap();
        conn.execute_batch("DROP TABLE schedule; DELETE FROM schema_migrations WHERE version = 2;")
            .unwrap();
    }
    let mut store = Store::open(dir.db()).unwrap();
    assert_eq!(LATEST_SCHEMA_VERSION, 2);
    assert_eq!(store.schema_version().unwrap(), 2);
    assert_eq!(store.applied_migrations().unwrap(), vec![1, 2]);
    assert!(store.run(&run_id).unwrap().is_some(), "existing runs kept");
    store
        .upsert_schedule(&def("0 * * * *", SNAPSHOT), at(1))
        .unwrap();
    drop(store);
    let store = Store::open(dir.db()).unwrap();
    assert_eq!(store.schedule("etl").unwrap().unwrap().cursor, at(1));
}

#[test]
fn the_schedule_table_rejects_inconsistent_rows() {
    let dir = TempDir::new("rf006-checks");
    let mut store = Store::open(dir.db()).unwrap();
    store
        .upsert_schedule(&def("0 * * * *", SNAPSHOT), at(0))
        .unwrap();
    drop(store);
    let conn = rusqlite::Connection::open(dir.db()).unwrap();
    for sql in [
        "UPDATE schedule SET paused = 2",
        "UPDATE schedule SET catchup = -1",
        "UPDATE schedule SET missed_reason = 'bogus', missed_count = 1",
        "UPDATE schedule SET missed_count = 3",
        "UPDATE schedule SET missed_reason = 'paused'",
        "UPDATE schedule SET missed_count = 0, missed_reason = 'paused'",
        "UPDATE schedule SET missed_total = -1",
    ] {
        assert!(conn.execute(sql, []).is_err(), "{sql}");
    }
    conn.execute(
        "UPDATE schedule SET missed_count = 1, missed_reason = 'paused'",
        [],
    )
    .unwrap();
}
