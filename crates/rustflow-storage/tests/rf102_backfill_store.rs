//! RF-102: the store side of explicit backfill — runs and cursor in one
//! transaction, the logical-key lookup and conflicts.
//! See specs/RF-102-backfill-and-intervals.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::UnixMillis;
use rustflow_storage::{CreatedRun, NewRun, NewTask, ScheduleDef, Store, StoreError, Trigger};

const SNAPSHOT: &str =
    "version: 1\nname: etl\nschedule: \"0 * * * *\"\ntasks:\n  a:\n    command: [\"true\"]\n";

fn at(s: i64) -> UnixMillis {
    UnixMillis(s * 1000)
}

fn def(cursor: UnixMillis) -> ScheduleDef {
    ScheduleDef {
        workflow: "etl".into(),
        snapshot: SNAPSHOT.into(),
        project: "default".into(),
        cron: "0 * * * *".into(),
        timezone: "UTC".into(),
        catchup: false,
        start_date: None,
        cursor: Some(cursor),
    }
}

fn backfill_run(start: i64, end: i64) -> NewRun {
    NewRun {
        workflow: "etl".into(),
        snapshot: SNAPSHOT.into(),
        project: "default".into(),
        run_key: format!("schedule:{}", at(end).to_rfc3339()),
        trigger: Trigger::Schedule,
        logical_start: Some(at(start)),
        logical_end: Some(at(end)),
        tasks: vec![NewTask {
            task_id: "a".into(),
            max_attempts: 1,
        }],
    }
}

#[test]
fn backfill_runs_are_created_together_and_move_the_cursor_forward() {
    let mut store = Store::open_in_memory().unwrap();
    store.upsert_schedule(&def(at(100)), at(100)).unwrap();
    let runs = vec![backfill_run(200, 300), backfill_run(300, 360)];
    let results = store
        .create_backfill_runs("etl", &runs, at(360), at(1000))
        .unwrap();
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(|r| matches!(r, CreatedRun::Created(_))));
    let rec = store.schedule("etl").unwrap().unwrap();
    assert_eq!(
        rec.cursor,
        at(360),
        "the cursor moves to the newest handled fire time"
    );
    assert!(!rec.paused, "the paused flag is left as it is");
    assert!(rec.last_missed.is_none(), "nothing is recorded as missed");
    assert_eq!(store.runs(Some("etl"), 10).unwrap().len(), 2);

    let r = store.run_by_logical_start("etl", at(200)).unwrap().unwrap();
    assert_eq!(r.trigger, Trigger::Schedule);
    assert_eq!(r.run_key, "schedule:1970-01-01T00:05:00.000Z");
    assert_eq!(r.logical_start, Some(at(200)));
    assert_eq!(r.logical_end, Some(at(300)));
    assert!(
        store
            .run_by_logical_start("etl", at(999))
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .run_by_logical_start("other", at(200))
            .unwrap()
            .is_none(),
        "another workflow has no such logical key"
    );
}

#[test]
fn the_cursor_never_moves_back_and_nothing_is_recorded_as_missed() {
    let mut store = Store::open_in_memory().unwrap();
    store.upsert_schedule(&def(at(900)), at(900)).unwrap();
    let results = store
        .create_backfill_runs("etl", &[backfill_run(200, 300)], at(300), at(1000))
        .unwrap();
    assert!(matches!(results.as_slice(), [CreatedRun::Created(_)]));
    let rec = store.schedule("etl").unwrap().unwrap();
    assert_eq!(rec.cursor, at(900), "a later cursor is kept");
    assert!(rec.last_missed.is_none(), "no missed batch is recorded");
}

#[test]
fn an_existing_scheduled_key_counts_as_that_run() {
    let mut store = Store::open_in_memory().unwrap();
    store.upsert_schedule(&def(at(100)), at(100)).unwrap();
    let first = store.create_run(&backfill_run(200, 300), at(100)).unwrap();
    assert!(matches!(first, CreatedRun::Created(_)));
    let results = store
        .create_backfill_runs(
            "etl",
            &[backfill_run(200, 300), backfill_run(300, 360)],
            at(360),
            at(1000),
        )
        .unwrap();
    assert_eq!(
        results[0],
        CreatedRun::Existing(first.run_id().to_owned()),
        "the same scheduled run, not a new one"
    );
    assert!(matches!(results[1], CreatedRun::Created(_)));
    assert_eq!(store.runs(Some("etl"), 10).unwrap().len(), 2);
}

#[test]
fn a_run_key_held_by_another_trigger_is_a_conflict_and_creates_nothing() {
    let mut store = Store::open_in_memory().unwrap();
    store.upsert_schedule(&def(at(100)), at(100)).unwrap();
    let taken = NewRun {
        trigger: Trigger::Manual,
        run_key: "schedule:1970-01-01T00:05:00.000Z".into(),
        ..backfill_run(200, 300)
    };
    let id = store
        .create_run(&taken, at(100))
        .unwrap()
        .run_id()
        .to_owned();
    let err = store
        .create_backfill_runs(
            "etl",
            &[backfill_run(300, 360), backfill_run(200, 300)],
            at(360),
            at(1000),
        )
        .unwrap_err();
    assert!(matches!(err, StoreError::Conflict(_)), "{err}");
    assert!(err.to_string().contains(&id), "{err}");
    assert_eq!(
        store.runs(Some("etl"), 10).unwrap().len(),
        1,
        "the earlier run of the request was rolled back too"
    );
    assert_eq!(
        store.schedule("etl").unwrap().unwrap().cursor,
        at(100),
        "the cursor did not move"
    );
}

#[test]
fn runs_that_are_not_scheduled_runs_of_the_workflow_are_refused() {
    let mut store = Store::open_in_memory().unwrap();
    store.upsert_schedule(&def(at(100)), at(100)).unwrap();
    let wrong_trigger = NewRun {
        trigger: Trigger::Manual,
        ..backfill_run(200, 300)
    };
    let err = store
        .create_backfill_runs("etl", &[wrong_trigger], at(300), at(1000))
        .unwrap_err();
    assert!(matches!(err, StoreError::Conflict(_)), "{err}");
    let wrong_workflow = NewRun {
        workflow: "other".into(),
        project: "default".into(),
        ..backfill_run(200, 300)
    };
    let err = store
        .create_backfill_runs("etl", &[wrong_workflow], at(300), at(1000))
        .unwrap_err();
    assert!(matches!(err, StoreError::Conflict(_)), "{err}");
    assert!(store.runs(None, 10).unwrap().is_empty());
    assert_eq!(store.schedule("etl").unwrap().unwrap().cursor, at(100));
}
