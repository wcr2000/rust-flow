//! RF-102: stored start date and one run per workflow and logical date.
//! See specs/RF-102-backfill-and-intervals.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::UnixMillis;
use rustflow_storage::{CreatedRun, NewRun, NewTask, ScheduleDef, Store, Trigger};

const SNAPSHOT: &str =
    "version: 1\nname: etl\nschedule: \"0 * * * *\"\ntasks:\n  a:\n    command: [\"true\"]\n";

fn at(s: i64) -> UnixMillis {
    UnixMillis(s * 1000)
}

fn def(start_date: Option<UnixMillis>) -> ScheduleDef {
    ScheduleDef {
        workflow: "etl".into(),
        snapshot: SNAPSHOT.into(),
        project: "default".into(),
        cron: "0 * * * *".into(),
        timezone: "UTC".into(),
        catchup: false,
        start_date,
        cursor: None,
    }
}

fn run(key: &str, start: Option<UnixMillis>, end: Option<UnixMillis>) -> NewRun {
    NewRun {
        workflow: "etl".into(),
        snapshot: SNAPSHOT.into(),
        project: "default".into(),
        run_key: key.into(),
        trigger: Trigger::Manual,
        logical_start: start,
        logical_end: end,
        tasks: vec![NewTask {
            task_id: "a".into(),
            max_attempts: 1,
        }],
    }
}

#[test]
fn start_date_round_trips_and_updates_while_the_cursor_stays() {
    let mut store = Store::open_in_memory().unwrap();
    let rec = store.upsert_schedule(&def(Some(at(10))), at(50)).unwrap();
    assert_eq!(rec.start_date, Some(at(10)));
    assert_eq!(rec.cursor, at(50), "no explicit cursor: registration time");

    let rec = store.upsert_schedule(&def(None), at(60)).unwrap();
    assert_eq!(
        rec.start_date, None,
        "re-registering replaces the start date"
    );
    assert_eq!(rec.cursor, at(50), "cursor kept");

    let rec = store.upsert_schedule(&def(Some(at(20))), at(70)).unwrap();
    assert_eq!(rec.start_date, Some(at(20)));
    assert_eq!(
        store.schedule("etl").unwrap().unwrap().start_date,
        Some(at(20))
    );
}

#[test]
fn explicit_cursor_is_used_only_when_the_schedule_is_new() {
    let mut store = Store::open_in_memory().unwrap();
    let mut d = def(None);
    d.cursor = Some(at(5));
    let rec = store.upsert_schedule(&d, at(50)).unwrap();
    assert_eq!(rec.cursor, at(5));
    let mut d = def(None);
    d.cursor = Some(at(90));
    let rec = store.upsert_schedule(&d, at(60)).unwrap();
    assert_eq!(rec.cursor, at(5), "kept");
}

#[test]
fn a_second_run_with_the_same_logical_date_is_the_existing_run() {
    let mut store = Store::open_in_memory().unwrap();
    let CreatedRun::Created(first) = store
        .create_run(&run("manual:a", Some(at(100)), Some(at(200))), at(0))
        .unwrap()
    else {
        panic!("first run must be created");
    };
    let again = store
        .create_run(&run("manual:b", Some(at(100)), Some(at(200))), at(0))
        .unwrap();
    assert_eq!(again, CreatedRun::Existing(first.clone()));
    let scheduled = store
        .create_run(
            &NewRun {
                trigger: Trigger::Schedule,
                run_key: "schedule:other".into(),
                ..run("ignored", Some(at(100)), Some(at(200)))
            },
            at(0),
        )
        .unwrap();
    assert_eq!(
        scheduled,
        CreatedRun::Existing(first),
        "the logical date is taken across triggers"
    );
    assert_eq!(store.runs(Some("etl"), 10).unwrap().len(), 1);
}

#[test]
fn runs_without_a_logical_date_are_not_limited() {
    let mut store = Store::open_in_memory().unwrap();
    for i in 0..3 {
        let r = store
            .create_run(&run(&format!("manual:{i}"), None, None), at(0))
            .unwrap();
        assert!(matches!(r, CreatedRun::Created(_)));
    }
    assert_eq!(store.runs(Some("etl"), 10).unwrap().len(), 3);
}
