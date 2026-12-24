//! RF-102: a schedule's `start_date` and `run_immediately`.
//! See specs/RF-102-backfill-and-intervals.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::{UnixMillis, days_from_civil};
use rustflow_scheduler::{evaluate_schedules, register_schedule};
use rustflow_storage::{CreatedRun, RunRecord, Store, Trigger};

fn utc(y: i64, mo: u32, d: u32, h: i64, mi: i64) -> UnixMillis {
    let days = days_from_civil(y, mo, d).unwrap();
    UnixMillis(((days * 24 + h) * 60 + mi) * 60_000)
}

fn pipeline(name: &str, schedule: &str, timezone: &str, extra: &str) -> String {
    format!(
        "version: 1\nname: {name}\nschedule: \"{schedule}\"\ntimezone: {timezone}\n{extra}tasks:\n  a:\n    command: [\"true\"]\n"
    )
}

fn runs(store: &Store, workflow: &str) -> Vec<RunRecord> {
    let mut r = store.runs(Some(workflow), 1000).unwrap();
    r.sort_by_key(|r| r.logical_end);
    r
}

fn intervals(store: &Store, workflow: &str) -> Vec<(UnixMillis, UnixMillis)> {
    runs(store, workflow)
        .iter()
        .filter(|r| r.trigger == Trigger::Schedule)
        .map(|r| (r.logical_start.unwrap(), r.logical_end.unwrap()))
        .collect()
}

#[test]
fn a_start_date_is_the_earliest_interval_start() {
    // Daily at 00:00 UTC, start date 2026-12-15, registered on the 18th.
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline("etl", "0 0 * * *", "UTC", "start_date: \"2026-12-15\"\n");
    let rec = register_schedule(&mut store, &p, utc(2026, 12, 18, 12, 0))
        .unwrap()
        .unwrap();
    assert_eq!(
        rec.start_date,
        Some(utc(2026, 12, 15, 0, 0)),
        "a bare date is midnight in the schedule's timezone"
    );
    assert_eq!(
        rec.cursor,
        utc(2026, 12, 15, 0, 0),
        "the cursor starts at the first fire time at or after the start date"
    );

    // Catchup off: only the latest missed interval runs.
    let r = evaluate_schedules(&mut store, utc(2026, 12, 18, 12, 0)).unwrap();
    assert_eq!(r.created.len(), 1);
    assert_eq!(r.created[0].logical_end, utc(2026, 12, 18, 0, 0));
    assert_eq!(r.created[0].logical_start, utc(2026, 12, 17, 0, 0));
    assert_eq!(r.missed.len(), 1);
    let m = &r.missed[0];
    assert_eq!(
        m.batch.count, 2,
        "fires on the 16th and 17th; the fire on the 18th is the run"
    );
    assert_eq!(m.batch.first, utc(2026, 12, 16, 0, 0));
    assert_eq!(m.batch.last, utc(2026, 12, 17, 0, 0));
    assert_eq!(
        intervals(&store, "etl"),
        vec![(utc(2026, 12, 17, 0, 0), utc(2026, 12, 18, 0, 0))]
    );
}

#[test]
fn with_catchup_on_every_interval_from_the_start_date_runs_in_order() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline(
        "etl",
        "0 0 * * *",
        "UTC",
        "catchup: true\nstart_date: \"2026-12-15\"\n",
    );
    register_schedule(&mut store, &p, utc(2026, 12, 18, 12, 0)).unwrap();
    let r = evaluate_schedules(&mut store, utc(2026, 12, 18, 12, 0)).unwrap();
    let ends: Vec<_> = r.created.iter().map(|c| c.logical_end).collect();
    assert_eq!(
        ends,
        vec![
            utc(2026, 12, 16, 0, 0),
            utc(2026, 12, 17, 0, 0),
            utc(2026, 12, 18, 0, 0)
        ]
    );
    assert!(r.missed.is_empty());
    assert_eq!(
        intervals(&store, "etl"),
        vec![
            (utc(2026, 12, 15, 0, 0), utc(2026, 12, 16, 0, 0)),
            (utc(2026, 12, 16, 0, 0), utc(2026, 12, 17, 0, 0)),
            (utc(2026, 12, 17, 0, 0), utc(2026, 12, 18, 0, 0)),
        ]
    );
}

#[test]
fn a_future_start_date_creates_nothing_until_its_first_interval_ends() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline("etl", "0 0 * * *", "UTC", "start_date: \"2026-12-20\"\n");
    register_schedule(&mut store, &p, utc(2026, 12, 18, 12, 0)).unwrap();
    assert!(
        evaluate_schedules(&mut store, utc(2026, 12, 20, 23, 59))
            .unwrap()
            .created
            .is_empty(),
        "an interval that starts on the 20th ends on the 21st"
    );
    let r = evaluate_schedules(&mut store, utc(2026, 12, 21, 0, 0)).unwrap();
    assert_eq!(r.created.len(), 1);
    assert_eq!(r.created[0].logical_start, utc(2026, 12, 20, 0, 0));
    assert_eq!(r.created[0].logical_end, utc(2026, 12, 21, 0, 0));
}

#[test]
fn a_date_only_start_date_is_midnight_in_the_schedule_timezone() {
    // Daily at 09:00 in Bangkok is 02:00 UTC. The start date is local
    // midnight, 17:00 UTC the day before.
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline(
        "bkk",
        "0 9 * * *",
        "Asia/Bangkok",
        "catchup: true\nstart_date: \"2026-12-18\"\n",
    );
    let rec = register_schedule(&mut store, &p, utc(2026, 12, 17, 12, 0))
        .unwrap()
        .unwrap();
    assert_eq!(rec.start_date, Some(utc(2026, 12, 17, 17, 0)));
    assert_eq!(
        rec.cursor,
        utc(2026, 12, 18, 2, 0),
        "the first fire time at or after local midnight is 09:00 Bangkok"
    );
    // The 09:00 fire on the 18th ends an interval that started on the 17th,
    // before the start date, so the first run interval starts at 09:00 on
    // the 18th and ends at 09:00 on the 19th.
    let r = evaluate_schedules(&mut store, utc(2026, 12, 19, 2, 30)).unwrap();
    assert_eq!(r.created.len(), 1);
    assert_eq!(r.created[0].logical_start, utc(2026, 12, 18, 2, 0));
    assert_eq!(r.created[0].logical_end, utc(2026, 12, 19, 2, 0));
}

#[test]
fn an_offset_timestamp_start_date_is_taken_as_written() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline(
        "etl",
        "0 0 * * *",
        "Asia/Bangkok",
        "start_date: \"2026-12-15T00:00:00+07:00\"\n",
    );
    let rec = register_schedule(&mut store, &p, utc(2026, 12, 18, 12, 0))
        .unwrap()
        .unwrap();
    assert_eq!(
        rec.start_date,
        Some(utc(2026, 12, 14, 17, 0)),
        "2026-12-15 00:00 +07:00 is 2026-12-14 17:00 UTC"
    );
}

#[test]
fn run_immediately_creates_the_interval_containing_registration() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline("hourly", "0 * * * *", "UTC", "run_immediately: true\n");
    let at = utc(2026, 12, 18, 0, 30);
    let rec = register_schedule(&mut store, &p, at).unwrap().unwrap();
    assert_eq!(rec.cursor, at, "the cursor is still registration time");
    let got = runs(&store, "hourly");
    assert_eq!(got.len(), 1, "the current interval runs at once");
    let run = &got[0];
    assert_eq!(run.logical_start, Some(utc(2026, 12, 18, 0, 0)));
    assert_eq!(run.logical_end, Some(utc(2026, 12, 18, 1, 0)));
    assert_eq!(run.run_key, "schedule:2026-12-18T01:00:00.000Z");
    assert_eq!(run.trigger, Trigger::Schedule);

    // The evaluation at 01:00 finds the run already there and moves on.
    let r = evaluate_schedules(&mut store, utc(2026, 12, 18, 1, 0)).unwrap();
    assert!(r.created.is_empty(), "{r:?}");
    let r = evaluate_schedules(&mut store, utc(2026, 12, 18, 2, 0)).unwrap();
    assert_eq!(r.created.len(), 1);
    assert_eq!(r.created[0].logical_end, utc(2026, 12, 18, 2, 0));
    assert_eq!(
        intervals(&store, "hourly"),
        vec![
            (utc(2026, 12, 18, 0, 0), utc(2026, 12, 18, 1, 0)),
            (utc(2026, 12, 18, 1, 0), utc(2026, 12, 18, 2, 0)),
        ]
    );
}

#[test]
fn without_run_immediately_nothing_runs_until_the_interval_ends() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline("hourly", "0 * * * *", "UTC", "");
    register_schedule(&mut store, &p, utc(2026, 12, 18, 0, 30)).unwrap();
    assert!(runs(&store, "hourly").is_empty());
    evaluate_schedules(&mut store, utc(2026, 12, 18, 1, 0)).unwrap();
    assert_eq!(
        intervals(&store, "hourly"),
        vec![(utc(2026, 12, 18, 0, 0), utc(2026, 12, 18, 1, 0))]
    );
}

#[test]
fn run_immediately_does_nothing_before_a_future_start_date() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline(
        "etl",
        "0 0 * * *",
        "UTC",
        "run_immediately: true\nstart_date: \"2026-12-20\"\n",
    );
    register_schedule(&mut store, &p, utc(2026, 12, 18, 12, 0)).unwrap();
    assert!(runs(&store, "etl").is_empty());

    // With an aligned start date in the past, the interval starting at the
    // start date runs at once.
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline(
        "etl",
        "0 0 * * *",
        "UTC",
        "run_immediately: true\nstart_date: \"2026-12-18\"\n",
    );
    register_schedule(&mut store, &p, utc(2026, 12, 18, 12, 0)).unwrap();
    assert_eq!(
        intervals(&store, "etl"),
        vec![(utc(2026, 12, 18, 0, 0), utc(2026, 12, 19, 0, 0))]
    );
}

#[test]
fn registering_twice_with_run_immediately_keeps_one_run() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline("hourly", "0 * * * *", "UTC", "run_immediately: true\n");
    register_schedule(&mut store, &p, utc(2026, 12, 18, 0, 30)).unwrap();
    register_schedule(&mut store, &p, utc(2026, 12, 18, 0, 45)).unwrap();
    assert_eq!(runs(&store, "hourly").len(), 1);
    let rec = store.schedule("hourly").unwrap().unwrap();
    assert_eq!(rec.cursor, utc(2026, 12, 18, 0, 30), "cursor kept");
}

#[test]
fn moving_the_start_date_later_skips_intervals_before_it() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline(
        "etl",
        "0 0 * * *",
        "UTC",
        "catchup: true\nstart_date: \"2026-12-10\"\n",
    );
    register_schedule(&mut store, &p, utc(2026, 12, 18, 12, 0)).unwrap();
    let p = pipeline(
        "etl",
        "0 0 * * *",
        "UTC",
        "catchup: true\nstart_date: \"2026-12-17\"\n",
    );
    let rec = register_schedule(&mut store, &p, utc(2026, 12, 18, 12, 0))
        .unwrap()
        .unwrap();
    assert_eq!(rec.start_date, Some(utc(2026, 12, 17, 0, 0)));
    assert_eq!(rec.cursor, utc(2026, 12, 10, 0, 0), "stored cursor kept");

    let r = evaluate_schedules(&mut store, utc(2026, 12, 18, 12, 0)).unwrap();
    assert_eq!(r.created.len(), 1);
    assert_eq!(r.created[0].logical_start, utc(2026, 12, 17, 0, 0));
    assert_eq!(r.created[0].logical_end, utc(2026, 12, 18, 0, 0));
    assert!(
        r.missed.is_empty(),
        "intervals before the start date are not missed ones"
    );
    assert!(r.skipped.is_empty(), "{:?}", r.skipped);
}

#[test]
fn moving_the_start_date_earlier_does_not_run_intervals_again() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline(
        "etl",
        "0 0 * * *",
        "UTC",
        "catchup: true\nstart_date: \"2026-12-17\"\n",
    );
    register_schedule(&mut store, &p, utc(2026, 12, 18, 12, 0)).unwrap();
    evaluate_schedules(&mut store, utc(2026, 12, 18, 12, 0)).unwrap();
    let p = pipeline(
        "etl",
        "0 0 * * *",
        "UTC",
        "catchup: true\nstart_date: \"2026-12-10\"\n",
    );
    register_schedule(&mut store, &p, utc(2026, 12, 18, 12, 30)).unwrap();
    let r = evaluate_schedules(&mut store, utc(2026, 12, 19, 0, 0)).unwrap();
    let ends: Vec<_> = r.created.iter().map(|c| c.logical_end).collect();
    assert_eq!(ends, vec![utc(2026, 12, 19, 0, 0)]);
    assert_eq!(
        intervals(&store, "etl"),
        vec![
            (utc(2026, 12, 17, 0, 0), utc(2026, 12, 18, 0, 0)),
            (utc(2026, 12, 18, 0, 0), utc(2026, 12, 19, 0, 0)),
        ]
    );
}

#[test]
fn a_logical_date_already_held_by_another_run_is_not_created_again() {
    use rustflow_storage::{NewRun, NewTask};
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline("etl", "0 0 * * *", "UTC", "");
    // A run from any trigger already holds the interval [18th, 19th).
    let seeded = store
        .create_run(
            &NewRun {
                workflow: "etl".into(),
                snapshot: p.clone(),
                project: "default".into(),
                run_key: "manual:seeded".into(),
                trigger: Trigger::Manual,
                logical_start: Some(utc(2026, 12, 18, 0, 0)),
                logical_end: Some(utc(2026, 12, 19, 0, 0)),
                tasks: vec![NewTask {
                    task_id: "a".into(),
                    max_attempts: 1,
                }],
            },
            utc(2026, 12, 18, 1, 0),
        )
        .unwrap();
    assert!(matches!(seeded, CreatedRun::Created(_)));

    register_schedule(&mut store, &p, utc(2026, 12, 18, 12, 0)).unwrap();
    let r = evaluate_schedules(&mut store, utc(2026, 12, 19, 0, 0)).unwrap();
    assert!(r.created.is_empty(), "the logical date is taken: {r:?}");
    assert!(r.skipped.is_empty(), "{:?}", r.skipped);
    assert_eq!(runs(&store, "etl").len(), 1);
    assert_eq!(
        store.schedule("etl").unwrap().unwrap().cursor,
        utc(2026, 12, 19, 0, 0),
        "the cursor moved past the taken interval"
    );

    // The next interval is new and runs normally.
    let r = evaluate_schedules(&mut store, utc(2026, 12, 20, 0, 0)).unwrap();
    assert_eq!(r.created.len(), 1);
    assert_eq!(r.created[0].logical_end, utc(2026, 12, 20, 0, 0));
    assert_eq!(runs(&store, "etl").len(), 2);
}
