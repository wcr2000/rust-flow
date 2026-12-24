//! RF-102 part 2: explicit backfill — dry run, bounded creation, cursor and
//! the interval rules shared with live evaluation.
//! See specs/RF-102-backfill-and-intervals.md and
//! docs/adr/ADR-010-explicit-backfill.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::{UnixMillis, days_from_civil};
use rustflow_scheduler::{
    BackfillRequest, MAX_BACKFILL_RUNS, MAX_BACKFILL_TRUNCATED, SchedulerError, backfill_schedule,
    evaluate_schedules, register_schedule,
};
use rustflow_storage::{NewRun, NewTask, RunRecord, Store, StoreError, Trigger};

fn utc(y: i64, mo: u32, d: u32, h: i64, mi: i64) -> UnixMillis {
    let days = days_from_civil(y, mo, d).unwrap();
    UnixMillis(((days * 24 + h) * 60 + mi) * 60_000)
}

fn pipeline(name: &str, schedule: &str, timezone: &str, extra: &str) -> String {
    format!(
        "version: 1\nname: {name}\nschedule: \"{schedule}\"\ntimezone: {timezone}\n{extra}tasks:\n  a:\n    command: [\"true\"]\n"
    )
}

fn req(workflow: &str, from: &str, to: &str) -> BackfillRequest {
    BackfillRequest {
        workflow: workflow.to_owned(),
        from: from.to_owned(),
        to: to.to_owned(),
        max_runs: None,
        dry_run: false,
    }
}

fn runs(store: &Store, workflow: &str) -> Vec<RunRecord> {
    let mut r = store.runs(Some(workflow), 1000).unwrap();
    r.sort_by_key(|r| r.logical_end);
    r
}

fn cursor(store: &Store, workflow: &str) -> UnixMillis {
    store.schedule(workflow).unwrap().unwrap().cursor
}

#[test]
fn a_dry_run_reports_the_plan_and_writes_nothing() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline("etl", "0 0 * * *", "UTC", "");
    let now = utc(2026, 12, 18, 12, 0);
    register_schedule(&mut store, &p, now).unwrap();
    let before = cursor(&store, "etl");

    let mut r = req("etl", "2026-12-10", "2026-12-12");
    r.dry_run = true;
    let report = backfill_schedule(&mut store, &r, now).unwrap();
    assert!(report.dry_run);
    assert_eq!(report.workflow, "etl");
    assert_eq!(report.from, utc(2026, 12, 10, 0, 0));
    assert_eq!(report.to, utc(2026, 12, 12, 0, 0));
    assert_eq!(report.max_runs, MAX_BACKFILL_RUNS);
    let ends: Vec<_> = report.created.iter().map(|c| c.logical_end).collect();
    assert_eq!(
        ends,
        vec![
            utc(2026, 12, 10, 0, 0),
            utc(2026, 12, 11, 0, 0),
            utc(2026, 12, 12, 0, 0),
        ],
        "oldest first"
    );
    assert!(report.created.iter().all(|c| c.run_id.is_none()));
    assert_eq!(report.created[0].logical_start, utc(2026, 12, 9, 0, 0));
    assert_eq!(
        report.created[0].run_key,
        "schedule:2026-12-10T00:00:00.000Z"
    );
    assert_eq!(report.existing, 0);
    assert_eq!(report.skipped, 0);
    assert_eq!(report.truncated, 0);
    assert!(!report.truncated_at_least);

    assert!(runs(&store, "etl").is_empty(), "a dry run writes no run");
    assert_eq!(cursor(&store, "etl"), before, "and moves no cursor");
}

#[test]
fn backfill_creates_the_runs_oldest_first_and_moves_the_cursor() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline("etl", "0 0 * * *", "UTC", "start_date: \"2026-12-01\"\n");
    let now = utc(2026, 12, 18, 12, 0);
    register_schedule(&mut store, &p, now).unwrap();
    assert_eq!(
        cursor(&store, "etl"),
        utc(2026, 12, 1, 0, 0),
        "the schedule starts at its start date"
    );

    let report =
        backfill_schedule(&mut store, &req("etl", "2026-12-10", "2026-12-12"), now).unwrap();
    assert!(!report.dry_run);
    let ids: Vec<_> = report
        .created
        .iter()
        .map(|c| c.run_id.clone().unwrap())
        .collect();
    assert_eq!(ids.len(), 3);
    assert_eq!(report.created[2].logical_end, utc(2026, 12, 12, 0, 0));

    let stored = runs(&store, "etl");
    assert_eq!(stored.len(), 3);
    assert_eq!(
        stored.iter().map(|r| r.run_id.clone()).collect::<Vec<_>>(),
        ids,
        "the reported runs are the stored ones, oldest first"
    );
    assert!(stored.iter().all(|r| r.trigger == Trigger::Schedule));
    assert_eq!(stored[0].logical_start, Some(utc(2026, 12, 9, 0, 0)));
    assert_eq!(stored[0].logical_end, Some(utc(2026, 12, 10, 0, 0)));
    assert_eq!(
        stored[0].run_key, "schedule:2026-12-10T00:00:00.000Z",
        "the key the schedule itself would use"
    );
    let rec = store.schedule("etl").unwrap().unwrap();
    assert_eq!(
        rec.cursor,
        utc(2026, 12, 12, 0, 0),
        "the cursor moved to the newest handled fire time"
    );
    assert!(rec.last_missed.is_none(), "nothing is recorded as missed");
    assert!(!rec.paused);
}

#[test]
fn intervals_before_the_start_date_are_skipped() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline("etl", "0 0 * * *", "UTC", "start_date: \"2026-12-11\"\n");
    let now = utc(2026, 12, 18, 12, 0);
    register_schedule(&mut store, &p, now).unwrap();
    assert_eq!(cursor(&store, "etl"), utc(2026, 12, 11, 0, 0));

    let report =
        backfill_schedule(&mut store, &req("etl", "2026-12-10", "2026-12-12"), now).unwrap();
    assert_eq!(
        report.skipped, 2,
        "the fire times of the 10th and the 11th close intervals that start before the start date"
    );
    assert_eq!(report.created.len(), 1);
    assert_eq!(report.created[0].logical_start, utc(2026, 12, 11, 0, 0));
    assert_eq!(report.created[0].logical_end, utc(2026, 12, 12, 0, 0));
    assert_eq!(runs(&store, "etl").len(), 1);
    assert_eq!(cursor(&store, "etl"), utc(2026, 12, 12, 0, 0));
}

#[test]
fn a_range_entirely_before_the_start_date_changes_nothing() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline("etl", "0 0 * * *", "UTC", "start_date: \"2026-12-11\"\n");
    let now = utc(2026, 12, 18, 12, 0);
    register_schedule(&mut store, &p, now).unwrap();

    let report =
        backfill_schedule(&mut store, &req("etl", "2026-12-05", "2026-12-11"), now).unwrap();
    assert_eq!(report.skipped, 7);
    assert!(report.created.is_empty());
    assert_eq!(report.existing, 0);
    assert_eq!(report.truncated, 0);
    assert!(runs(&store, "etl").is_empty());
    assert_eq!(
        cursor(&store, "etl"),
        utc(2026, 12, 11, 0, 0),
        "a skipped fire time never moves the cursor"
    );
}

#[test]
fn a_second_request_counts_existing_runs_and_later_evaluation_continues() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline(
        "etl",
        "0 0 * * *",
        "UTC",
        "catchup: true\nstart_date: \"2026-12-01\"\n",
    );
    let now = utc(2026, 12, 18, 12, 0);
    register_schedule(&mut store, &p, now).unwrap();

    let first =
        backfill_schedule(&mut store, &req("etl", "2026-12-10", "2026-12-12"), now).unwrap();
    assert_eq!(first.created.len(), 3);
    let again =
        backfill_schedule(&mut store, &req("etl", "2026-12-10", "2026-12-12"), now).unwrap();
    assert!(again.created.is_empty(), "no duplicate run");
    assert_eq!(again.existing, 3);
    assert_eq!(again.skipped, 0);
    assert_eq!(runs(&store, "etl").len(), 3);

    // The next evaluation finds the backfilled intervals by key and runs
    // only the intervals after them.
    let r = evaluate_schedules(&mut store, now).unwrap();
    assert!(
        r.missed.is_empty(),
        "backfilled intervals are not missed: {:?}",
        r.missed
    );
    let ends: Vec<_> = r.created.iter().map(|c| c.logical_end).collect();
    assert_eq!(
        ends,
        vec![
            utc(2026, 12, 13, 0, 0),
            utc(2026, 12, 14, 0, 0),
            utc(2026, 12, 15, 0, 0),
            utc(2026, 12, 16, 0, 0),
            utc(2026, 12, 17, 0, 0),
            utc(2026, 12, 18, 0, 0),
        ]
    );
    assert_eq!(runs(&store, "etl").len(), 9);
}

#[test]
fn a_fire_time_already_run_by_the_schedule_is_existing() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline(
        "etl",
        "0 0 * * *",
        "UTC",
        "catchup: true\nstart_date: \"2026-12-01\"\n",
    );
    let now = utc(2026, 12, 18, 12, 0);
    register_schedule(&mut store, &p, now).unwrap();
    let r = evaluate_schedules(&mut store, now).unwrap();
    assert_eq!(r.created.len(), 17, "the fire times of the 2nd to the 18th");

    let report =
        backfill_schedule(&mut store, &req("etl", "2026-12-10", "2026-12-12"), now).unwrap();
    assert!(report.created.is_empty());
    assert_eq!(report.existing, 3);
    assert_eq!(report.skipped, 0);
    assert_eq!(runs(&store, "etl").len(), 17);
}

#[test]
fn max_runs_bounds_one_request_and_a_repeat_continues() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline("etl", "0 0 * * *", "UTC", "start_date: \"2026-12-01\"\n");
    let now = utc(2026, 12, 18, 12, 0);
    register_schedule(&mut store, &p, now).unwrap();

    let mut r = req("etl", "2026-12-10", "2026-12-17");
    r.max_runs = Some(2);
    let first = backfill_schedule(&mut store, &r, now).unwrap();
    assert_eq!(first.max_runs, 2);
    assert_eq!(first.created.len(), 2);
    assert_eq!(first.truncated, 6);
    assert!(!first.truncated_at_least);
    assert_eq!(first.created[1].logical_end, utc(2026, 12, 11, 0, 0));
    assert_eq!(
        cursor(&store, "etl"),
        utc(2026, 12, 11, 0, 0),
        "the cursor stops at the newest handled fire time, not at a truncated one"
    );

    let second = backfill_schedule(&mut store, &r, now).unwrap();
    assert_eq!(second.existing, 2, "existing runs do not use up the limit");
    assert_eq!(second.created.len(), 2);
    assert_eq!(second.created[0].logical_end, utc(2026, 12, 12, 0, 0));
    assert_eq!(second.truncated, 4);

    let third =
        backfill_schedule(&mut store, &req("etl", "2026-12-10", "2026-12-17"), now).unwrap();
    assert_eq!(third.existing, 4);
    assert_eq!(third.created.len(), 4);
    assert_eq!(third.truncated, 0);
    assert!(!third.truncated_at_least);
    assert_eq!(runs(&store, "etl").len(), 8);
}

#[test]
fn the_truncated_count_is_bounded_and_flagged() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline("etl", "0 * * * *", "UTC", "");
    let now = utc(2026, 12, 18, 12, 0);
    register_schedule(&mut store, &p, now).unwrap();

    let mut r = req("etl", "2015-01-01", "2026-12-18T12:00:00Z");
    r.max_runs = Some(1);
    let report = backfill_schedule(&mut store, &r, now).unwrap();
    assert_eq!(report.created.len(), 1);
    assert_eq!(report.truncated, MAX_BACKFILL_TRUNCATED);
    assert!(report.truncated_at_least);
    assert_eq!(runs(&store, "etl").len(), 1);
}

#[test]
fn a_paused_schedule_can_be_backfilled_and_stays_paused() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline("etl", "0 0 * * *", "UTC", "start_date: \"2026-12-01\"\n");
    let now = utc(2026, 12, 18, 12, 0);
    register_schedule(&mut store, &p, now).unwrap();
    assert!(store.pause_schedule("etl", now).unwrap());

    let report =
        backfill_schedule(&mut store, &req("etl", "2026-12-10", "2026-12-11"), now).unwrap();
    assert_eq!(report.created.len(), 2);
    let rec = store.schedule("etl").unwrap().unwrap();
    assert!(rec.paused, "the schedule stays paused");
    assert_eq!(rec.cursor, utc(2026, 12, 11, 0, 0));
}

#[test]
fn a_run_key_held_by_a_manual_run_is_a_conflict_and_creates_nothing() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline("etl", "0 0 * * *", "UTC", "start_date: \"2026-12-01\"\n");
    let now = utc(2026, 12, 18, 12, 0);
    register_schedule(&mut store, &p, now).unwrap();
    let manual = NewRun {
        workflow: "etl".into(),
        snapshot: p.clone(),
        project: "default".into(),
        run_key: "schedule:2026-12-11T00:00:00.000Z".into(),
        trigger: Trigger::Manual,
        logical_start: None,
        logical_end: None,
        tasks: vec![NewTask {
            task_id: "a".into(),
            max_attempts: 1,
        }],
    };
    store.create_run(&manual, now).unwrap();

    let err =
        backfill_schedule(&mut store, &req("etl", "2026-12-10", "2026-12-12"), now).unwrap_err();
    assert!(
        matches!(err, SchedulerError::Store(StoreError::Conflict(_))),
        "{err}"
    );
    assert_eq!(runs(&store, "etl").len(), 1, "nothing else was created");
    assert_eq!(
        cursor(&store, "etl"),
        utc(2026, 12, 1, 0, 0),
        "the cursor did not move"
    );
}

#[test]
fn dates_use_the_schedule_timezone_and_offsets_are_taken_as_written() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline(
        "bkk",
        "0 0 * * *",
        "Asia/Bangkok",
        "start_date: \"2026-12-01\"\n",
    );
    let now = utc(2026, 12, 18, 12, 0);
    register_schedule(&mut store, &p, now).unwrap();

    let report =
        backfill_schedule(&mut store, &req("bkk", "2026-12-10", "2026-12-11"), now).unwrap();
    assert_eq!(
        report.from,
        utc(2026, 12, 9, 17, 0),
        "midnight in Bangkok is 17:00 UTC the day before"
    );
    assert_eq!(report.to, utc(2026, 12, 10, 17, 0));
    assert_eq!(report.created.len(), 2);
    assert_eq!(report.created[0].logical_start, utc(2026, 12, 8, 17, 0));
    assert_eq!(report.created[0].logical_end, utc(2026, 12, 9, 17, 0));
    assert_eq!(report.created[1].logical_end, utc(2026, 12, 10, 17, 0));

    let report = backfill_schedule(
        &mut store,
        &req(
            "bkk",
            "2026-12-12T00:00:00+07:00",
            "2026-12-12T00:00:00+07:00",
        ),
        now,
    )
    .unwrap();
    assert_eq!(report.from, utc(2026, 12, 11, 17, 0));
    assert_eq!(report.created.len(), 1);
    assert_eq!(report.created[0].logical_end, utc(2026, 12, 11, 17, 0));
}

#[test]
fn refused_requests_are_invalid_backfill_and_write_nothing() {
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline("etl", "0 0 * * *", "UTC", "start_date: \"2026-12-01\"\n");
    let now = utc(2026, 12, 18, 12, 0);
    register_schedule(&mut store, &p, now).unwrap();
    let before = cursor(&store, "etl");

    let mut cases = vec![
        (req("etl", "2026-12-12", "2026-12-10"), "from is after to"),
        (req("etl", "2026-12-10", "2026-12-19"), "to is after now"),
        (
            req("etl", "2026-12-10", "2026-12-18T12:00:01Z"),
            "to is just after now",
        ),
        (req("etl", "2026-13-01", "2026-12-10"), "not a date"),
        (req("etl", "2026-12-10T00:00:00", "2026-12-12"), "no offset"),
        (req("etl", "2026-02-30", "2026-03-01"), "not a real date"),
        (req("etl", "yesterday", "2026-12-12"), "not a timestamp"),
    ];
    let mut zero = req("etl", "2026-12-10", "2026-12-12");
    zero.max_runs = Some(0);
    cases.push((zero, "max_runs 0"));
    let mut too_many = req("etl", "2026-12-10", "2026-12-12");
    too_many.max_runs = Some(MAX_BACKFILL_RUNS + 1);
    cases.push((too_many, "max_runs above the maximum"));
    for (r, why) in cases {
        let err = backfill_schedule(&mut store, &r, now).unwrap_err();
        assert!(
            matches!(err, SchedulerError::InvalidBackfill(_)),
            "{why}: {err}"
        );
    }
    assert!(runs(&store, "etl").is_empty());
    assert_eq!(cursor(&store, "etl"), before);

    let err = backfill_schedule(&mut store, &req("missing", "2026-12-10", "2026-12-12"), now)
        .unwrap_err();
    assert!(
        matches!(err, SchedulerError::Store(StoreError::NotFound(_))),
        "a workflow without a schedule: {err}"
    );
    assert!(runs(&store, "missing").is_empty());
}

#[test]
fn a_scheduled_run_with_the_same_logical_key_but_another_key_is_existing() {
    // A run that already holds the logical date counts as existing even when
    // its run key is not this fire time's key (for example a run_immediately
    // run or a manual run with a logical date).
    let mut store = Store::open_in_memory().unwrap();
    let p = pipeline("etl", "0 0 * * *", "UTC", "start_date: \"2026-12-01\"\n");
    let now = utc(2026, 12, 18, 12, 0);
    register_schedule(&mut store, &p, now).unwrap();
    let holder = NewRun {
        workflow: "etl".into(),
        snapshot: p.clone(),
        project: "default".into(),
        run_key: "schedule:2026-12-99".into(),
        trigger: Trigger::Schedule,
        logical_start: Some(utc(2026, 12, 11, 0, 0)),
        logical_end: Some(utc(2026, 12, 12, 0, 0)),
        tasks: vec![NewTask {
            task_id: "a".into(),
            max_attempts: 1,
        }],
    };
    // Row inserted as-is: the run holds logical_start 12-11 under another key.
    let created = store.create_run(&holder, now).unwrap();
    assert!(matches!(created, rustflow_storage::CreatedRun::Created(_)));

    let report =
        backfill_schedule(&mut store, &req("etl", "2026-12-12", "2026-12-12"), now).unwrap();
    assert!(
        report.created.is_empty(),
        "the logical date is already taken"
    );
    assert_eq!(report.existing, 1);
    assert_eq!(runs(&store, "etl").len(), 1);
}
