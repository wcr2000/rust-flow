//! RF-006: fire times, the DST policy, schedule evaluation, catchup,
//! pause/resume and manual runs. See specs/RF-006-cron-and-manual-runs.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::{UnixMillis, days_from_civil};
use rustflow_dag::cron::CronExpr;
use rustflow_scheduler::schedule::Schedule;
use rustflow_scheduler::tz::TimeZone;
use rustflow_scheduler::{
    MissedReason, ResumeOutcome, SchedulerError, create_manual_run, evaluate_schedules,
    pause_schedule, register_schedule, resume_schedule, schedule_run_key,
};
use rustflow_storage::{CreatedRun, RunRecord, Store, StoreError, Trigger};

fn utc(y: i64, mo: u32, d: u32, h: i64, mi: i64) -> UnixMillis {
    let days = days_from_civil(y, mo, d).unwrap();
    UnixMillis(((days * 24 + h) * 60 + mi) * 60_000)
}

fn sched(cron: &str, tz: &str) -> Schedule {
    Schedule::new(CronExpr::parse(cron).unwrap(), TimeZone::load(tz).unwrap())
}

fn fires(s: &Schedule, from: UnixMillis, to: UnixMillis) -> Vec<UnixMillis> {
    let mut out = Vec::new();
    let mut t = from;
    while let Some(next) = s.next_after(t) {
        if next >= to {
            break;
        }
        out.push(next);
        t = next;
    }
    out
}

fn pipeline(name: &str, schedule: &str, extra: &str) -> String {
    format!(
        "version: 1\nname: {name}\nschedule: \"{schedule}\"\n{extra}tasks:\n  a:\n    command: [\"true\"]\n"
    )
}

fn runs(store: &Store, workflow: &str) -> Vec<RunRecord> {
    let mut r = store.runs(Some(workflow), 1000).unwrap();
    r.sort_by_key(|r| r.logical_end);
    r
}

fn ends(store: &Store, workflow: &str) -> Vec<UnixMillis> {
    runs(store, workflow)
        .iter()
        .filter(|r| r.trigger == Trigger::Schedule)
        .map(|r| r.logical_end.unwrap())
        .collect()
}

// ------------------------------------------------------------- fire times

#[test]
fn utc_is_the_default_and_bangkok_shifts_fire_times() {
    let s = sched("0 8 * * *", "UTC");
    assert_eq!(
        s.next_after(utc(2026, 12, 18, 0, 0)),
        Some(utc(2026, 12, 18, 8, 0))
    );
    let s = sched("0 8 * * *", "Asia/Bangkok");
    assert_eq!(
        s.next_after(utc(2026, 12, 18, 0, 0)),
        Some(utc(2026, 12, 18, 1, 0))
    );
    assert_eq!(
        s.next_after(utc(2026, 12, 18, 1, 0)),
        Some(utc(2026, 12, 19, 1, 0)),
        "strictly after"
    );
    assert_eq!(
        s.prev_at_or_before(utc(2026, 12, 18, 1, 0)),
        Some(utc(2026, 12, 18, 1, 0))
    );
    assert_eq!(
        s.prev_at_or_before(utc(2026, 12, 18, 0, 59)),
        Some(utc(2026, 12, 17, 1, 0))
    );
}

#[test]
fn nonexistent_local_times_are_skipped() {
    // 02:30 does not exist in New York on 2026-03-08.
    let s = sched("30 2 * * *", "America/New_York");
    assert_eq!(
        fires(&s, utc(2026, 3, 7, 0, 0), utc(2026, 3, 10, 0, 0)),
        vec![utc(2026, 3, 7, 7, 30), utc(2026, 3, 9, 6, 30)]
    );
    assert_eq!(
        s.prev_at_or_before(utc(2026, 3, 9, 6, 29)),
        Some(utc(2026, 3, 7, 7, 30))
    );
}

#[test]
fn ambiguous_local_times_fire_once_at_the_earlier_instant() {
    // 01:30 happens twice in New York on 2026-11-01 (05:30Z and 06:30Z).
    let s = sched("30 1 * * *", "America/New_York");
    assert_eq!(
        fires(&s, utc(2026, 10, 31, 0, 0), utc(2026, 11, 3, 0, 0)),
        vec![
            utc(2026, 10, 31, 5, 30),
            utc(2026, 11, 1, 5, 30),
            utc(2026, 11, 2, 6, 30)
        ]
    );
    assert_eq!(
        s.prev_at_or_before(utc(2026, 11, 1, 6, 30)),
        Some(utc(2026, 11, 1, 5, 30))
    );
}

#[test]
fn the_repeated_hour_does_not_fire_twice() {
    let s = sched("*/15 * * * *", "America/New_York");
    let f = fires(&s, utc(2026, 11, 1, 4, 59), utc(2026, 11, 1, 7, 1));
    assert_eq!(
        f,
        vec![
            utc(2026, 11, 1, 5, 0),
            utc(2026, 11, 1, 5, 15),
            utc(2026, 11, 1, 5, 30),
            utc(2026, 11, 1, 5, 45),
            // 06:00Z-06:45Z is 01:00-01:45 again: not fired.
            utc(2026, 11, 1, 7, 0),
        ]
    );
    // Over a whole year, fire times strictly increase.
    // (`fires` starts strictly after its first argument, so start 1 ms early
    // to include the fire at the start of the year.)
    let year = fires(
        &s,
        UnixMillis(utc(2026, 1, 1, 0, 0).0 - 1),
        utc(2027, 1, 1, 0, 0),
    );
    assert!(year.windows(2).all(|w| w[0] < w[1]));
    // 365 days of 96 wall-clock times, minus the 4 that do not exist on the
    // spring-forward day; the repeated hour on the fall-back day adds none.
    assert_eq!(year.len(), 365 * 96 - 4);
}

#[test]
fn leap_day_schedules_skip_to_the_next_leap_year() {
    let s = sched("0 12 29 2 *", "UTC");
    assert_eq!(
        s.next_after(utc(2026, 1, 1, 0, 0)),
        Some(utc(2028, 2, 29, 12, 0))
    );
    assert_eq!(
        s.prev_at_or_before(utc(2027, 1, 1, 0, 0)),
        Some(utc(2024, 2, 29, 12, 0))
    );
}

// ------------------------------------------------------------- evaluation

const T0: (i64, u32, u32) = (2026, 12, 18);

fn at(h: i64, mi: i64) -> UnixMillis {
    utc(T0.0, T0.1, T0.2, h, mi)
}

#[test]
fn a_new_schedule_starts_at_registration_and_runs_each_interval_once() {
    let mut store = Store::open_for_tests().unwrap();
    let p = pipeline("hourly", "0 * * * *", "");
    let rec = register_schedule(&mut store, &p, at(0, 30))
        .unwrap()
        .unwrap();
    assert_eq!(rec.cursor, at(0, 30));
    assert_eq!(rec.timezone, "UTC", "UTC is the default");
    assert!(!rec.catchup, "catchup is off by default");

    let r = evaluate_schedules(&mut store, at(0, 59)).unwrap();
    assert!(r.created.is_empty(), "nothing before registration");

    let r = evaluate_schedules(&mut store, at(1, 0)).unwrap();
    assert_eq!(r.created.len(), 1);
    let created = &r.created[0];
    assert_eq!(created.workflow, "hourly");
    assert_eq!(created.logical_start, at(0, 0));
    assert_eq!(created.logical_end, at(1, 0));
    let run = store.run(&created.run_id).unwrap().unwrap();
    assert_eq!(run.trigger, Trigger::Schedule);
    assert_eq!(run.run_key, schedule_run_key(at(1, 0)));
    assert_eq!(run.run_key, "schedule:2026-12-18T01:00:00.000Z");
    assert_eq!(run.logical_start, Some(at(0, 0)));

    for now in [at(1, 0), at(1, 30), at(1, 59)] {
        let r = evaluate_schedules(&mut store, now).unwrap();
        assert!(r.created.is_empty() && r.missed.is_empty(), "{r:?}");
    }
    assert_eq!(ends(&store, "hourly"), vec![at(1, 0)]);
}

#[test]
fn with_catchup_off_only_the_latest_missed_interval_runs_and_the_rest_are_reported() {
    let mut store = Store::open_for_tests().unwrap();
    register_schedule(&mut store, &pipeline("etl", "0 * * * *", ""), at(0, 30)).unwrap();
    evaluate_schedules(&mut store, at(1, 0)).unwrap();
    // The scheduler was down from 01:00 to 05:30.
    let r = evaluate_schedules(&mut store, at(5, 30)).unwrap();
    assert_eq!(r.created.len(), 1);
    assert_eq!(r.created[0].logical_end, at(5, 0));
    assert_eq!(r.created[0].logical_start, at(4, 0));
    assert_eq!(r.missed.len(), 1);
    let m = &r.missed[0];
    assert_eq!(m.workflow, "etl");
    assert_eq!(m.batch.count, 3);
    assert!(!m.batch.at_least);
    assert_eq!((m.batch.first, m.batch.last), (at(2, 0), at(4, 0)));
    assert_eq!(m.batch.reason, MissedReason::CatchupOff);
    let rec = store.schedule("etl").unwrap().unwrap();
    assert_eq!(rec.missed_total, 3);
    assert_eq!(rec.last_missed.as_ref(), Some(&m.batch));
    assert_eq!(rec.cursor, at(5, 0));
    assert_eq!(ends(&store, "etl"), vec![at(1, 0), at(5, 0)]);
}

#[test]
fn with_catchup_on_every_missed_interval_runs_in_order() {
    let mut store = Store::open_for_tests().unwrap();
    let p = pipeline("etl", "0 * * * *", "catchup: true\n");
    register_schedule(&mut store, &p, at(0, 30)).unwrap();
    let r = evaluate_schedules(&mut store, at(4, 10)).unwrap();
    let got: Vec<_> = r.created.iter().map(|c| c.logical_end).collect();
    assert_eq!(got, vec![at(1, 0), at(2, 0), at(3, 0), at(4, 0)]);
    assert!(r.missed.is_empty());
    assert_eq!(r.created[1].logical_start, at(1, 0));
}

#[test]
fn catchup_creates_at_most_100_runs_per_evaluation() {
    let mut store = Store::open_for_tests().unwrap();
    let p = pipeline("m", "* * * * *", "catchup: true\n");
    register_schedule(&mut store, &p, at(0, 0)).unwrap();
    let r = evaluate_schedules(&mut store, at(3, 0)).unwrap();
    assert_eq!(r.created.len(), 100);
    assert_eq!(r.created[99].logical_end, at(1, 40));
    let r = evaluate_schedules(&mut store, at(3, 0)).unwrap();
    assert_eq!(r.created.len(), 80);
    let r = evaluate_schedules(&mut store, at(3, 0)).unwrap();
    assert!(r.created.is_empty());
    assert_eq!(ends(&store, "m").len(), 180);
}

#[test]
fn a_very_long_outage_reports_at_least_the_counting_limit() {
    let mut store = Store::open_for_tests().unwrap();
    register_schedule(&mut store, &pipeline("m", "* * * * *", ""), at(0, 0)).unwrap();
    // A year later: more than 100 000 missed minutes.
    let later = utc(2027, 12, 18, 0, 0);
    let r = evaluate_schedules(&mut store, later).unwrap();
    assert_eq!(r.created.len(), 1);
    assert_eq!(r.created[0].logical_end, later);
    let m = &r.missed[0].batch;
    assert!(m.at_least);
    assert_eq!(m.count, 100_000);
    assert_eq!(m.first, at(0, 1));
    assert_eq!(m.last, UnixMillis(later.0 - 60_000));
}

#[test]
fn pause_stops_scheduled_runs_and_resume_does_not_replay_them() {
    let mut store = Store::open_for_tests().unwrap();
    let p = pipeline("etl", "0 * * * *", "catchup: true\n");
    register_schedule(&mut store, &p, at(0, 30)).unwrap();
    evaluate_schedules(&mut store, at(1, 0)).unwrap();
    assert!(pause_schedule(&mut store, "etl", at(1, 30)).unwrap());
    assert!(
        !pause_schedule(&mut store, "etl", at(1, 31)).unwrap(),
        "already paused"
    );
    for now in [at(2, 0), at(3, 0), at(3, 20)] {
        let r = evaluate_schedules(&mut store, now).unwrap();
        assert!(r.created.is_empty(), "{r:?}");
    }
    let ResumeOutcome::Resumed(Some(missed)) =
        resume_schedule(&mut store, "etl", at(3, 30)).unwrap()
    else {
        panic!("expected a missed batch")
    };
    assert_eq!(missed.count, 2);
    assert_eq!((missed.first, missed.last), (at(2, 0), at(3, 0)));
    assert_eq!(missed.reason, MissedReason::Paused);
    assert_eq!(
        resume_schedule(&mut store, "etl", at(3, 31)).unwrap(),
        ResumeOutcome::NotPaused
    );
    let rec = store.schedule("etl").unwrap().unwrap();
    assert_eq!(rec.last_missed, Some(missed));
    assert_eq!(rec.cursor, at(3, 30));
    let r = evaluate_schedules(&mut store, at(3, 59)).unwrap();
    assert!(
        r.created.is_empty(),
        "catchup does not replay the paused time"
    );
    let r = evaluate_schedules(&mut store, at(4, 0)).unwrap();
    assert_eq!(r.created.len(), 1);
    assert_eq!(r.created[0].logical_start, at(3, 0));
    assert_eq!(ends(&store, "etl"), vec![at(1, 0), at(4, 0)]);
}

#[test]
fn manual_runs_use_their_idempotency_token() {
    let mut store = Store::open_for_tests().unwrap();
    let p = pipeline("etl", "0 * * * *", "");
    let a = create_manual_run(&mut store, &p, Some("ticket-42"), at(0, 0)).unwrap();
    let CreatedRun::Created(id) = &a else {
        panic!("{a:?}")
    };
    let run = store.run(id).unwrap().unwrap();
    assert_eq!(run.run_key, "manual:ticket-42");
    assert_eq!(run.trigger, Trigger::Manual);
    assert_eq!((run.logical_start, run.logical_end), (None, None));

    let again = create_manual_run(&mut store, &p, Some("ticket-42"), at(0, 5)).unwrap();
    assert_eq!(again, CreatedRun::Existing(id.clone()));

    let changed = p.replace("\"true\"", "\"false\"");
    let err = create_manual_run(&mut store, &changed, Some("ticket-42"), at(0, 6)).unwrap_err();
    assert!(
        matches!(err, SchedulerError::Store(StoreError::Conflict(_))),
        "{err}"
    );

    let too_long = "x".repeat(129);
    for bad in [
        "",
        "has space",
        "slash/no",
        too_long.as_str(),
        "émoji",
        "new\nline",
    ] {
        let err = create_manual_run(&mut store, &p, Some(bad), at(0, 7)).unwrap_err();
        assert!(
            matches!(err, SchedulerError::InvalidToken(_)),
            "{bad:?}: {err}"
        );
    }
    create_manual_run(&mut store, &p, Some("x".repeat(128).as_str()), at(0, 7)).unwrap();
    create_manual_run(&mut store, &p, Some("A-z_0.9:ok"), at(0, 7)).unwrap();

    let x = create_manual_run(&mut store, &p, None, at(0, 8)).unwrap();
    let y = create_manual_run(&mut store, &p, None, at(0, 8)).unwrap();
    assert!(matches!(
        (&x, &y),
        (CreatedRun::Created(_), CreatedRun::Created(_))
    ));
    assert_ne!(x.run_id(), y.run_id());
}

#[test]
fn manual_runs_are_accepted_while_the_schedule_is_paused() {
    let mut store = Store::open_for_tests().unwrap();
    let p = pipeline("etl", "0 * * * *", "");
    register_schedule(&mut store, &p, at(0, 0)).unwrap();
    pause_schedule(&mut store, "etl", at(0, 1)).unwrap();
    let c = create_manual_run(&mut store, &p, Some("now"), at(0, 2)).unwrap();
    assert!(matches!(c, CreatedRun::Created(_)));
}

#[test]
fn registering_again_keeps_the_cursor_and_pause_and_no_schedule_removes_it() {
    let mut store = Store::open_for_tests().unwrap();
    register_schedule(&mut store, &pipeline("etl", "0 * * * *", ""), at(0, 30)).unwrap();
    evaluate_schedules(&mut store, at(2, 0)).unwrap();
    pause_schedule(&mut store, "etl", at(2, 10)).unwrap();
    let rec = register_schedule(
        &mut store,
        &pipeline(
            "etl",
            "*/30 * * * *",
            "timezone: Asia/Bangkok\ncatchup: true\n",
        ),
        at(2, 20),
    )
    .unwrap()
    .unwrap();
    assert_eq!(rec.cron, "*/30 * * * *");
    assert_eq!(rec.timezone, "Asia/Bangkok");
    assert!(rec.catchup);
    assert!(rec.paused);
    assert_eq!(rec.cursor, at(2, 0));

    let manual_only = "version: 1\nname: etl\ntasks:\n  a:\n    command: [\"true\"]\n";
    assert!(
        register_schedule(&mut store, manual_only, at(2, 30))
            .unwrap()
            .is_none()
    );
    assert!(store.schedule("etl").unwrap().is_none());
}

#[test]
fn an_unknown_timezone_is_refused_at_registration() {
    let mut store = Store::open_for_tests().unwrap();
    let p = pipeline("etl", "0 * * * *", "timezone: Nowhere/Atlantis\n");
    let err = register_schedule(&mut store, &p, at(0, 0)).unwrap_err();
    assert!(matches!(err, SchedulerError::Timezone(_)), "{err}");
    assert!(store.schedule("etl").unwrap().is_none());
}

#[test]
fn a_run_created_before_a_crash_is_not_created_again() {
    let mut store = Store::open_for_tests().unwrap();
    let old = pipeline("etl", "0 * * * *", "");
    register_schedule(&mut store, &old, at(0, 30)).unwrap();
    // As if a previous evaluation created the 01:00 run with an older
    // version of the pipeline and stopped before moving the cursor.
    let older = old.replace("\"true\"", "\"echo\"");
    rustflow_scheduler::create_run_from_pipeline(
        &mut store,
        &older,
        &schedule_run_key(at(1, 0)),
        Trigger::Schedule,
        Some((at(0, 0), at(1, 0))),
        at(1, 0),
    )
    .unwrap();
    let r = evaluate_schedules(&mut store, at(1, 1)).unwrap();
    assert!(r.created.is_empty(), "{r:?}");
    assert!(r.skipped.is_empty(), "{r:?}");
    assert_eq!(ends(&store, "etl"), vec![at(1, 0)]);
    assert_eq!(store.schedule("etl").unwrap().unwrap().cursor, at(1, 0));
}

#[test]
fn the_cursor_only_moves_from_the_value_the_caller_saw() {
    let mut store = Store::open_for_tests().unwrap();
    register_schedule(&mut store, &pipeline("etl", "0 * * * *", ""), at(0, 30)).unwrap();
    store
        .advance_schedule("etl", at(0, 30), at(1, 0), None, at(1, 0))
        .unwrap();
    let err = store
        .advance_schedule("etl", at(0, 30), at(2, 0), None, at(2, 0))
        .unwrap_err();
    assert!(matches!(err, StoreError::Conflict(_)), "{err}");
    assert_eq!(store.schedule("etl").unwrap().unwrap().cursor, at(1, 0));
}

#[test]
fn a_daily_schedule_across_fall_back_creates_one_run_per_day() {
    let mut store = Store::open_for_tests().unwrap();
    let p = pipeline("ny", "30 1 * * *", "timezone: America/New_York\n");
    register_schedule(&mut store, &p, utc(2026, 10, 31, 0, 0)).unwrap();
    let mut now = utc(2026, 10, 31, 0, 0);
    while now < utc(2026, 11, 3, 0, 0) {
        evaluate_schedules(&mut store, now).unwrap();
        now = UnixMillis(now.0 + 10 * 60_000);
    }
    assert_eq!(
        ends(&store, "ny"),
        vec![
            utc(2026, 10, 31, 5, 30),
            utc(2026, 11, 1, 5, 30),
            utc(2026, 11, 2, 6, 30)
        ]
    );
    let keys: std::collections::BTreeSet<_> =
        runs(&store, "ny").into_iter().map(|r| r.run_key).collect();
    assert_eq!(keys.len(), 3);
}

#[test]
fn schedules_survive_a_restart() {
    let dir = std::env::temp_dir().join(format!(
        "rustflow-rf006-{}-{}",
        std::process::id(),
        at(0, 0).0
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("state.db");
    {
        let mut store = Store::open(&path).unwrap();
        register_schedule(&mut store, &pipeline("etl", "0 * * * *", ""), at(0, 30)).unwrap();
        evaluate_schedules(&mut store, at(1, 0)).unwrap();
        pause_schedule(&mut store, "etl", at(1, 5)).unwrap();
    }
    let mut store = Store::open(&path).unwrap();
    let rec = store.schedule("etl").unwrap().unwrap();
    assert_eq!(rec.cursor, at(1, 0));
    assert!(rec.paused);
    assert!(
        evaluate_schedules(&mut store, at(3, 0))
            .unwrap()
            .created
            .is_empty()
    );
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn pausing_first_creates_the_runs_already_due() {
    let mut store = Store::open_for_tests().unwrap();
    register_schedule(&mut store, &pipeline("etl", "0 * * * *", ""), at(0, 30)).unwrap();
    // Nobody evaluated at 01:00; pausing at 01:10 still runs that interval.
    assert!(pause_schedule(&mut store, "etl", at(1, 10)).unwrap());
    assert_eq!(ends(&store, "etl"), vec![at(1, 0)]);
    let rec = store.schedule("etl").unwrap().unwrap();
    assert!(rec.paused);
    assert_eq!(rec.cursor, at(1, 0));
}

#[test]
fn pause_and_resume_of_an_unknown_schedule_are_not_found() {
    let mut store = Store::open_for_tests().unwrap();
    for err in [
        pause_schedule(&mut store, "nope", at(0, 0)).unwrap_err(),
        resume_schedule(&mut store, "nope", at(0, 0)).unwrap_err(),
    ] {
        assert!(
            matches!(err, SchedulerError::Store(StoreError::NotFound(_))),
            "{err}"
        );
    }
}

#[test]
fn one_broken_schedule_does_not_stop_the_others() {
    let mut store = Store::open_for_tests().unwrap();
    register_schedule(&mut store, &pipeline("good", "0 * * * *", ""), at(0, 30)).unwrap();
    // A schedule whose zone has since disappeared from the tz database.
    store
        .upsert_schedule(
            &rustflow_storage::ScheduleDef {
                workflow: "broken".into(),
                snapshot: pipeline("broken", "0 * * * *", ""),
                project: "default".into(),
                cron: "0 * * * *".into(),
                timezone: "Nowhere/Atlantis".into(),
                catchup: false,
                start_date: None,
                cursor: None,
            },
            at(0, 30),
        )
        .unwrap();
    let r = evaluate_schedules(&mut store, at(1, 0)).unwrap();
    assert_eq!(r.created.len(), 1);
    assert_eq!(r.created[0].workflow, "good");
    assert_eq!(r.skipped.len(), 1);
    assert_eq!(r.skipped[0].0, "broken");
    assert!(
        r.skipped[0].1.contains("Nowhere/Atlantis"),
        "{}",
        r.skipped[0].1
    );
    assert_eq!(store.schedule("broken").unwrap().unwrap().cursor, at(0, 30));
}

#[test]
fn two_evaluators_on_one_database_create_each_run_once() {
    let dir = std::env::temp_dir().join(format!(
        "rustflow-rf006-two-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("state.db");
    let mut a = Store::open(&path).unwrap();
    let p = pipeline("m", "*/10 * * * *", "catchup: true\n");
    register_schedule(&mut a, &p, at(0, 0)).unwrap();
    // Two evaluators in two threads, each with its own connection, are
    // released together at every step so they read the same cursor and race
    // for it. Steps of 7 minutes up to 06:04 cover the fires 00:10 to 06:00.
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let workers: Vec<_> = (0..2)
        .map(|_| {
            let path = path.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                let mut store = Store::open(&path).unwrap();
                let mut created = 0;
                let mut now = at(0, 0);
                while now < at(6, 5) {
                    barrier.wait();
                    let report = evaluate_schedules(&mut store, now).unwrap();
                    assert!(report.skipped.is_empty(), "{:?}", report.skipped);
                    created += report.created.len();
                    now = UnixMillis(now.0 + 7 * 60_000);
                }
                created
            })
        })
        .collect();
    let created: usize = workers.into_iter().map(|w| w.join().unwrap()).sum();
    let all = ends(&a, "m");
    assert_eq!(all.len(), 36);
    assert_eq!(created, 36);
    assert!(all.windows(2).all(|w| w[0] < w[1]));
    drop(a);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_schedule_that_cannot_be_evaluated_can_still_be_paused_and_resumed() {
    let mut store = Store::open_for_tests().unwrap();
    let p = pipeline("broken", "0 * * * *", "");
    // Stored directly, as if the timezone had been uninstalled since.
    store
        .upsert_schedule(
            &rustflow_storage::ScheduleDef {
                workflow: "broken".to_owned(),
                snapshot: p,
                project: "default".into(),
                cron: "0 * * * *".to_owned(),
                timezone: "Nowhere/Gone".to_owned(),
                catchup: false,
                start_date: None,
                cursor: None,
            },
            at(0, 0),
        )
        .unwrap();
    let report = evaluate_schedules(&mut store, at(3, 0)).unwrap();
    assert_eq!(report.skipped.len(), 1);
    assert!(pause_schedule(&mut store, "broken", at(3, 0)).unwrap());
    assert!(store.schedule("broken").unwrap().unwrap().paused);
    assert_eq!(
        resume_schedule(&mut store, "broken", at(4, 0)).unwrap(),
        ResumeOutcome::Resumed(None)
    );
    let s = store.schedule("broken").unwrap().unwrap();
    assert!(!s.paused);
    assert_eq!(s.cursor, at(4, 0));
    assert!(runs(&store, "broken").is_empty());
}

#[test]
fn pausing_with_catchup_records_what_one_evaluation_did_not_reach() {
    let mut store = Store::open_for_tests().unwrap();
    let p = pipeline("busy", "* * * * *", "catchup: true\n");
    register_schedule(&mut store, &p, at(0, 0)).unwrap();
    // 180 fire times are due; one evaluation creates 100.
    assert!(pause_schedule(&mut store, "busy", at(3, 0)).unwrap());
    let made = ends(&store, "busy");
    assert_eq!(made.len(), 100);
    assert_eq!(made[99], at(1, 40));
    let s = store.schedule("busy").unwrap().unwrap();
    let left = s.last_missed.unwrap();
    assert_eq!(left.reason, MissedReason::CatchupLimit);
    assert_eq!(
        (left.count, left.first, left.last),
        (80, at(1, 41), at(3, 0))
    );
    assert_eq!(s.cursor, at(3, 0));
    // Resuming reports only what fell while paused.
    let ResumeOutcome::Resumed(Some(paused)) =
        resume_schedule(&mut store, "busy", at(4, 0)).unwrap()
    else {
        panic!("expected a missed batch")
    };
    assert_eq!(paused.reason, MissedReason::Paused);
    assert_eq!(
        (paused.count, paused.first, paused.last),
        (60, at(3, 1), at(4, 0))
    );
    assert_eq!(store.schedule("busy").unwrap().unwrap().missed_total, 140);
}

/// Fire times by brute force: every minute of the window whose local time
/// matches, keeping only the first instant of a repeated local time.
fn brute_force_fires(s: &str, tz: &TimeZone, from: UnixMillis, to: UnixMillis) -> Vec<UnixMillis> {
    let cron = CronExpr::parse(s).unwrap();
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::new();
    let mut t = from;
    while t < to {
        let l = tz.to_local(t);
        let days = days_from_civil(l.year, l.month, l.day).unwrap();
        let weekday = (days + 4).rem_euclid(7) as u32;
        let key = (l.year, l.month, l.day, l.hour, l.minute);
        if seen.insert(key)
            && cron.matches_date(l.month, l.day, weekday)
            && cron.times().contains(&(l.hour as u8, l.minute as u8))
        {
            out.push(t);
        }
        t = UnixMillis(t.0 + 60_000);
    }
    out
}

#[test]
fn fire_times_match_a_minute_by_minute_search_in_unusual_zones() {
    // Lord Howe moves 30 minutes, Santiago changes at midnight, Sydney is in
    // the southern hemisphere, Apia skipped 30 December 2011, and New York
    // is the usual northern case.
    let cases = [
        ("Australia/Lord_Howe", 2026),
        ("America/Santiago", 2026),
        ("Australia/Sydney", 2026),
        ("Pacific/Apia", 2011),
        ("America/New_York", 2026),
    ];
    let crons = [
        "*/30 * * * *",
        "30 2 * * *",
        "0 0 * * *",
        "15 1 * * 0",
        "0 12 30 * *",
    ];
    for (zone, year) in cases {
        let tz = TimeZone::load(zone).unwrap();
        let from = utc(year, 1, 1, 0, 0);
        let to = utc(year + 1, 1, 1, 0, 0);
        for cron in crons {
            let s = Schedule::new(CronExpr::parse(cron).unwrap(), tz.clone());
            let expected = brute_force_fires(cron, &tz, from, to);
            let got = fires(&s, UnixMillis(from.0 - 1), to);
            assert_eq!(got.len(), expected.len(), "{zone} {year} `{cron}`");
            assert!(got == expected, "{zone} {year} `{cron}` differs");
            // Searching backwards finds the same times.
            for &f in expected.iter().step_by(97) {
                assert_eq!(s.prev_at_or_before(f), Some(f), "{zone} `{cron}`");
                assert_eq!(
                    s.prev_at_or_before(UnixMillis(f.0 + 59_999)),
                    Some(f),
                    "{zone} `{cron}`"
                );
            }
        }
    }
}
