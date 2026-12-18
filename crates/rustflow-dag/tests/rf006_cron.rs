//! RF-006: cron syntax and the schedule fields of the pipeline schema.
//! See specs/RF-006-cron-and-manual-runs.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use common::*;
use rustflow_dag::cron::CronExpr;
use rustflow_dag::{DiagnosticKind as K, Value, decode, valid_timezone_name};

fn cron(s: &str) -> CronExpr {
    CronExpr::parse(s).unwrap_or_else(|e| panic!("`{s}` should parse: {e}"))
}

fn rejects(s: &str) {
    assert!(CronExpr::parse(s).is_err(), "`{s}` should be rejected");
}

/// Weekday of a Gregorian date, 0 = Sunday (Sakamoto's method).
fn weekday(y: i64, m: u32, d: u32) -> u32 {
    const T: [i64; 12] = [0, 3, 2, 5, 0, 3, 5, 1, 4, 6, 2, 4];
    let y = if m < 3 { y - 1 } else { y };
    let w = y + y / 4 - y / 100 + y / 400 + T[(m - 1) as usize] + i64::from(d);
    w.rem_euclid(7) as u32
}

fn on(c: &CronExpr, y: i64, m: u32, d: u32) -> bool {
    c.matches_date(m, d, weekday(y, m, d))
}

#[test]
fn every_minute_lists_all_times_of_day() {
    let c = cron("* * * * *");
    assert_eq!(c.times().len(), 24 * 60);
    assert_eq!(c.times()[0], (0, 0));
    assert_eq!(c.times()[1439], (23, 59));
    assert!(on(&c, 2026, 2, 28));
}

#[test]
fn lists_ranges_and_steps() {
    let c = cron("0,30 9-17/4 * * *");
    assert_eq!(
        c.times(),
        &[(9, 0), (9, 30), (13, 0), (13, 30), (17, 0), (17, 30)]
    );
    let c = cron("*/20 0 * * *");
    assert_eq!(c.times(), &[(0, 0), (0, 20), (0, 40)]);
    // `a/n` runs from a to the maximum.
    let c = cron("50/5 23 * * *");
    assert_eq!(c.times(), &[(23, 50), (23, 55)]);
}

#[test]
fn names_are_case_insensitive_and_sunday_is_0_or_7() {
    let a = cron("0 8 * jan-MAR mon-fri");
    assert!(on(&a, 2026, 1, 5)); // Monday
    assert!(!on(&a, 2026, 1, 4)); // Sunday
    assert!(!on(&a, 2026, 4, 6)); // April
    let sun0 = cron("0 0 * * 0");
    let sun7 = cron("0 0 * * 7");
    let sun = cron("0 0 * * SUN");
    for d in 1..=14 {
        assert_eq!(on(&sun0, 2026, 3, d), on(&sun7, 2026, 3, d));
        assert_eq!(on(&sun0, 2026, 3, d), on(&sun, 2026, 3, d));
        assert_eq!(on(&sun0, 2026, 3, d), weekday(2026, 3, d) == 0);
    }
}

#[test]
fn day_fields_match_either_when_both_are_restricted() {
    // 13th of the month OR any Friday.
    let c = cron("0 0 13 * 5");
    assert!(on(&c, 2026, 3, 13)); // a Friday the 13th
    assert!(on(&c, 2026, 4, 13)); // Monday the 13th
    assert!(on(&c, 2026, 4, 17)); // Friday
    assert!(!on(&c, 2026, 4, 14));
    // Only day of week restricted: every Friday, any day of month.
    let c = cron("0 0 * * 5");
    assert!(!on(&c, 2026, 4, 13));
    assert!(on(&c, 2026, 4, 17));
    // Only day of month restricted.
    let c = cron("0 0 13 * *");
    assert!(on(&c, 2026, 4, 13));
    assert!(!on(&c, 2026, 4, 17));
}

#[test]
fn macros_expand() {
    assert_eq!(cron("@daily"), cron("0 0 * * *"));
    assert_eq!(cron("@midnight"), cron("0 0 * * *"));
    assert_eq!(cron("@hourly"), cron("0 * * * *"));
    assert_eq!(cron("@weekly"), cron("0 0 * * 0"));
    assert_eq!(cron("@monthly"), cron("0 0 1 * *"));
    assert_eq!(cron("@yearly"), cron("0 0 1 1 *"));
    assert_eq!(cron("@annually"), cron("0 0 1 1 *"));
}

#[test]
fn invalid_expressions_are_rejected() {
    for s in [
        "",
        "* * * *",
        "* * * * * *",
        "60 * * * *",
        "* 24 * * *",
        "* * 0 * *",
        "* * 32 * *",
        "* * * 13 *",
        "* * * * 8",
        "5-1 * * * *",
        "*/0 * * * *",
        "1,,2 * * * *",
        "a * * * *",
        "* * L * *",
        "* * 15W * *",
        "* * * * 5#3",
        "* * ? * *",
        "@reboot",
        "@every 5m",
        "-1 * * * *",
        "0 0 30 2 *",
        "0 0 31 4,6,9,11 *",
    ] {
        rejects(s);
    }
    // February 29 exists in leap years, so it is accepted.
    cron("0 0 29 2 *");
    // Day 31 is fine when some listed month has it.
    cron("0 0 31 4,5 *");
    // Impossible day of month is fine when day of week can still match.
    cron("0 0 30 2 1");
}

#[test]
fn timezone_names_are_checked_for_syntax() {
    for ok in [
        "UTC",
        "Asia/Bangkok",
        "America/Argentina/Buenos_Aires",
        "Etc/GMT+7",
        "America/Port-au-Prince",
    ] {
        assert!(valid_timezone_name(ok), "{ok}");
    }
    for bad in [
        "",
        "/etc/passwd",
        "../secret",
        "Asia/../../x",
        "Asia//Bangkok",
        "Asia/Bangkok/",
        "Asia Bangkok",
        "Asia\\Bangkok",
    ] {
        assert!(!valid_timezone_name(bad), "{bad:?}");
    }
}

fn with_schedule(extra: Vec<(&str, Value)>) -> Value {
    let Value::Map(mut entries) = pipeline(vec![("a", task(&["true"], &[]))]) else {
        unreachable!()
    };
    entries.extend(extra.into_iter().map(|(k, v)| (k.to_owned(), v)));
    Value::Map(entries)
}

#[test]
fn schedule_fields_decode() {
    let spec = decode(&with_schedule(vec![("schedule", s("0 8 * * *"))])).expect("valid");
    assert_eq!(spec.schedule.as_deref(), Some("0 8 * * *"));
    assert_eq!(spec.timezone, None);
    assert!(!spec.catchup, "catchup is off by default");

    let spec = decode(&with_schedule(vec![
        ("schedule", s("@hourly")),
        ("timezone", s("Asia/Bangkok")),
        ("catchup", Value::Bool(true)),
    ]))
    .expect("valid");
    assert_eq!(spec.timezone.as_deref(), Some("Asia/Bangkok"));
    assert!(spec.catchup);
}

#[test]
fn bad_schedule_fields_are_reported() {
    let d = decode(&with_schedule(vec![
        ("schedule", s("61 * * * *")),
        ("timezone", s("../etc/passwd")),
        ("catchup", s("no")),
    ]))
    .unwrap_err();
    assert!(
        d.iter()
            .any(|x| x.kind == K::InvalidValue && x.path == "schedule"),
        "{d}"
    );
    assert!(
        d.iter()
            .any(|x| x.kind == K::InvalidValue && x.path == "timezone"),
        "{d}"
    );
    assert!(
        d.iter()
            .any(|x| x.kind == K::InvalidType && x.path == "catchup"),
        "{d}"
    );
}

#[test]
fn timezone_and_catchup_need_a_schedule() {
    let d = decode(&with_schedule(vec![
        ("timezone", s("UTC")),
        ("catchup", Value::Bool(true)),
    ]))
    .unwrap_err();
    assert!(
        d.iter()
            .any(|x| x.kind == K::InvalidValue && x.path == "timezone"),
        "{d}"
    );
    assert!(
        d.iter()
            .any(|x| x.kind == K::InvalidValue && x.path == "catchup"),
        "{d}"
    );
}

#[test]
fn open_ended_day_of_week_steps_do_not_wrap_to_sunday() {
    let every_other = CronExpr::parse("0 0 * * 1/2").unwrap();
    let days: Vec<u32> = (0..7)
        .filter(|&wd| every_other.matches_date(1, 15, wd))
        .collect();
    assert_eq!(days, vec![1, 3, 5]);
    let even = CronExpr::parse("0 0 * * */2").unwrap();
    let days: Vec<u32> = (0..7).filter(|&wd| even.matches_date(1, 15, wd)).collect();
    assert_eq!(days, vec![0, 2, 4, 6]);
    // A written 7 is still Sunday.
    let sunday = CronExpr::parse("0 0 * * 5-7").unwrap();
    let days: Vec<u32> = (0..7)
        .filter(|&wd| sunday.matches_date(1, 15, wd))
        .collect();
    assert_eq!(days, vec![0, 5, 6]);
}
