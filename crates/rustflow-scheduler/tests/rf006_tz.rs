//! RF-006: timezone data (TZif, RFC 8536) and local time resolution.
//! See specs/RF-006-cron-and-manual-runs.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::{UnixMillis, days_from_civil};
use rustflow_scheduler::tz::{LocalResult, LocalTime, TimeZone, TzError};

const H: i32 = 3600;

fn utc(y: i64, mo: u32, d: u32, h: i64, mi: i64) -> UnixMillis {
    let days = days_from_civil(y, mo, d).unwrap();
    UnixMillis(((days * 24 + h) * 60 + mi) * 60_000)
}

fn local(y: i64, mo: u32, d: u32, h: u32, mi: u32) -> LocalTime {
    LocalTime {
        year: y,
        month: mo,
        day: d,
        hour: h,
        minute: mi,
    }
}

fn zone(name: &str) -> TimeZone {
    TimeZone::load(name).unwrap_or_else(|e| panic!("load {name}: {e}"))
}

/// Build a version 2 TZif file: types are (UTC offset seconds, is DST,
/// abbreviation); transitions are (UTC seconds, type index).
fn tzif(types: &[(i32, bool, &str)], transitions: &[(i64, u8)], footer: &str) -> Vec<u8> {
    fn header(out: &mut Vec<u8>, version: u8, counts: [u32; 6]) {
        out.extend_from_slice(b"TZif");
        out.push(version);
        out.extend_from_slice(&[0; 15]);
        for c in counts {
            out.extend_from_slice(&c.to_be_bytes());
        }
    }
    let mut chars = Vec::new();
    let mut idx = Vec::new();
    for (_, _, abbr) in types {
        idx.push(u8::try_from(chars.len()).unwrap());
        chars.extend_from_slice(abbr.as_bytes());
        chars.push(0);
    }
    let mut out = Vec::new();
    // Minimal version 1 block: one type, no transitions.
    header(&mut out, b'2', [0, 0, 0, 0, 1, 1]);
    out.extend_from_slice(&0i32.to_be_bytes());
    out.extend_from_slice(&[0, 0, 0]);
    // Version 2 block.
    let n = u32::try_from(transitions.len()).unwrap();
    let t = u32::try_from(types.len()).unwrap();
    let c = u32::try_from(chars.len()).unwrap();
    header(&mut out, b'2', [0, 0, 0, n, t, c]);
    for (at, _) in transitions {
        out.extend_from_slice(&at.to_be_bytes());
    }
    for (_, ty) in transitions {
        out.push(*ty);
    }
    for (i, (off, dst, _)) in types.iter().enumerate() {
        out.extend_from_slice(&off.to_be_bytes());
        out.push(u8::from(*dst));
        out.push(idx[i]);
    }
    out.extend_from_slice(&chars);
    out.push(b'\n');
    out.extend_from_slice(footer.as_bytes());
    out.push(b'\n');
    out
}

/// Day of month of the n-th (1-based) weekday `wd` (0 = Sunday) of a month;
/// n = 5 means the last one.
fn nth_weekday(y: i64, m: u32, n: u32, wd: i64) -> u32 {
    let first = days_from_civil(y, m, 1).unwrap();
    let first_wd = (first + 4).rem_euclid(7);
    let mut day = 1 + (wd - first_wd).rem_euclid(7) as u32 + (n - 1) * 7;
    let days_in_month =
        (days_from_civil(if m == 12 { y + 1 } else { y }, m % 12 + 1, 1).unwrap() - first) as u32;
    while day > days_in_month {
        day -= 7;
    }
    day
}

#[test]
fn utc_is_built_in_and_has_no_offset() {
    let z = TimeZone::utc();
    assert_eq!(z.name(), "UTC");
    assert_eq!(z.offset_at(utc(2026, 6, 1, 0, 0)), 0);
    assert_eq!(
        z.resolve(local(2026, 6, 1, 12, 30)),
        LocalResult::Single(utc(2026, 6, 1, 12, 30))
    );
    // Loading "UTC" by name never needs a file.
    assert_eq!(TimeZone::load("UTC").unwrap().offset_at(UnixMillis(0)), 0);
}

#[test]
fn new_york_follows_us_daylight_saving_time() {
    let z = zone("America/New_York");
    // 2026: DST from 2026-03-08 07:00Z to 2026-11-01 06:00Z.
    assert_eq!(z.offset_at(utc(2026, 3, 8, 6, 59)), -5 * H);
    assert_eq!(z.offset_at(utc(2026, 3, 8, 7, 0)), -4 * H);
    assert_eq!(z.offset_at(utc(2026, 11, 1, 5, 59)), -4 * H);
    assert_eq!(z.offset_at(utc(2026, 11, 1, 6, 0)), -5 * H);

    // Spring forward: 02:00-02:59 local does not exist.
    assert_eq!(
        z.resolve(local(2026, 3, 8, 2, 30)),
        LocalResult::Nonexistent
    );
    assert_eq!(
        z.resolve(local(2026, 3, 8, 3, 0)),
        LocalResult::Single(utc(2026, 3, 8, 7, 0))
    );
    // Fall back: 01:00-01:59 local happens twice.
    assert_eq!(
        z.resolve(local(2026, 11, 1, 1, 30)),
        LocalResult::Ambiguous(utc(2026, 11, 1, 5, 30), utc(2026, 11, 1, 6, 30))
    );
    assert_eq!(
        z.resolve(local(2026, 11, 1, 2, 0)),
        LocalResult::Single(utc(2026, 11, 1, 7, 0))
    );
}

#[test]
fn far_future_times_use_the_footer_rule() {
    // Past the last listed transition the POSIX rule
    // EST5EDT,M3.2.0,M11.1.0 applies: 2nd Sunday of March, 1st of November.
    let z = zone("America/New_York");
    for year in [2040, 2075, 2100] {
        let start = nth_weekday(year, 3, 2, 0);
        let end = nth_weekday(year, 11, 1, 0);
        assert_eq!(z.offset_at(utc(year, 3, start, 6, 59)), -5 * H, "{year}");
        assert_eq!(z.offset_at(utc(year, 3, start, 7, 0)), -4 * H, "{year}");
        assert_eq!(z.offset_at(utc(year, 11, end, 5, 59)), -4 * H, "{year}");
        assert_eq!(z.offset_at(utc(year, 11, end, 6, 0)), -5 * H, "{year}");
    }
}

#[test]
fn london_and_sydney_switch_on_their_own_rules() {
    let london = zone("Europe/London");
    // Last Sunday of March / October at 01:00 UTC.
    assert_eq!(london.offset_at(utc(2026, 3, 29, 0, 59)), 0);
    assert_eq!(london.offset_at(utc(2026, 3, 29, 1, 0)), H);
    assert_eq!(london.offset_at(utc(2026, 10, 25, 0, 59)), H);
    assert_eq!(london.offset_at(utc(2026, 10, 25, 1, 0)), 0);

    // Southern hemisphere: DST from October to April.
    let sydney = zone("Australia/Sydney");
    assert_eq!(sydney.offset_at(utc(2026, 1, 15, 0, 0)), 11 * H);
    assert_eq!(sydney.offset_at(utc(2026, 4, 4, 15, 59)), 11 * H);
    assert_eq!(sydney.offset_at(utc(2026, 4, 4, 16, 0)), 10 * H);
    assert_eq!(sydney.offset_at(utc(2026, 7, 1, 0, 0)), 10 * H);
    assert_eq!(sydney.offset_at(utc(2026, 10, 3, 15, 59)), 10 * H);
    assert_eq!(sydney.offset_at(utc(2026, 10, 3, 16, 0)), 11 * H);
    assert_eq!(sydney.offset_at(utc(2060, 1, 15, 0, 0)), 11 * H);
    assert_eq!(sydney.offset_at(utc(2060, 7, 1, 0, 0)), 10 * H);
}

#[test]
fn bangkok_has_a_fixed_offset() {
    let z = zone("Asia/Bangkok");
    for t in [
        utc(1990, 1, 1, 0, 0),
        utc(2026, 7, 1, 0, 0),
        utc(2090, 12, 31, 23, 0),
    ] {
        assert_eq!(z.offset_at(t), 7 * H);
    }
    assert_eq!(
        z.resolve(local(2026, 12, 18, 8, 0)),
        LocalResult::Single(utc(2026, 12, 18, 1, 0))
    );
    assert_eq!(
        z.to_local(utc(2026, 12, 18, 1, 0)),
        local(2026, 12, 18, 8, 0)
    );
}

#[test]
fn a_built_tzif_file_with_transitions_and_footer_is_read() {
    let a = utc(2000, 4, 2, 7, 0).0 / 1000;
    let b = utc(2000, 10, 29, 6, 0).0 / 1000;
    let data = tzif(
        &[(-5 * H, false, "EST"), (-4 * H, true, "EDT")],
        &[(a, 1), (b, 0)],
        "EST5EDT,M3.2.0,M11.1.0",
    );
    let z = TimeZone::from_tzif("Test/Zone", &data).unwrap();
    assert_eq!(z.name(), "Test/Zone");
    // Before the first transition: type 0.
    assert_eq!(z.offset_at(utc(1999, 7, 1, 0, 0)), -5 * H);
    assert_eq!(z.offset_at(utc(2000, 7, 1, 0, 0)), -4 * H);
    assert_eq!(z.offset_at(utc(2000, 12, 1, 0, 0)), -5 * H);
    // After the last transition: the footer rule.
    assert_eq!(z.offset_at(utc(2026, 7, 1, 0, 0)), -4 * H);
    assert_eq!(z.offset_at(utc(2026, 12, 1, 0, 0)), -5 * H);
}

#[test]
fn footer_rules_alone_are_enough() {
    let fixed =
        TimeZone::from_tzif("T/Fixed", &tzif(&[(7 * H, false, "+07")], &[], "<+07>-7")).unwrap();
    assert_eq!(fixed.offset_at(utc(2050, 1, 1, 0, 0)), 7 * H);

    let south = TimeZone::from_tzif(
        "T/South",
        &tzif(
            &[(10 * H, false, "AEST")],
            &[],
            "AEST-10AEDT,M10.1.0,M4.1.0/3",
        ),
    )
    .unwrap();
    assert_eq!(south.offset_at(utc(2030, 1, 1, 0, 0)), 11 * H);
    assert_eq!(south.offset_at(utc(2030, 7, 1, 0, 0)), 10 * H);

    // Julian day forms: Jn counts 1-365 without Feb 29, n counts 0-365
    // with it. J60 is March 1 every year; 59 is February 29 in leap years
    // and March 1 otherwise (checked against glibc's TZ handling).
    let julian = TimeZone::from_tzif(
        "T/Julian",
        &tzif(&[(0, false, "XST")], &[], "XST0XDT,J60/0,J305/0"),
    )
    .unwrap();
    assert_eq!(julian.offset_at(utc(2028, 2, 29, 23, 59)), 0);
    assert_eq!(julian.offset_at(utc(2028, 3, 1, 0, 0)), H);
    let zero = TimeZone::from_tzif(
        "T/Zero",
        &tzif(&[(0, false, "XST")], &[], "XST0XDT-1,59/0,304/0"),
    )
    .unwrap();
    assert_eq!(zero.offset_at(utc(2028, 2, 28, 23, 59)), 0);
    assert_eq!(
        zero.offset_at(utc(2028, 2, 29, 0, 0)),
        H,
        "day 59 is Feb 29 in a leap year"
    );
    assert_eq!(zero.offset_at(utc(2027, 2, 28, 23, 59)), 0);
    assert_eq!(
        zero.offset_at(utc(2027, 3, 1, 0, 0)),
        H,
        "and March 1 otherwise"
    );

    // DST all year (start Jan 1 00:00, end Dec 31 at 25:00).
    let always = TimeZone::from_tzif(
        "T/Always",
        &tzif(&[(-3 * H, false, "-03")], &[], "<-03>3<-02>,0/0,J365/25"),
    )
    .unwrap();
    assert_eq!(always.offset_at(utc(2030, 6, 1, 0, 0)), -2 * H);
    assert_eq!(always.offset_at(utc(2030, 1, 1, 12, 0)), -2 * H);
}

#[test]
fn malformed_data_is_rejected_without_panicking() {
    let good = tzif(&[(0, false, "UTC")], &[], "UTC0");
    assert!(matches!(
        TimeZone::from_tzif("x", b"NotTZif"),
        Err(TzError::Invalid { .. })
    ));
    // The last cut leaves a footer without its closing newline.
    for cut in [5, 20, 44, 50, good.len() - 3, good.len() - 1] {
        let r = TimeZone::from_tzif("x", &good[..cut]);
        assert!(r.is_err(), "cut at {cut} accepted");
    }
    // Absurd counts.
    let mut huge = good.clone();
    huge[32..36].copy_from_slice(&u32::MAX.to_be_bytes());
    assert!(TimeZone::from_tzif("x", &huge).is_err());
    // Transition pointing at a missing type.
    let bad_type = tzif(&[(0, false, "UTC")], &[(0, 3)], "UTC0");
    assert!(TimeZone::from_tzif("x", &bad_type).is_err());
    // Transitions out of order.
    let unordered = tzif(
        &[(0, false, "A"), (H, false, "B")],
        &[(100, 1), (50, 0)],
        "",
    );
    assert!(TimeZone::from_tzif("x", &unordered).is_err());
    // Bad footers.
    for footer in [
        "EST",
        "EST5EDT,M13.1.0,M11.1.0",
        "EST5EDT,M3.6.0,M11.1.0",
        "<+07-7",
        "EST999",
    ] {
        let data = tzif(&[(0, false, "UTC")], &[], footer);
        assert!(TimeZone::from_tzif("x", &data).is_err(), "{footer}");
    }
    // Every prefix of a real file is handled.
    let real = std::fs::read("/usr/share/zoneinfo/America/New_York").unwrap();
    for cut in (0..real.len()).step_by(7) {
        let _ = TimeZone::from_tzif("x", &real[..cut]);
    }
}

#[test]
fn names_are_checked_before_touching_the_file_system() {
    for bad in ["../../etc/passwd", "/etc/localtime", "Asia/../x", ""] {
        assert!(
            matches!(TimeZone::load(bad), Err(TzError::InvalidName(_))),
            "{bad}"
        );
    }
    assert!(matches!(
        TimeZone::load("Nowhere/Atlantis"),
        Err(TzError::NotFound(_))
    ));
}

#[test]
fn to_local_and_resolve_round_trip_outside_transitions() {
    let z = zone("America/New_York");
    let mut t = utc(2026, 1, 1, 0, 0).0;
    let end = utc(2027, 1, 1, 0, 0).0;
    while t < end {
        let l = z.to_local(UnixMillis(t));
        match z.resolve(l) {
            LocalResult::Single(u) => assert_eq!(u.0, t),
            LocalResult::Ambiguous(a, b) => assert!(a.0 == t || b.0 == t),
            LocalResult::Nonexistent => panic!("{l:?} came from a real instant"),
        }
        t += 37 * 60_000;
    }
}

#[test]
fn impossible_and_extreme_local_times_are_nonexistent() {
    let ny = zone("America/New_York");
    assert_eq!(
        ny.resolve(local(2026, 2, 30, 12, 0)),
        LocalResult::Nonexistent
    );
    assert_eq!(
        ny.resolve(local(2026, 4, 31, 12, 0)),
        LocalResult::Nonexistent
    );
    assert_eq!(
        ny.resolve(local(2027, 2, 29, 12, 0)),
        LocalResult::Nonexistent
    );
    assert!(matches!(
        ny.resolve(local(2028, 2, 29, 12, 0)),
        LocalResult::Single(_)
    ));
    // Far outside any calendar: no panic, no answer.
    for year in [i64::MAX, i64::MIN, i64::MAX / 86_400 / 366] {
        assert_eq!(
            ny.resolve(local(year, 1, 1, 0, 0)),
            LocalResult::Nonexistent
        );
    }
}
