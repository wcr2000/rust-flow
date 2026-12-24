//! RF-102 part 2 over the API: `POST /api/v1/workflows/{name}/backfill`.
//! See specs/RF-102-backfill-and-intervals.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;

use rustflow_api::{ApiState, Request, Response, Token, handle};
use rustflow_core::{UnixMillis, days_from_civil};
use rustflow_scheduler::register_schedule;
use rustflow_storage::{NewRun, NewTask, Store, Trigger};

const TOKEN: &str = "0123456789abcdef0123456789abcdef-test";
const SCHEDULED: &str = "version: 1\nname: etl\nschedule: \"0 0 * * *\"\ntimezone: UTC\nstart_date: \"2020-01-01\"\ntasks:\n  a:\n    command: [\"true\"]\n";
const PLAIN: &str = "version: 1\nname: plain\ntasks:\n  a:\n    command: [\"true\"]\n";

fn utc(y: i64, mo: u32, d: u32, h: i64) -> UnixMillis {
    let days = days_from_civil(y, mo, d).unwrap();
    UnixMillis(((days * 24 + h) * 60) * 60_000)
}

fn now() -> UnixMillis {
    utc(2026, 6, 1, 0)
}

fn state() -> ApiState {
    let state = ApiState::new(Store::open_for_tests().unwrap(), Token::new(TOKEN).unwrap());
    let mut w = BTreeMap::new();
    w.insert("etl".to_owned(), SCHEDULED.to_owned());
    w.insert("plain".to_owned(), PLAIN.to_owned());
    state.set_workflows(w);
    state.with_store(|st| {
        register_schedule(st, SCHEDULED, utc(2021, 1, 1, 0)).unwrap();
    });
    state
}

fn req(method: &str, target: &str, body: &str) -> Request {
    Request {
        method: method.to_owned(),
        target: target.to_owned(),
        headers: vec![("Authorization".to_owned(), format!("Bearer {TOKEN}"))],
        body: body.as_bytes().to_vec(),
    }
}

fn call(s: &ApiState, r: &Request) -> Response {
    handle(s, r, now())
}

fn run_count(s: &ApiState, workflow: &str) -> usize {
    s.with_store(|st| st.runs(Some(workflow), 100).unwrap().len())
}

#[test]
fn a_backfill_request_returns_the_report_and_creates_the_runs() {
    let s = state();
    let r = call(
        &s,
        &req(
            "POST",
            "/api/v1/workflows/etl/backfill",
            r#"{"from":"2020-01-02","to":"2020-01-03"}"#,
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(
        r.body.starts_with(
            r#"{"workflow":"etl","from":"2020-01-02T00:00:00.000Z","to":"2020-01-03T00:00:00.000Z","dry_run":false,"max_runs":100,"created":[{"run_id":""#
        ),
        "{}",
        r.body
    );
    assert!(
        r.body.contains(
            r#""run_key":"schedule:2020-01-02T00:00:00.000Z","logical_start":"2020-01-01T00:00:00.000Z","logical_end":"2020-01-02T00:00:00.000Z""#
        ),
        "{}",
        r.body
    );
    assert!(
        r.body.ends_with(
            r#""run_key":"schedule:2020-01-03T00:00:00.000Z","logical_start":"2020-01-02T00:00:00.000Z","logical_end":"2020-01-03T00:00:00.000Z"}],"existing":0,"skipped":0,"truncated":0,"truncated_at_least":false}"#
        ),
        "{}",
        r.body
    );
    assert_eq!(run_count(&s, "etl"), 2);

    // The same request again reports the runs as existing.
    let r = call(
        &s,
        &req(
            "POST",
            "/api/v1/workflows/etl/backfill",
            r#"{"from":"2020-01-02","to":"2020-01-03"}"#,
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(
        r.body.ends_with(
            r#""created":[],"existing":2,"skipped":0,"truncated":0,"truncated_at_least":false}"#
        ),
        "{}",
        r.body
    );
    assert_eq!(run_count(&s, "etl"), 2);
}

#[test]
fn a_dry_run_reports_planned_runs_with_null_ids_and_writes_nothing() {
    let s = state();
    let r = call(
        &s,
        &req(
            "POST",
            "/api/v1/workflows/etl/backfill",
            r#"{"from":"2020-01-02","to":"2020-01-03","dry_run":true}"#,
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(r.body.contains(r#""dry_run":true"#), "{}", r.body);
    assert!(
        r.body
            .contains(r#""created":[{"run_id":null,"run_key":"schedule:2020-01-02T00:00:00.000Z""#),
        "{}",
        r.body
    );
    assert_eq!(run_count(&s, "etl"), 0, "a dry run writes nothing");
}

#[test]
fn max_runs_bounds_the_request_and_the_rest_is_truncated() {
    let s = state();
    let r = call(
        &s,
        &req(
            "POST",
            "/api/v1/workflows/etl/backfill",
            r#"{"from":"2020-01-02","to":"2020-01-05","max_runs":2}"#,
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(r.body.contains(r#""max_runs":2"#), "{}", r.body);
    assert!(
        r.body
            .ends_with(r#""existing":0,"skipped":0,"truncated":2,"truncated_at_least":false}"#),
        "{}",
        r.body
    );
    assert_eq!(run_count(&s, "etl"), 2);
}

#[test]
fn bad_requests_are_refused() {
    let s = state();
    for (body, status, code) in [
        (
            r#"{"from":"2020-01-05","to":"2020-01-01"}"#,
            422,
            "invalid_backfill",
        ),
        (
            r#"{"from":"2020-01-02","to":"2027-01-01"}"#,
            422,
            "invalid_backfill",
        ),
        (
            r#"{"from":"2020-13-01","to":"2020-01-03"}"#,
            422,
            "invalid_backfill",
        ),
        (
            r#"{"from":"2020-01-02T00:00:00","to":"2020-01-03"}"#,
            422,
            "invalid_backfill",
        ),
        (
            r#"{"from":"2020-01-02","to":"2020-01-03","max_runs":0}"#,
            422,
            "invalid_backfill",
        ),
        (
            r#"{"from":"2020-01-02","to":"2020-01-03","max_runs":101}"#,
            422,
            "invalid_backfill",
        ),
        (
            r#"{"from":"2020-01-02","to":"2020-01-03","max_runs":-1}"#,
            422,
            "invalid_backfill",
        ),
        (
            r#"{"from":"2020-01-02","to":"2020-01-03","max_runs":2.5}"#,
            422,
            "invalid_backfill",
        ),
        (
            r#"{"from":"2020-01-02","to":"2020-01-03","max_runs":"2"}"#,
            400,
            "invalid_request",
        ),
        (
            r#"{"from":"2020-01-02","to":"2020-01-03","dry_run":"yes"}"#,
            400,
            "invalid_request",
        ),
        (
            r#"{"from":"2020-01-02","to":"2020-01-03","bogus":1}"#,
            400,
            "invalid_request",
        ),
        (r#"{"to":"2020-01-03"}"#, 400, "invalid_request"),
        (r#"{"from":"2020-01-02"}"#, 400, "invalid_request"),
        (
            r#"{"from":20200102,"to":"2020-01-03"}"#,
            400,
            "invalid_request",
        ),
        (r#"{"from":"","to":"2020-01-03"}"#, 400, "invalid_request"),
        (r#"{}"#, 400, "invalid_request"),
        (r#"[]"#, 400, "invalid_request"),
        (r#"not json"#, 400, "invalid_request"),
    ] {
        let r = call(&s, &req("POST", "/api/v1/workflows/etl/backfill", body));
        assert_eq!(r.status, status, "{body}: {}", r.body);
        assert!(
            r.body.contains(&format!(r#""code":"{code}""#)),
            "{body}: {}",
            r.body
        );
    }
    assert_eq!(run_count(&s, "etl"), 0, "no refused request created a run");
    let rec = s.with_store(|st| st.schedule("etl").unwrap().unwrap());
    assert_eq!(rec.cursor, utc(2020, 1, 1, 0), "and none moved the cursor");

    // A workflow without a registered schedule is 404, without and with a
    // loaded pipeline.
    for name in ["plain", "nope"] {
        let r = call(
            &s,
            &req(
                "POST",
                &format!("/api/v1/workflows/{name}/backfill"),
                r#"{"from":"2020-01-02","to":"2020-01-03"}"#,
            ),
        );
        assert_eq!(r.status, 404, "{name}: {}", r.body);
        assert!(r.body.contains(r#""code":"not_found""#), "{}", r.body);
    }

    // Method, query and authentication are checked as everywhere else.
    let r = call(&s, &req("GET", "/api/v1/workflows/etl/backfill", ""));
    assert_eq!(r.status, 405, "{}", r.body);
    assert!(r.headers.contains(&("Allow".to_owned(), "POST".to_owned())));
    let r = call(
        &s,
        &req(
            "POST",
            "/api/v1/workflows/etl/backfill?x=1",
            r#"{"from":"2020-01-02","to":"2020-01-03"}"#,
        ),
    );
    assert_eq!(r.status, 400, "{}", r.body);
    let mut no_token = req(
        "POST",
        "/api/v1/workflows/etl/backfill",
        r#"{"from":"2020-01-02","to":"2020-01-03"}"#,
    );
    no_token.headers.clear();
    assert_eq!(call(&s, &no_token).status, 401);
}

#[test]
fn a_run_key_held_by_a_manual_run_is_a_conflict_and_creates_nothing() {
    let s = state();
    s.with_store(|st| {
        st.create_run(
            &NewRun {
                workflow: "etl".into(),
                snapshot: SCHEDULED.into(),
                project: "default".into(),
                run_key: "schedule:2020-01-03T00:00:00.000Z".into(),
                trigger: Trigger::Manual,
                logical_start: None,
                logical_end: None,
                tasks: vec![NewTask {
                    task_id: "a".into(),
                    max_attempts: 1,
                }],
            },
            utc(2021, 1, 1, 0),
        )
        .unwrap();
    });
    let r = call(
        &s,
        &req(
            "POST",
            "/api/v1/workflows/etl/backfill",
            r#"{"from":"2020-01-02","to":"2020-01-03"}"#,
        ),
    );
    assert_eq!(r.status, 409, "{}", r.body);
    assert!(r.body.contains(r#""code":"conflict""#), "{}", r.body);
    assert_eq!(run_count(&s, "etl"), 1, "nothing was created");
}
