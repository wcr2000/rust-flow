//! RF-131: `GET /metrics` in Prometheus text format. See
//! specs/RF-131-metrics-and-logs.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;

use rustflow_api::{ApiState, Request, Response, Token, handle};
use rustflow_core::UnixMillis;
use rustflow_scheduler::{AttemptEnd, create_manual_run, record_result, tick};
use rustflow_storage::Store;

const T0: UnixMillis = UnixMillis(1_766_000_000_000);
const TOKEN: &str = "0123456789abcdef0123456789abcdef-rf131";
const ETL: &str = "version: 1\nname: etl\nschedule: \"0 * * * *\"\ntasks:\n  extract:\n    command: [\"true\"]\n  load:\n    command: [\"true\"]\n    depends_on: [extract]\n";

fn req(method: &str, target: &str, token: Option<&str>) -> Request {
    Request {
        method: method.to_owned(),
        target: target.to_owned(),
        headers: token
            .map(|t| vec![("Authorization".to_owned(), format!("Bearer {t}"))])
            .unwrap_or_default(),
        body: Vec::new(),
    }
}

fn header<'a>(r: &'a Response, name: &str) -> Option<&'a str> {
    r.headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

/// The value of the sample line that starts with `series` (name and labels).
fn value(body: &str, series: &str) -> Option<f64> {
    body.lines()
        .find(|l| l.strip_prefix(series).is_some_and(|r| r.starts_with(' ')))
        .and_then(|l| l.rsplit_once(' '))
        .and_then(|(_, v)| v.parse().ok())
}

fn state() -> ApiState {
    let mut store = Store::open_for_tests().unwrap();
    rustflow_scheduler::register_schedule(&mut store, ETL, T0).unwrap();
    let s = ApiState::new(store, Token::new(TOKEN).unwrap());
    let mut w = BTreeMap::new();
    w.insert("etl".to_owned(), ETL.to_owned());
    s.set_workflows(w);
    s
}

#[test]
fn metrics_need_the_token_and_only_get() {
    let s = state();
    let r = handle(&s, &req("GET", "/metrics", None), T0);
    assert_eq!(r.status, 401);
    let r = handle(
        &s,
        &req("GET", "/metrics", Some("wrong-token-wrong-token-wrong-tok")),
        T0,
    );
    assert_eq!(r.status, 401);
    // The token is checked first, as for every API path.
    let r = handle(&s, &req("POST", "/metrics", None), T0);
    assert_eq!(r.status, 401);
    let r = handle(&s, &req("POST", "/metrics", Some(TOKEN)), T0);
    assert_eq!(r.status, 405);
    let r = handle(&s, &req("GET", "/metrics?x=1", Some(TOKEN)), T0);
    assert_eq!(r.status, 400);
    let r = handle(&s, &req("GET", "/metrics", Some(TOKEN)), T0);
    assert_eq!(r.status, 200);
    assert_eq!(
        header(&r, "Content-Type"),
        Some("text/plain; version=0.0.4; charset=utf-8")
    );
}

#[test]
fn metrics_count_runs_tasks_attempts_and_waiting() {
    let s = state();
    let run = s.with_store(|st| {
        let id = create_manual_run(st, ETL, None, T0)
            .unwrap()
            .run_id()
            .to_owned();
        tick(st, T0).unwrap();
        let c = st
            .claim(&id, "extract", "w1", UnixMillis(T0.0 + 30_000), T0)
            .unwrap();
        record_result(
            st,
            c.attempt_id,
            c.fence,
            &AttemptEnd::Exited(0),
            UnixMillis(T0.0 + 2_000),
        )
        .unwrap();
        tick(st, UnixMillis(T0.0 + 2_000)).unwrap();
        id
    });
    assert!(run.starts_with("run_"));
    let now = UnixMillis(T0.0 + 12_000);
    let body = handle(&s, &req("GET", "/metrics", Some(TOKEN)), now).body;
    assert_eq!(value(&body, "rustflow_store_up"), Some(1.0), "{body}");
    assert_eq!(
        value(&body, "rustflow_runs{state=\"running\"}"),
        Some(1.0),
        "{body}"
    );
    assert_eq!(
        value(&body, "rustflow_task_instances{state=\"succeeded\"}"),
        Some(1.0)
    );
    assert_eq!(
        value(&body, "rustflow_task_instances{state=\"ready\"}"),
        Some(1.0)
    );
    assert_eq!(
        value(&body, "rustflow_attempts{state=\"succeeded\"}"),
        Some(1.0)
    );
    // `load` became ready at T0 + 2 s and has waited 10 s.
    assert_eq!(
        value(&body, "rustflow_ready_oldest_age_seconds"),
        Some(10.0)
    );
    assert_eq!(
        value(&body, "rustflow_attempts_ended_recent{state=\"succeeded\"}"),
        Some(1.0)
    );
    assert_eq!(
        value(
            &body,
            "rustflow_attempts_ended_recent_seconds{state=\"succeeded\"}"
        ),
        Some(2.0)
    );
    assert_eq!(
        value(&body, "rustflow_schedules{paused=\"false\"}"),
        Some(1.0)
    );
    assert_eq!(
        value(&body, "rustflow_schedules{paused=\"true\"}"),
        Some(0.0)
    );
    assert!(body.contains("# TYPE rustflow_runs gauge"));
    assert!(body.contains("rustflow_build_info{version=\""));
    if std::path::Path::new("/proc/self/status").exists() {
        assert!(value(&body, "process_resident_memory_bytes").unwrap() > 0.0);
        assert!(value(&body, "process_cpu_seconds_total").is_some());
    }
    // States without rows report 0 rather than disappearing.
    assert_eq!(value(&body, "rustflow_runs{state=\"failed\"}"), Some(0.0));
    assert_eq!(value(&body, "rustflow_attempts{state=\"lost\"}"), Some(0.0));
    // Out of the 5-minute window, the recent counts drop to 0.
    let later = UnixMillis(T0.0 + 400_000);
    let body = handle(&s, &req("GET", "/metrics", Some(TOKEN)), later).body;
    assert_eq!(
        value(&body, "rustflow_attempts_ended_recent{state=\"succeeded\"}"),
        Some(0.0)
    );
    assert_eq!(
        value(
            &body,
            "rustflow_attempts_ended_recent_seconds{state=\"succeeded\"}"
        ),
        Some(0.0)
    );
}

#[test]
fn metrics_show_the_scheduler_leader_while_its_lease_holds() {
    let s = state();
    s.with_store(|st| {
        st.claim_leadership("scheduler", "serve-a-1-abc", T0, UnixMillis(T0.0 + 15_000))
            .unwrap()
    });
    let body = handle(&s, &req("GET", "/metrics", Some(TOKEN)), T0).body;
    assert_eq!(
        value(&body, "rustflow_scheduler_leader{holder=\"serve-a-1-abc\"}"),
        Some(1.0)
    );
    assert_eq!(
        value(&body, "rustflow_scheduler_lease_expires_timestamp_seconds"),
        Some(1_766_000_015.0)
    );
    let late = UnixMillis(T0.0 + 20_000);
    let body = handle(&s, &req("GET", "/metrics", Some(TOKEN)), late).body;
    assert!(!body.contains("rustflow_scheduler_leader{"), "{body}");
}
