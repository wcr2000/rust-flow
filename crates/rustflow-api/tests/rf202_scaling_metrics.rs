//! RF-202: autoscaling signals on `GET /metrics` (ADR-036). See
//! specs/RF-202-autoscaling.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;

use rustflow_api::{ApiState, Request, Response, Token, handle};
use rustflow_core::UnixMillis;
use rustflow_scheduler::tick;
use rustflow_storage::{Store, WORKER_STALE_AFTER_MS};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);
const TOKEN: &str = "0123456789abcdef0123456789abcdef-rf202";

const POOLED: &str = "version: 1\nname: p\ntasks:\n  light:\n    command: [\"true\"]\n  heavy:\n    pool: big\n    command: [\"true\"]\n";
const BUNDLED: &str = "version: 1\nname: q\nbundle: v1\ntasks:\n  t:\n    command: [\"true\"]\n";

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

/// The value of the sample line that starts with `series` (name and labels).
fn value(body: &str, series: &str) -> Option<f64> {
    body.lines()
        .find(|l| l.strip_prefix(series).is_some_and(|r| r.starts_with(' ')))
        .and_then(|l| l.rsplit_once(' '))
        .and_then(|(_, v)| v.parse().ok())
}

fn state() -> ApiState {
    ApiState::new(Store::open_for_tests().unwrap(), Token::new(TOKEN).unwrap())
}

/// Two pipelines, `p` (pools `default` and `big`) and `q` (bundle `v1`,
/// pool `default`), each with one run ticked so every first task is ready.
fn with_runs() -> ApiState {
    let s = state();
    let mut w = BTreeMap::new();
    w.insert("p".to_owned(), POOLED.to_owned());
    w.insert("q".to_owned(), BUNDLED.to_owned());
    s.set_workflows(w);
    for name in ["p", "q"] {
        let r = handle(
            &s,
            &req(
                "POST",
                &format!("/api/v1/workflows/{name}/runs"),
                Some(TOKEN),
            ),
            T0,
        );
        assert_eq!(r.status, 201, "{}", r.body);
    }
    s.with_store(|st| tick(st, T0).unwrap());
    s
}

fn metrics(s: &ApiState, now: UnixMillis) -> String {
    let r = handle(s, &req("GET", "/metrics", Some(TOKEN)), now);
    assert_eq!(r.status, 200);
    r.body
}

fn unserved(s: &ApiState, now: UnixMillis) -> Response {
    handle(s, &req("GET", "/api/v1/workers/unserved", Some(TOKEN)), now)
}

#[test]
fn metrics_export_ready_tasks_slots_and_unserved_per_pool() {
    let s = with_runs();
    s.with_store(|st| {
        st.register_worker("w-big", &["big".to_owned()], Some("v1"), 4, T0)
            .unwrap();
        st.register_worker("w-any", &[], None, 2, T0).unwrap();
    });
    let now = UnixMillis(T0.0 + 1_000);
    let body = metrics(&s, now);
    assert!(body.contains("# TYPE rustflow_ready_tasks gauge"), "{body}");
    assert!(body.contains("# TYPE rustflow_pool_slots gauge"), "{body}");
    assert!(
        body.contains("# TYPE rustflow_unserved_tasks gauge"),
        "{body}"
    );
    // `light` (default) plus q's task (default, bundle v1); `heavy` is big.
    assert_eq!(
        value(&body, "rustflow_ready_tasks{pool=\"default\"}"),
        Some(2.0),
        "{body}"
    );
    assert_eq!(
        value(&body, "rustflow_ready_tasks{pool=\"big\"}"),
        Some(1.0),
        "{body}"
    );
    // Slots: `w-big` under its pool, the pool-less `w-any` under pool="".
    assert_eq!(
        value(&body, "rustflow_pool_slots{pool=\"big\"}"),
        Some(4.0),
        "{body}"
    );
    assert_eq!(
        value(&body, "rustflow_pool_slots{pool=\"\"}"),
        Some(2.0),
        "{body}"
    );
    assert!(
        !body.contains("rustflow_pool_slots{pool=\"default\"}"),
        "{body}"
    );
    // `w-big` serves the big task; `w-any` has no bundle label, so the
    // bundle-v1 task stays unserved.
    assert_eq!(
        value(
            &body,
            "rustflow_unserved_tasks{pool=\"default\",bundle=\"v1\"}"
        ),
        Some(1.0),
        "{body}"
    );
    assert!(
        !body.contains("rustflow_unserved_tasks{pool=\"big\""),
        "{body}"
    );
    assert!(
        !body.contains("rustflow_unserved_tasks{pool=\"default\",bundle=\"\"}"),
        "{body}"
    );
    // The endpoint reports the same row.
    let r = unserved(&s, now);
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        r#"{"unserved":[{"pool":"default","bundle":"v1","ready_tasks":1}]}"#
    );
}

#[test]
fn the_three_series_and_the_unserved_endpoint_agree() {
    let s = with_runs();
    let body = metrics(&s, T0);
    // No workers at all: every ready task is unserved, no slots sample.
    assert_eq!(
        value(&body, "rustflow_ready_tasks{pool=\"default\"}"),
        Some(2.0)
    );
    assert_eq!(
        value(&body, "rustflow_ready_tasks{pool=\"big\"}"),
        Some(1.0)
    );
    assert!(!body.contains("rustflow_pool_slots{"), "{body}");
    assert_eq!(
        value(&body, "rustflow_unserved_tasks{pool=\"big\",bundle=\"\"}"),
        Some(1.0),
        "{body}"
    );
    assert_eq!(
        value(
            &body,
            "rustflow_unserved_tasks{pool=\"default\",bundle=\"\"}"
        ),
        Some(1.0),
        "{body}"
    );
    assert_eq!(
        value(
            &body,
            "rustflow_unserved_tasks{pool=\"default\",bundle=\"v1\"}"
        ),
        Some(1.0),
        "{body}"
    );
    let r = unserved(&s, T0);
    assert_eq!(
        r.body,
        r#"{"unserved":[{"pool":"big","bundle":null,"ready_tasks":1},{"pool":"default","bundle":null,"ready_tasks":1},{"pool":"default","bundle":"v1","ready_tasks":1}]}"#
    );

    // A live worker for pool big serves the big task; the default rows stay.
    s.with_store(|st| {
        st.register_worker("w-big", &["big".to_owned()], None, 3, T0)
            .unwrap();
    });
    let now = UnixMillis(T0.0 + 1_000);
    let body = metrics(&s, now);
    assert_eq!(
        value(&body, "rustflow_pool_slots{pool=\"big\"}"),
        Some(3.0),
        "{body}"
    );
    assert!(
        !body.contains("rustflow_unserved_tasks{pool=\"big\""),
        "{body}"
    );
    assert_eq!(
        value(
            &body,
            "rustflow_unserved_tasks{pool=\"default\",bundle=\"\"}"
        ),
        Some(1.0),
        "{body}"
    );
    let r = unserved(&s, now);
    assert_eq!(
        r.body,
        r#"{"unserved":[{"pool":"default","bundle":null,"ready_tasks":1},{"pool":"default","bundle":"v1","ready_tasks":1}]}"#
    );
}

#[test]
fn a_stale_worker_counts_no_slots_and_serves_nothing() {
    let s = with_runs();
    s.with_store(|st| {
        st.register_worker(
            "w-gone",
            &["big".to_owned()],
            None,
            4,
            UnixMillis(T0.0 - WORKER_STALE_AFTER_MS - 1),
        )
        .unwrap();
    });
    let body = metrics(&s, T0);
    assert!(!body.contains("rustflow_pool_slots{"), "{body}");
    assert_eq!(
        value(&body, "rustflow_unserved_tasks{pool=\"big\",bundle=\"\"}"),
        Some(1.0),
        "{body}"
    );
    // A repeated pool in one worker's allow-list counts its slots once.
    s.with_store(|st| {
        st.register_worker("w-dup", &["big".to_owned(), "big".to_owned()], None, 5, T0)
            .unwrap();
    });
    let body = metrics(&s, UnixMillis(T0.0 + 500));
    assert_eq!(
        value(&body, "rustflow_pool_slots{pool=\"big\"}"),
        Some(5.0),
        "{body}"
    );
    assert!(
        !body.contains("rustflow_unserved_tasks{pool=\"big\""),
        "{body}"
    );
}

#[test]
fn an_empty_store_and_an_idle_pool_add_no_ready_sample() {
    let s = state();
    // Same token rule as before (RF-131, ADR-034).
    let anon = handle(&s, &req("GET", "/metrics", None), T0);
    assert_eq!(anon.status, 401);
    let body = metrics(&s, T0);
    assert_eq!(value(&body, "rustflow_store_up"), Some(1.0), "{body}");
    assert_eq!(value(&body, "rustflow_ready_oldest_age_seconds"), Some(0.0));
    assert!(!body.contains("rustflow_ready_tasks{"), "{body}");
    assert!(!body.contains("rustflow_pool_slots{"), "{body}");
    assert!(!body.contains("rustflow_unserved_tasks{"), "{body}");

    // A worker with slots but no ready task: slots are exported, the
    // ready and unserved series still have no sample.
    s.with_store(|st| {
        st.register_worker("w-idle", &["idle".to_owned()], None, 1, T0)
            .unwrap();
    });
    let body = metrics(&s, T0);
    assert_eq!(
        value(&body, "rustflow_pool_slots{pool=\"idle\"}"),
        Some(1.0),
        "{body}"
    );
    assert!(!body.contains("rustflow_ready_tasks{"), "{body}");
    assert!(!body.contains("rustflow_unserved_tasks{"), "{body}");
}
