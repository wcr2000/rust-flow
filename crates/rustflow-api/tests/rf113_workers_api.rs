//! RF-113: the standing-worker registry over the HTTP API (ADR-016).
//! See specs/RF-113-worker-pool.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_api::{ApiState, Request, Response, Token, handle};
use rustflow_core::UnixMillis;
use rustflow_scheduler::tick;
use rustflow_storage::{Store, WORKER_STALE_AFTER_MS};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);
const TOKEN: &str = "0123456789abcdef0123456789abcdef-test";

fn state() -> ApiState {
    ApiState::new(Store::open_for_tests().unwrap(), Token::new(TOKEN).unwrap())
}

fn req(method: &str, target: &str) -> Request {
    Request {
        method: method.to_owned(),
        target: target.to_owned(),
        headers: vec![("Authorization".to_owned(), format!("Bearer {TOKEN}"))],
        body: Vec::new(),
    }
}

fn call(s: &ApiState, r: &Request) -> Response {
    handle(s, r, T0)
}

fn field(body: &str, name: &str) -> String {
    let key = format!("\"{name}\":\"");
    let start = body.find(&key).unwrap() + key.len();
    let end = body[start..].find('"').unwrap() + start;
    body[start..end].to_owned()
}

#[test]
fn no_workers_is_an_empty_list() {
    let s = state();
    let r = call(&s, &req("GET", "/api/v1/workers"));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.body, r#"{"workers":[]}"#);
}

#[test]
fn registered_workers_are_listed_by_id_with_pools_bundle_slots_and_times() {
    let s = state();
    s.with_store(|st| {
        st.register_worker("worker-b", &["big".to_owned()], Some("v1.2.3"), 8, T0)
            .unwrap();
        st.register_worker("worker-a", &[], None, 2, T0).unwrap();
    });
    let r = call(&s, &req("GET", "/api/v1/workers"));
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(
        r.body.starts_with(
            r#"{"workers":[{"worker_id":"worker-a","pools":[],"bundle":null,"slots":2,"started_at":""#
        ),
        "{}",
        r.body
    );
    assert!(
        r.body.contains(
            r#""stale":false},{"worker_id":"worker-b","pools":["big"],"bundle":"v1.2.3","slots":8,"started_at":""#
        ),
        "{}",
        r.body
    );
    assert!(r.body.ends_with(r#"","stale":false}]}"#), "{}", r.body);
    // The two workers were registered at T0, the time of the call.
    assert_eq!(
        r.body
            .matches(&format!(r#""started_at":"{}""#, T0.to_rfc3339()))
            .count(),
        2
    );
}

#[test]
fn a_worker_is_stale_past_the_limit_and_not_at_it() {
    let s = state();
    s.with_store(|st| {
        st.register_worker("worker-a", &[], None, 2, T0).unwrap();
    });
    let edge = handle(
        &s,
        &req("GET", "/api/v1/workers"),
        UnixMillis(T0.0 + WORKER_STALE_AFTER_MS),
    );
    assert_eq!(edge.status, 200, "{}", edge.body);
    assert_eq!(
        edge.body.matches(r#""stale":true"#).count(),
        0,
        "{}",
        edge.body
    );
    assert_eq!(
        edge.body.matches(r#""stale":false"#).count(),
        1,
        "{}",
        edge.body
    );

    let past = handle(
        &s,
        &req("GET", "/api/v1/workers"),
        UnixMillis(T0.0 + WORKER_STALE_AFTER_MS + 1),
    );
    assert_eq!(past.status, 200, "{}", past.body);
    assert_eq!(
        past.body.matches(r#""stale":true"#).count(),
        1,
        "{}",
        past.body
    );
}

#[test]
fn the_workers_endpoint_is_get_only_takes_no_query_and_needs_a_token() {
    let s = state();
    let r = call(&s, &req("POST", "/api/v1/workers"));
    assert_eq!(r.status, 405, "{}", r.body);
    assert!(
        r.headers
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("allow") && v == "GET"),
        "{:?}",
        r.headers
    );
    assert_eq!(call(&s, &req("GET", "/api/v1/workers?x=1")).status, 400);

    let mut anon = req("GET", "/api/v1/workers");
    anon.headers.clear();
    assert_eq!(call(&s, &anon).status, 401);
}

#[test]
fn a_viewer_token_reads_the_registry() {
    let s = state();
    let mut create = req("POST", "/api/v1/tokens");
    create.body = br#"{"name":"viewer-one","role":"viewer"}"#.to_vec();
    let r = call(&s, &create);
    assert_eq!(r.status, 201, "{}", r.body);
    let value = field(&r.body, "token");

    let mut read = req("GET", "/api/v1/workers");
    read.headers = vec![("Authorization".to_owned(), format!("Bearer {value}"))];
    let r = call(&s, &read);
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.body, r#"{"workers":[]}"#);
}

const POOLED: &str = "version: 1\nname: p\ntasks:\n  light:\n    command: [\"true\"]\n  heavy:\n    pool: big\n    command: [\"true\"]\n";
const BUNDLED: &str = "version: 1\nname: q\nbundle: v1\ntasks:\n  t:\n    command: [\"true\"]\n";

fn with_runs() -> ApiState {
    let s = state();
    let mut w = std::collections::BTreeMap::new();
    w.insert("p".to_owned(), POOLED.to_owned());
    w.insert("q".to_owned(), BUNDLED.to_owned());
    s.set_workflows(w);
    for name in ["p", "q"] {
        let r = call(&s, &req("POST", &format!("/api/v1/workflows/{name}/runs")));
        assert_eq!(r.status, 201, "{}", r.body);
    }
    s.with_store(|st| tick(st, T0).unwrap());
    s
}

#[test]
fn unserved_lists_ready_tasks_no_live_worker_serves() {
    let s = state();
    let r = call(&s, &req("GET", "/api/v1/workers/unserved"));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.body, r#"{"unserved":[]}"#);

    let s = with_runs();
    let r = call(&s, &req("GET", "/api/v1/workers/unserved"));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        r#"{"unserved":[{"pool":"big","bundle":null,"ready_tasks":1},{"pool":"default","bundle":null,"ready_tasks":1},{"pool":"default","bundle":"v1","ready_tasks":1}]}"#
    );

    // A live worker for pool big with bundle v1 serves the big task; the
    // default pool still waits.
    s.with_store(|st| {
        st.register_worker("w-big", &["big".to_owned()], Some("v1"), 4, T0)
            .unwrap();
    });
    let r = call(&s, &req("GET", "/api/v1/workers/unserved"));
    assert_eq!(
        r.body,
        r#"{"unserved":[{"pool":"default","bundle":null,"ready_tasks":1},{"pool":"default","bundle":"v1","ready_tasks":1}]}"#
    );

    // A worker nothing has been heard from for longer than the staleness
    // limit serves nothing.
    s.with_store(|st| {
        st.register_worker(
            "w-big",
            &["big".to_owned()],
            Some("v1"),
            4,
            UnixMillis(T0.0 - WORKER_STALE_AFTER_MS - 1),
        )
        .unwrap();
    });
    let r = call(&s, &req("GET", "/api/v1/workers/unserved"));
    assert_eq!(
        r.body,
        r#"{"unserved":[{"pool":"big","bundle":null,"ready_tasks":1},{"pool":"default","bundle":null,"ready_tasks":1},{"pool":"default","bundle":"v1","ready_tasks":1}]}"#
    );
}

#[test]
fn the_unserved_endpoint_is_get_only_takes_no_query_and_needs_a_token() {
    let s = state();
    let r = call(&s, &req("POST", "/api/v1/workers/unserved"));
    assert_eq!(r.status, 405, "{}", r.body);
    assert_eq!(
        call(&s, &req("GET", "/api/v1/workers/unserved?x=1")).status,
        400
    );
    let mut anon = req("GET", "/api/v1/workers/unserved");
    anon.headers.clear();
    assert_eq!(call(&s, &anon).status, 401);
}
