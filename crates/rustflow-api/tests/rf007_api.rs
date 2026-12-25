//! RF-007: versioned HTTP API, typed errors, authentication and binding.
//! See specs/RF-007-cli-and-api.md, section HTTP API.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use rustflow_api::{
    ApiState, BindError, Request, Response, Server, Token, check_bind, constant_time_eq, handle,
    parse_request,
};
use rustflow_core::{TaskState, UnixMillis};
use rustflow_scheduler::{AttemptEnd, record_result, tick};
use rustflow_storage::{LogStream, Store};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);
const TOKEN: &str = "0123456789abcdef0123456789abcdef-test";

const ETL: &str = "version: 1\nname: etl\nschedule: \"0 * * * *\"\ntasks:\n  extract:\n    command: [\"true\"]\n  load:\n    command: [\"true\"]\n    depends_on: [extract]\n";
const ADHOC: &str = "version: 1\nname: adhoc\ntasks:\n  only:\n    command: [\"true\"]\n";

fn state() -> ApiState {
    let mut store = Store::open_for_tests().unwrap();
    rustflow_scheduler::register_schedule(&mut store, ETL, T0).unwrap();
    let state = ApiState::new(store, Token::new(TOKEN).unwrap());
    let mut w = BTreeMap::new();
    w.insert("etl".to_owned(), ETL.to_owned());
    w.insert("adhoc".to_owned(), ADHOC.to_owned());
    state.set_workflows(w);
    state
}

fn req(method: &str, target: &str, headers: &[(&str, &str)]) -> Request {
    Request {
        method: method.to_owned(),
        target: target.to_owned(),
        headers: headers
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect(),
        body: Vec::new(),
    }
}

fn authed(method: &str, target: &str) -> Request {
    req(
        method,
        target,
        &[("Authorization", &format!("Bearer {TOKEN}"))],
    )
}

fn call(s: &ApiState, r: &Request) -> Response {
    handle(s, r, T0)
}

fn header<'a>(r: &'a Response, name: &str) -> Option<&'a str> {
    r.headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

fn error_code(r: &Response) -> String {
    // {"error":{"code":"…","message":"…","request_id":"…"}}
    let body = &r.body;
    assert!(
        body.starts_with("{\"error\":{\"code\":\""),
        "not a typed error: {body}"
    );
    assert!(body.contains("\"message\":\""), "{body}");
    assert!(body.contains("\"request_id\":\""), "{body}");
    let rest = &body["{\"error\":{\"code\":\"".len()..];
    rest[..rest.find('"').unwrap()].to_owned()
}

/// Value of a top-level string field in a flat JSON object.
fn field(body: &str, name: &str) -> Option<String> {
    let key = format!("\"{name}\":\"");
    let start = body.find(&key)? + key.len();
    let end = body[start..].find('"')? + start;
    Some(body[start..end].to_owned())
}

fn create_run(s: &ApiState, workflow: &str, key: Option<&str>) -> Response {
    let auth = format!("Bearer {TOKEN}");
    let mut h = vec![("Authorization", auth.as_str())];
    if let Some(k) = key {
        h.push(("Idempotency-Key", k));
    }
    call(
        s,
        &req("POST", &format!("/api/v1/workflows/{workflow}/runs"), &h),
    )
}

// ---- A2: versioned paths and typed errors ----

#[test]
fn health_endpoints_need_no_token() {
    let s = state();
    for path in ["/api/v1/health/live", "/api/v1/health/ready"] {
        let r = call(&s, &req("GET", path, &[]));
        assert_eq!(r.status, 200, "{path}");
        assert_eq!(r.body, "{\"status\":\"ok\"}");
        assert_eq!(header(&r, "Content-Type"), Some("application/json"));
    }
}

#[test]
fn unknown_paths_and_versions_are_typed_404s() {
    let s = state();
    for path in [
        "/api/v2/workflows",
        "/api/v1/nothing",
        "/",
        "/api/v1",
        "/api/v1/runs/x/y/z",
    ] {
        let r = call(&s, &authed("GET", path));
        assert_eq!(r.status, 404, "{path}");
        assert_eq!(error_code(&r), "not_found");
    }
}

#[test]
fn wrong_method_is_405_with_allow() {
    let s = state();
    let r = call(&s, &authed("DELETE", "/api/v1/workflows"));
    assert_eq!(
        (r.status, error_code(&r).as_str()),
        (405, "method_not_allowed")
    );
    assert_eq!(header(&r, "Allow"), Some("GET"));
    let r = call(&s, &authed("GET", "/api/v1/workflows/etl/runs"));
    assert_eq!(r.status, 405);
    assert_eq!(header(&r, "Allow"), Some("POST"));
}

#[test]
fn unsafe_characters_in_paths_and_queries_are_400() {
    let s = state();
    for target in [
        "/api/v1/runs/%2e%2e",
        "/api/v1/runs/a b",
        "/api/v1/runs?workflow=../x",
        "/api/v1/runs?limit=abc",
        "/api/v1/runs?limit=0",
        "/api/v1/runs?limit=1001",
        "/api/v1/attempts/x/logs",
        "/api/v1/attempts/1/logs?after=-1",
        "/api/v1/runs?bogus=1",
    ] {
        let r = call(&s, &authed("GET", target));
        assert_eq!(
            (r.status, error_code(&r).as_str()),
            (400, "invalid_request"),
            "{target}"
        );
    }
}

#[test]
fn request_ids_are_echoed_when_safe_and_generated_otherwise() {
    let s = state();
    let auth = format!("Bearer {TOKEN}");
    let r = call(
        &s,
        &req(
            "GET",
            "/api/v1/runs/missing",
            &[("Authorization", &auth), ("X-Request-Id", "abc-123")],
        ),
    );
    assert_eq!(header(&r, "X-Request-Id"), Some("abc-123"));
    assert_eq!(field(&r.body, "request_id").as_deref(), Some("abc-123"));
    let r = call(
        &s,
        &req(
            "GET",
            "/api/v1/runs/missing",
            &[("Authorization", &auth), ("X-Request-Id", "bad id\"x")],
        ),
    );
    let id = header(&r, "X-Request-Id").unwrap();
    assert!(!id.is_empty() && id != "bad id\"x");
    assert!(id.bytes().all(|b| b.is_ascii_alphanumeric()));
    // Success responses carry one too.
    let r = call(&s, &req("GET", "/api/v1/health/live", &[]));
    assert!(header(&r, "X-Request-Id").is_some());
}

#[test]
fn not_found_resources_are_typed() {
    let s = state();
    for (m, p) in [
        ("GET", "/api/v1/runs/missing"),
        ("GET", "/api/v1/runs/missing/tasks"),
        ("POST", "/api/v1/runs/missing/cancel"),
        ("POST", "/api/v1/workflows/missing/runs"),
        ("POST", "/api/v1/workflows/adhoc/pause"),
        ("POST", "/api/v1/workflows/missing/resume"),
        ("GET", "/api/v1/attempts/999/logs"),
        ("POST", "/api/v1/runs/missing/tasks/a/retry"),
    ] {
        let r = call(&s, &authed(m, p));
        assert_eq!(
            (r.status, error_code(&r).as_str()),
            (404, "not_found"),
            "{m} {p}"
        );
    }
}

#[test]
fn internal_errors_do_not_leak_details_and_ready_reports_a_broken_store() {
    let dir = std::env::temp_dir().join(format!(
        "rustflow-rf007-broken-{}-{}",
        std::process::id(),
        rustflow_core::random_hex(4)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("rustflow.db");
    let s = ApiState::new(Store::open(&db).unwrap(), Token::new(TOKEN).unwrap());
    // Break the database behind the store's back.
    let raw = rusqlite::Connection::open(&db).unwrap();
    raw.execute_batch("DROP TABLE schema_migrations; DROP TABLE task_instance; DROP TABLE run;")
        .unwrap();
    let r = call(&s, &req("GET", "/api/v1/health/ready", &[]));
    assert_eq!((r.status, error_code(&r).as_str()), (503, "unavailable"));
    let r = call(&s, &authed("GET", "/api/v1/runs"));
    assert!(r.status == 500 || r.status == 503, "{}", r.status);
    assert!(!r.body.to_lowercase().contains("sqlite"), "{}", r.body);
    assert!(!r.body.contains("no such table"), "{}", r.body);
    // Liveness does not depend on the store.
    assert_eq!(
        call(&s, &req("GET", "/api/v1/health/live", &[])).status,
        200
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// ---- A4: authentication ----

const MUTATIONS: &[&str] = &[
    "/api/v1/workflows/etl/runs",
    "/api/v1/workflows/etl/pause",
    "/api/v1/workflows/etl/resume",
    "/api/v1/runs/any/cancel",
    "/api/v1/runs/any/tasks/a/retry",
    "/api/v1/runs/any/tasks/a/mark-succeeded",
    "/api/v1/runs/any/tasks/a/mark-failed",
];

const READS: &[&str] = &[
    "/api/v1/workflows",
    "/api/v1/runs",
    "/api/v1/runs/any",
    "/api/v1/runs/any/tasks",
    "/api/v1/attempts/1/logs",
];

#[test]
fn every_mutation_and_read_requires_the_token() {
    let s = state();
    let wrong = format!("Bearer {}x", &TOKEN[..TOKEN.len() - 1]);
    let short = "Bearer abc".to_owned();
    let cases: Vec<Vec<(&str, &str)>> = vec![
        vec![],
        vec![("Authorization", wrong.as_str())],
        vec![("Authorization", short.as_str())],
        vec![("Authorization", TOKEN)],
        vec![("Authorization", "Basic dXNlcjpwYXNz")],
        vec![("Authorization", "Bearer")],
    ];
    for (method, paths) in [("POST", MUTATIONS), ("GET", READS)] {
        for path in paths {
            for h in &cases {
                let r = call(&s, &req(method, path, h));
                assert_eq!(r.status, 401, "{method} {path} {h:?}");
                assert_eq!(error_code(&r), "unauthorized");
                assert_eq!(header(&r, "WWW-Authenticate"), Some("Bearer"));
            }
        }
    }
    // Nothing was created by the refused requests.
    assert!(s.with_store(|st| st.runs(None, 100).unwrap()).is_empty());
    assert!(!s.with_store(|st| st.schedule("etl").unwrap().unwrap().paused));
}

#[test]
fn auth_is_checked_before_routing() {
    let s = state();
    let r = call(&s, &req("GET", "/api/v1/does-not-exist", &[]));
    assert_eq!(r.status, 401);
    let r = call(&s, &req("POST", "/api/v9/x", &[]));
    assert_eq!(r.status, 401);
}

#[test]
fn bearer_scheme_is_case_insensitive_and_token_is_exact() {
    let s = state();
    let lower = format!("bearer {TOKEN}");
    let r = call(
        &s,
        &req("GET", "/api/v1/workflows", &[("authorization", &lower)]),
    );
    assert_eq!(r.status, 200);
    let padded = format!("Bearer  {TOKEN} ");
    let r = call(
        &s,
        &req("GET", "/api/v1/workflows", &[("Authorization", &padded)]),
    );
    assert_eq!(r.status, 401, "extra spaces are not the token");
}

#[test]
fn tokens_must_be_long_printable_and_are_never_shown() {
    assert!(Token::new("short").is_err());
    assert!(Token::new(&"a".repeat(31)).is_err());
    assert!(Token::new(&format!("{}\u{7f}", "a".repeat(40))).is_err());
    assert!(Token::new(&format!("{} b", "a".repeat(40))).is_err());
    assert!(Token::new(&"é".repeat(40)).is_err());
    let t = Token::new(TOKEN).unwrap();
    assert!(!format!("{t:?}").contains(TOKEN));
    let g = Token::generate().unwrap();
    assert_eq!(g.expose().len(), 64);
    assert!(g.expose().bytes().all(|b| b.is_ascii_hexdigit()));
    assert_ne!(Token::generate().unwrap().expose(), g.expose());
}

#[test]
fn constant_time_comparison_is_correct() {
    assert!(constant_time_eq(b"abc", b"abc"));
    assert!(!constant_time_eq(b"abc", b"abd"));
    assert!(!constant_time_eq(b"abc", b"ab"));
    assert!(!constant_time_eq(b"", b"a"));
    assert!(constant_time_eq(b"", b""));
}

// ---- endpoints ----

#[test]
fn workflows_lists_loaded_pipelines_with_schedule_state() {
    let s = state();
    let r = call(&s, &authed("GET", "/api/v1/workflows"));
    assert_eq!(r.status, 200);
    assert_eq!(
        r.body,
        "{\"workflows\":[{\"name\":\"adhoc\",\"project\":\"default\",\"tasks\":1,\"schedule\":null,\"timezone\":null,\"trigger\":null,\"paused\":false},{\"name\":\"etl\",\"project\":\"default\",\"tasks\":2,\"schedule\":\"0 * * * *\",\"timezone\":\"UTC\",\"trigger\":null,\"paused\":false}]}"
    );
}

#[test]
fn manual_runs_are_idempotent_by_key() {
    let s = state();
    let r = create_run(&s, "etl", Some("nightly-fix-1"));
    assert_eq!(r.status, 201, "{}", r.body);
    let id = field(&r.body, "run_id").unwrap();
    assert_eq!(
        field(&r.body, "run_key").as_deref(),
        Some("manual:nightly-fix-1")
    );
    assert_eq!(field(&r.body, "trigger").as_deref(), Some("manual"));
    assert_eq!(field(&r.body, "state").as_deref(), Some("queued"));
    let again = create_run(&s, "etl", Some("nightly-fix-1"));
    assert_eq!(again.status, 200);
    assert_eq!(field(&again.body, "run_id"), Some(id.clone()));
    let other = create_run(&s, "etl", None);
    assert_eq!(other.status, 201);
    assert_ne!(field(&other.body, "run_id"), Some(id));
    let bad = create_run(&s, "etl", Some("has space"));
    assert_eq!(
        (bad.status, error_code(&bad).as_str()),
        (400, "invalid_request")
    );
    let long = "k".repeat(200);
    let bad = create_run(&s, "etl", Some(&long));
    assert_eq!(bad.status, 400);
}

#[test]
fn reusing_a_key_after_the_pipeline_changed_is_a_conflict() {
    let s = state();
    assert_eq!(create_run(&s, "adhoc", Some("k1")).status, 201);
    let mut w = BTreeMap::new();
    w.insert(
        "adhoc".to_owned(),
        ADHOC.replace("[\"true\"]", "[\"false\"]"),
    );
    s.set_workflows(w);
    let r = create_run(&s, "adhoc", Some("k1"));
    assert_eq!((r.status, error_code(&r).as_str()), (409, "conflict"));
}

#[test]
fn an_invalid_loaded_pipeline_is_422() {
    let s = state();
    let mut w = BTreeMap::new();
    w.insert(
        "broken".to_owned(),
        "version: 1\nname: broken\ntasks:\n  a:\n    command: [x]\n    depends_on: [a]\n"
            .to_owned(),
    );
    s.set_workflows(w);
    let r = create_run(&s, "broken", None);
    assert_eq!(
        (r.status, error_code(&r).as_str()),
        (422, "invalid_pipeline")
    );
}

#[test]
fn runs_can_be_read_listed_and_canceled() {
    let s = state();
    let id = field(&create_run(&s, "etl", Some("a")).body, "run_id").unwrap();
    create_run(&s, "adhoc", Some("b"));
    let r = call(&s, &authed("GET", &format!("/api/v1/runs/{id}")));
    assert_eq!(r.status, 200);
    assert_eq!(field(&r.body, "workflow").as_deref(), Some("etl"));
    assert!(r.body.contains("\"cancel_requested\":false"));
    assert!(r.body.contains("\"started_at\":null"));
    assert!(
        r.body
            .contains(&format!("\"created_at\":\"{}\"", T0.to_rfc3339()))
    );

    let all = call(&s, &authed("GET", "/api/v1/runs"));
    assert_eq!(all.body.matches("\"run_id\"").count(), 2);
    let etl = call(&s, &authed("GET", "/api/v1/runs?workflow=etl&limit=5"));
    assert_eq!(etl.body.matches("\"run_id\"").count(), 1);
    let one = call(&s, &authed("GET", "/api/v1/runs?limit=1"));
    assert_eq!(one.body.matches("\"run_id\"").count(), 1);

    let tasks = call(&s, &authed("GET", &format!("/api/v1/runs/{id}/tasks")));
    assert_eq!(tasks.status, 200);
    assert!(tasks.body.contains("\"task_id\":\"extract\""));
    assert!(tasks.body.contains("\"task_id\":\"load\""));
    assert!(tasks.body.contains("\"attempt_history\":[]"));

    let c = call(&s, &authed("POST", &format!("/api/v1/runs/{id}/cancel")));
    assert_eq!(c.status, 202, "{}", c.body);
    assert!(c.body.contains("\"cancel_requested\":true"));
    s.with_store(|st| tick(st, T0).unwrap());
    let c = call(&s, &authed("POST", &format!("/api/v1/runs/{id}/cancel")));
    assert_eq!((c.status, error_code(&c).as_str()), (409, "conflict"));
}

#[test]
fn a_run_reports_why_its_cancel_was_requested() {
    let s = state();
    let id = field(&create_run(&s, "adhoc", Some("plain")).body, "run_id").unwrap();
    let r = call(&s, &authed("GET", &format!("/api/v1/runs/{id}")));
    assert!(r.body.contains("\"cancel_reason\":null"), "{}", r.body);
    let list = call(&s, &authed("GET", "/api/v1/runs"));
    assert!(!list.body.contains("cancel_reason"), "{}", list.body);

    // An operator cancel answers, and reads back, as a request.
    let asked = field(&create_run(&s, "adhoc", Some("asked")).body, "run_id").unwrap();
    let c = call(&s, &authed("POST", &format!("/api/v1/runs/{asked}/cancel")));
    assert_eq!(c.status, 202, "{}", c.body);
    assert!(
        c.body.contains("\"cancel_reason\":\"request\""),
        "{}",
        c.body
    );
    let r = call(&s, &authed("GET", &format!("/api/v1/runs/{asked}")));
    assert!(
        r.body.contains("\"cancel_reason\":\"request\""),
        "{}",
        r.body
    );

    // A fired run timeout reads as a timeout, not a request.
    s.with_store(|st| {
        tick(st, T0).unwrap();
        assert!(
            st.request_timeout(&id, T0, "run timeout 1s exceeded")
                .unwrap()
        );
    });
    let r = call(&s, &authed("GET", &format!("/api/v1/runs/{id}")));
    assert!(r.body.contains("\"cancel_requested\":true"), "{}", r.body);
    assert!(
        r.body.contains("\"cancel_reason\":\"timeout\""),
        "{}",
        r.body
    );
}

#[test]
fn pause_and_resume_scheduled_workflows() {
    let s = state();
    let r = call(&s, &authed("POST", "/api/v1/workflows/etl/pause"));
    assert_eq!(r.status, 200);
    assert!(r.body.contains("\"paused\":true") && r.body.contains("\"changed\":true"));
    let r = call(&s, &authed("POST", "/api/v1/workflows/etl/pause"));
    assert!(r.body.contains("\"changed\":false"));
    assert!(s.with_store(|st| st.schedule("etl").unwrap().unwrap().paused));
    let r = call(&s, &authed("POST", "/api/v1/workflows/etl/resume"));
    assert_eq!(r.status, 200);
    assert!(r.body.contains("\"paused\":false") && r.body.contains("\"changed\":true"));
    assert!(r.body.contains("\"missed\":"));
    assert!(!s.with_store(|st| st.schedule("etl").unwrap().unwrap().paused));
}

/// A run of `adhoc` whose task lost an attempt and waits for review.
fn review_run(s: &ApiState) -> (String, i64) {
    let id = field(&create_run(s, "adhoc", Some("rv")).body, "run_id").unwrap();
    s.with_store(|st| {
        tick(st, T0).unwrap();
        let c = st
            .claim(&id, "only", "w1", UnixMillis(T0.0 + 30_000), T0)
            .unwrap();
        st.append_log(c.attempt_id, LogStream::Stdout, b"line one\n", T0)
            .unwrap();
        st.append_log(c.attempt_id, LogStream::Stderr, b"bad \xff byte\n", T0)
            .unwrap();
        st.append_log(c.attempt_id, LogStream::Stdout, b"line \"three\"\n", T0)
            .unwrap();
        record_result(
            st,
            c.attempt_id,
            c.fence,
            &AttemptEnd::Unknown("lost".into()),
            T0,
        )
        .unwrap();
        tick(st, T0).unwrap();
        (id.clone(), c.attempt_id)
    })
}

#[test]
fn operator_decisions_on_review_tasks() {
    let s = state();
    let (id, _) = review_run(&s);
    // max_attempts is 1, so retry is refused.
    let r = call(
        &s,
        &authed("POST", &format!("/api/v1/runs/{id}/tasks/only/retry")),
    );
    assert_eq!((r.status, error_code(&r).as_str()), (409, "conflict"));
    assert!(r.body.contains("attempt"), "{}", r.body);
    let r = call(
        &s,
        &authed(
            "POST",
            &format!("/api/v1/runs/{id}/tasks/only/mark-succeeded"),
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(field(&r.body, "state").as_deref(), Some("succeeded"));
    assert_eq!(
        s.with_store(|st| st.task(&id, "only").unwrap().unwrap().state),
        TaskState::Succeeded
    );
    let r = call(
        &s,
        &authed("POST", &format!("/api/v1/runs/{id}/tasks/only/mark-failed")),
    );
    assert_eq!(r.status, 409);
    let r = call(
        &s,
        &authed("POST", &format!("/api/v1/runs/{id}/tasks/nope/mark-failed")),
    );
    assert_eq!(r.status, 404);
}

#[test]
fn logs_page_by_sequence_and_escape_text() {
    let s = state();
    let (_, attempt) = review_run(&s);
    let r = call(
        &s,
        &authed("GET", &format!("/api/v1/attempts/{attempt}/logs")),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(r.body.contains(&format!("\"attempt_id\":{attempt}")));
    assert!(r.body.contains("{\"seq\":0,\"stream\":\"stdout\""));
    assert!(r.body.contains("\"text\":\"line one\\n\""));
    assert!(r.body.contains("\"text\":\"bad \u{fffd} byte\\n\""));
    assert!(r.body.contains("\"text\":\"line \\\"three\\\"\\n\""));
    assert!(r.body.ends_with("\"next\":2}"));
    let r = call(
        &s,
        &authed(
            "GET",
            &format!("/api/v1/attempts/{attempt}/logs?after=0&limit=1"),
        ),
    );
    assert_eq!(r.body.matches("\"seq\"").count(), 1);
    assert!(r.body.contains("{\"seq\":1,"));
    assert!(r.body.ends_with("\"next\":1}"));
    let r = call(
        &s,
        &authed("GET", &format!("/api/v1/attempts/{attempt}/logs?after=2")),
    );
    assert!(r.body.contains("\"chunks\":[]"));
    assert!(r.body.ends_with("\"next\":null}"));
}

// ---- A3: binding ----

#[test]
fn loopback_addresses_are_allowed_by_default_and_others_refused() {
    for a in ["127.0.0.1:8080", "127.1.2.3:0", "[::1]:8080"] {
        let addr: SocketAddr = a.parse().unwrap();
        assert!(check_bind(addr, false).is_ok(), "{a}");
    }
    for a in [
        "0.0.0.0:8080",
        "192.168.1.10:8080",
        "10.0.0.1:1",
        "[::]:8080",
        "[fe80::1]:80",
        "[::ffff:127.0.0.1]:80",
    ] {
        let addr: SocketAddr = a.parse().unwrap();
        match check_bind(addr, false) {
            Err(BindError::NotLoopback(got)) => assert_eq!(got, addr),
            other => panic!("{a}: expected refusal, got {other:?}"),
        }
        assert!(check_bind(addr, true).is_ok(), "{a} with allow_remote");
    }
}

// ---- the real server ----

fn start_server() -> (SocketAddr, Arc<AtomicBool>, std::thread::JoinHandle<()>) {
    let s = Arc::new(state());
    let server = Server::bind("127.0.0.1:0".parse().unwrap(), false, s).unwrap();
    let addr = server.local_addr();
    let stop = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&stop);
    let handle = std::thread::spawn(move || server.run(&flag));
    (addr, stop, handle)
}

fn raw(addr: SocketAddr, bytes: &[u8]) -> String {
    let mut c = TcpStream::connect(addr).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    let _ = c.write_all(bytes);
    let mut out = Vec::new();
    let _ = c.read_to_end(&mut out);
    String::from_utf8_lossy(&out).into_owned()
}

#[test]
fn the_server_refuses_a_public_bind_without_allow_remote() {
    let s = Arc::new(state());
    match Server::bind("0.0.0.0:0".parse().unwrap(), false, s) {
        Err(e) => assert!(e.to_string().contains("loopback"), "{e}"),
        Ok(_) => panic!("public bind accepted"),
    }
}

#[test]
fn the_server_answers_over_tcp_and_enforces_limits() {
    let (addr, stop, handle) = start_server();
    let ok = raw(addr, b"GET /api/v1/health/live HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(ok.starts_with("HTTP/1.1 200 OK\r\n"), "{ok}");
    assert!(ok.contains("Connection: close\r\n"));
    assert!(ok.contains("Content-Length: 15\r\n"));
    assert!(ok.ends_with("\r\n\r\n{\"status\":\"ok\"}"));

    let auth = raw(
        addr,
        format!("POST /api/v1/workflows/etl/runs HTTP/1.1\r\nAuthorization: Bearer {TOKEN}\r\nContent-Length: 0\r\n\r\n").as_bytes(),
    );
    assert!(auth.starts_with("HTTP/1.1 201 Created\r\n"), "{auth}");
    let noauth = raw(
        addr,
        b"POST /api/v1/workflows/etl/runs HTTP/1.1\r\nContent-Length: 0\r\n\r\n",
    );
    assert!(
        noauth.starts_with("HTTP/1.1 401 Unauthorized\r\n"),
        "{noauth}"
    );

    let big_head = format!(
        "GET /api/v1/health/live HTTP/1.1\r\nX-Big: {}\r\n\r\n",
        "a".repeat(20_000)
    );
    assert!(raw(addr, big_head.as_bytes()).starts_with("HTTP/1.1 413 "));
    let big_body = format!(
        "POST /api/v1/runs/x/cancel HTTP/1.1\r\nAuthorization: Bearer {TOKEN}\r\nContent-Length: {}\r\n\r\n",
        2 * 1024 * 1024
    );
    assert!(raw(addr, big_body.as_bytes()).starts_with("HTTP/1.1 413 "));
    let chunked = raw(
        addr,
        b"POST /api/v1/runs/x/cancel HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
    );
    assert!(chunked.starts_with("HTTP/1.1 400 "), "{chunked}");
    let garbage = raw(addr, b"HELLO\r\n\r\n");
    assert!(garbage.starts_with("HTTP/1.1 400 "), "{garbage}");

    stop.store(true, Ordering::SeqCst);
    handle.join().unwrap();
    assert!(
        TcpStream::connect(addr).is_err() || {
            // The listener may linger briefly on some systems; a request must not be served.
            raw(addr, b"GET /api/v1/health/live HTTP/1.1\r\n\r\n").is_empty()
        }
    );
}

#[test]
fn request_parsing_reads_method_target_headers_and_discards_the_body() {
    let mut input: &[u8] =
        b"POST /api/v1/runs/a/cancel?x=1 HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\nX-Two:  spaced value \r\n\r\nhelloEXTRA";
    let r = parse_request(&mut input).unwrap();
    assert_eq!(r.method, "POST");
    assert_eq!(r.target, "/api/v1/runs/a/cancel?x=1");
    assert!(
        r.headers
            .iter()
            .any(|(k, v)| k == "X-Two" && v == "spaced value")
    );
    assert_eq!(input, b"EXTRA", "exactly the body was consumed");
    for bad in [
        &b"GET /x HTTP/1.0\r\n\r\n"[..],
        b"GET x HTTP/1.1\r\n\r\n",
        b"GET /x HTTP/1.1\r\nNoColon\r\n\r\n",
        b"GET /x HTTP/1.1\r\nContent-Length: abc\r\n\r\n",
        b"GET /x HTTP/1.1\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\nab",
        b"GET /x HTTP/1.1\r\n",
    ] {
        let mut b = bad;
        assert!(
            parse_request(&mut b).is_err(),
            "{}",
            String::from_utf8_lossy(bad)
        );
    }
}
