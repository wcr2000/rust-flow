//! RF-111/RF-119: run parameters and task outputs over the API.
//! See specs/RF-111-outputs-and-params.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;

use rustflow_api::{ApiState, Request, Response, Token, handle};
use rustflow_core::UnixMillis;
use rustflow_scheduler::{AttemptEnd, record_result_with_output, tick};
use rustflow_storage::Store;

const T0: UnixMillis = UnixMillis(1_766_000_000_000);
const TOKEN: &str = "0123456789abcdef0123456789abcdef-test";
const P: &str = "version: 1\nname: p\nparams:\n  n: { type: integer, default: 1, max: 5 }\ntasks:\n  t:\n    command: [\"true\"]\n";

fn state() -> ApiState {
    let state = ApiState::new(Store::open_in_memory().unwrap(), Token::new(TOKEN).unwrap());
    let mut w = BTreeMap::new();
    w.insert("p".to_owned(), P.to_owned());
    state.set_workflows(w);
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
    handle(s, r, T0)
}

fn field(body: &str, name: &str) -> Option<String> {
    let key = format!("\"{name}\":\"");
    let start = body.find(&key)? + key.len();
    let end = body[start..].find('"')? + start;
    Some(body[start..end].to_owned())
}

#[test]
fn a_run_can_be_started_with_parameters() {
    let s = state();
    let r = call(
        &s,
        &req("POST", "/api/v1/workflows/p/runs", r#"{"params":{"n":3}}"#),
    );
    assert_eq!(r.status, 201, "{}", r.body);
    assert!(r.body.contains(r#""params":{"n":3}"#), "{}", r.body);
    let id = field(&r.body, "run_id").unwrap();
    let r = call(&s, &req("GET", &format!("/api/v1/runs/{id}"), ""));
    assert!(r.body.contains(r#""params":{"n":3}"#), "{}", r.body);

    // Without a body, and with the defaults, params is null.
    for body in [
        "",
        "  ",
        r#"{"params":{"n":1}}"#,
        r#"{}"#,
        r#"{"params":null}"#,
        r#"{"params":{"n":1.0}}"#,
    ] {
        let r = call(&s, &req("POST", "/api/v1/workflows/p/runs", body));
        assert_eq!(r.status, 201, "{body}: {}", r.body);
        assert!(r.body.contains(r#""params":null"#), "{body}: {}", r.body);
    }
}

#[test]
fn bad_parameters_and_bodies_are_refused() {
    let s = state();
    for (body, status) in [
        (r#"{"params":{"n":9}}"#, 422),
        (r#"{"params":{"n":"3"}}"#, 422),
        (r#"{"params":{"zz":1}}"#, 422),
        (r#"{"params":[]}"#, 422),
        (r#"{"other":1}"#, 400),
        (r#"[1]"#, 400),
        ("not json", 400),
    ] {
        let r = call(&s, &req("POST", "/api/v1/workflows/p/runs", body));
        assert_eq!(r.status, status, "{body}: {}", r.body);
    }
}

#[test]
fn the_output_endpoint_returns_the_stored_value() {
    let s = state();
    let r = call(&s, &req("POST", "/api/v1/workflows/p/runs", ""));
    let id = field(&r.body, "run_id").unwrap();
    let path = format!("/api/v1/runs/{id}/tasks/t/output");
    let r = call(&s, &req("GET", &path, ""));
    assert_eq!(r.status, 200);
    assert!(r.body.contains(r#""value":null"#), "{}", r.body);

    s.with_store(|st| {
        tick(st, T0).unwrap();
        let lease = UnixMillis(T0.0 + 60_000);
        let c = st.claim(&id, "t", "w", lease, T0).unwrap();
        record_result_with_output(
            st,
            c.attempt_id,
            c.fence,
            &AttemptEnd::Exited(0),
            Some(r#"{"rows":12}"#),
            T0,
        )
        .unwrap();
    });
    let r = call(&s, &req("GET", &path, ""));
    assert_eq!(r.status, 200);
    assert!(r.body.contains(r#""value":{"rows":12}"#), "{}", r.body);
    assert!(r.body.contains(r#""attempt_id":"#), "{}", r.body);

    assert_eq!(
        call(
            &s,
            &req("GET", &format!("/api/v1/runs/{id}/tasks/zz/output"), "")
        )
        .status,
        404
    );
    assert_eq!(
        call(&s, &req("GET", "/api/v1/runs/nope/tasks/t/output", "")).status,
        404
    );
}

#[test]
fn mapped_copy_ids_are_accepted_in_task_paths() {
    let s = state();
    let r = call(&s, &req("POST", "/api/v1/workflows/p/runs", ""));
    let id = field(&r.body, "run_id").unwrap();
    // No such copy: a 404, not a 400 for the brackets.
    let r = call(
        &s,
        &req("GET", &format!("/api/v1/runs/{id}/tasks/t[0]/output"), ""),
    );
    assert_eq!(r.status, 404, "{}", r.body);
    let r = call(
        &s,
        &req("GET", &format!("/api/v1/runs/{id}/tasks/t<0>/output"), ""),
    );
    assert_eq!(r.status, 400, "{}", r.body);
}
