//! RF-121: datasets and dataset triggers over the API.
//! See specs/RF-121-dataset-triggers.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;

use rustflow_api::{ApiState, Request, Response, Token, handle};
use rustflow_core::UnixMillis;
use rustflow_scheduler::{AttemptEnd, record_result, register_dataset_trigger, tick};
use rustflow_storage::Store;

const T0: UnixMillis = UnixMillis(1_766_000_000_000);
const TOKEN: &str = "0123456789abcdef0123456789abcdef-test";
const LOAD: &str = "version: 1\nname: load\ntasks:\n  w:\n    command: [\"true\"]\n    produces: [warehouse/orders]\n";
const REPORT: &str = "version: 1\nname: report\ntrigger: { datasets: [warehouse/orders, other], mode: all }\ntasks:\n  b:\n    command: [\"true\"]\n";

fn state() -> ApiState {
    let state = ApiState::new(Store::open_in_memory().unwrap(), Token::new(TOKEN).unwrap());
    let mut w = BTreeMap::new();
    w.insert("load".to_owned(), LOAD.to_owned());
    w.insert("report".to_owned(), REPORT.to_owned());
    state.set_workflows(w);
    state.with_store(|st| register_dataset_trigger(st, REPORT, T0).unwrap());
    state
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

fn field(body: &str, name: &str) -> Option<String> {
    let key = format!("\"{name}\":\"");
    let start = body.find(&key)? + key.len();
    let end = body[start..].find('"')? + start;
    Some(body[start..end].to_owned())
}

#[test]
fn datasets_and_triggers_are_listed() {
    let s = state();
    let r = call(&s, &req("GET", "/api/v1/datasets"));
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(r.body.starts_with(r#"{"datasets":[],"triggers":[{"workflow":"report","datasets":["warehouse/orders","other"],"mode":"all","paused":false,"cursor":0,"updated":[]}]}"#), "{}", r.body);

    let r = call(&s, &req("POST", "/api/v1/workflows/load/runs"));
    assert_eq!(r.status, 201, "{}", r.body);
    let id = field(&r.body, "run_id").unwrap();
    s.with_store(|st| {
        tick(st, T0).unwrap();
        let c = st
            .claim(&id, "w", "w1", UnixMillis(T0.0 + 60_000), T0)
            .unwrap();
        record_result(st, c.attempt_id, c.fence, &AttemptEnd::Exited(0), T0).unwrap();
    });
    let r = call(&s, &req("GET", "/api/v1/datasets"));
    assert!(
        r.body.contains(&format!(
            r#"{{"name":"warehouse/orders","events":1,"last":{{"event_id":1,"workflow":"load","run_id":"{id}","task_id":"w","at":"#
        )),
        "{}",
        r.body
    );
    assert!(
        r.body.contains(r#""updated":["warehouse/orders"]"#),
        "{}",
        r.body
    );
    assert_eq!(
        call(&s, &req("GET", "/api/v1/datasets?x=1")).status,
        400,
        "no query"
    );
    assert_eq!(call(&s, &req("POST", "/api/v1/datasets")).status, 405);
}

#[test]
fn a_workflow_shows_its_trigger_and_can_be_paused_without_a_schedule() {
    let s = state();
    let r = call(&s, &req("GET", "/api/v1/workflows/report"));
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(
        r.body.contains(
            r#""trigger":{"datasets":["warehouse/orders","other"],"mode":"all"},"paused":false"#
        ),
        "{}",
        r.body
    );
    let r = call(&s, &req("GET", "/api/v1/workflows/load"));
    assert!(r.body.contains(r#""trigger":null"#), "{}", r.body);

    let r = call(&s, &req("POST", "/api/v1/workflows/report/pause"));
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(
        r.body.contains(r#""paused":true,"changed":true"#),
        "{}",
        r.body
    );
    let r = call(&s, &req("GET", "/api/v1/workflows/report"));
    assert!(r.body.contains(r#""paused":true"#), "{}", r.body);
    let r = call(&s, &req("POST", "/api/v1/workflows/report/resume"));
    assert!(
        r.body.contains(r#""paused":false,"changed":true"#),
        "{}",
        r.body
    );
    // A pipeline with neither a schedule nor a trigger cannot be paused.
    assert_eq!(
        call(&s, &req("POST", "/api/v1/workflows/load/pause")).status,
        404
    );
}
