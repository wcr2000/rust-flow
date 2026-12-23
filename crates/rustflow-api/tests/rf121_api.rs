//! RF-121: datasets and dataset triggers over the API.
//! See specs/RF-121-dataset-triggers.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;

use rustflow_api::{ApiState, Request, Response, Token, handle, run_export_json};
use rustflow_core::UnixMillis;
use rustflow_scheduler::{
    AttemptEnd, evaluate_datasets, record_result, register_dataset_trigger, tick,
};
use rustflow_storage::Store;

const T0: UnixMillis = UnixMillis(1_766_000_000_000);
const TOKEN: &str = "0123456789abcdef0123456789abcdef-test";
const LOAD: &str = "version: 1\nname: load\ntasks:\n  w:\n    command: [\"true\"]\n    produces: [warehouse/orders]\n";
const REPORT: &str = "version: 1\nname: report\ntrigger: { datasets: [warehouse/orders, other], mode: all }\ntasks:\n  b:\n    command: [\"true\"]\n";

fn state() -> ApiState {
    let state = ApiState::new(Store::open_for_tests().unwrap(), Token::new(TOKEN).unwrap());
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

#[test]
fn pause_covers_both_a_schedule_and_a_trigger() {
    let both = "version: 1\nname: both\nschedule: '0 * * * *'\ntrigger: { datasets: [x] }\ntasks:\n  t:\n    command: [\"true\"]\n";
    let s = state();
    let mut w = BTreeMap::new();
    w.insert("both".to_owned(), both.to_owned());
    s.set_workflows(w);
    s.with_store(|st| {
        rustflow_scheduler::register_schedule(st, both, T0).unwrap();
        register_dataset_trigger(st, both, T0).unwrap();
    });
    let r = call(&s, &req("POST", "/api/v1/workflows/both/pause"));
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(r.body.contains(r#""changed":true"#), "{}", r.body);
    s.with_store(|st| {
        assert!(st.schedule("both").unwrap().unwrap().paused);
        assert!(st.consumer("both").unwrap().unwrap().paused);
        // Only the trigger is resumed by hand; pausing again changes it.
        rustflow_scheduler::resume_dataset_trigger(st, "both", T0).unwrap();
    });
    let r = call(&s, &req("POST", "/api/v1/workflows/both/pause"));
    assert!(r.body.contains(r#""changed":true"#), "{}", r.body);
    let r = call(&s, &req("POST", "/api/v1/workflows/both/pause"));
    assert!(r.body.contains(r#""changed":false"#), "{}", r.body);
    let r = call(&s, &req("POST", "/api/v1/workflows/both/resume"));
    assert!(
        r.body.contains(r#""paused":false,"changed":true"#),
        "{}",
        r.body
    );
    s.with_store(|st| {
        assert!(!st.schedule("both").unwrap().unwrap().paused);
        assert!(!st.consumer("both").unwrap().unwrap().paused);
    });
}

fn post_event(token: &str, body: &str) -> Request {
    Request {
        method: "POST".to_owned(),
        target: "/api/v1/datasets/events".to_owned(),
        headers: vec![("Authorization".to_owned(), format!("Bearer {token}"))],
        body: body.as_bytes().to_vec(),
    }
}

#[test]
fn an_external_dataset_event_is_recorded_and_listed_without_a_producer() {
    let s = state();
    let r = call(&s, &post_event(TOKEN, r#"{"dataset":"warehouse/orders"}"#));
    assert_eq!(r.status, 201, "{}", r.body);
    assert!(
        r.body.starts_with(
            r#"{"event_id":1,"dataset":"warehouse/orders","workflow":null,"run_id":null,"task_id":null,"at":""#,
        ),
        "{}",
        r.body
    );
    let r = call(&s, &req("GET", "/api/v1/datasets"));
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(
        r.body.contains(
            r#"{"name":"warehouse/orders","events":1,"last":{"event_id":1,"workflow":null,"run_id":null,"task_id":null,"at":""#,
        ),
        "{}",
        r.body
    );
    assert!(
        r.body.contains(r#""updated":["warehouse/orders"]"#),
        "{}",
        r.body
    );

    let r = call(&s, &post_event(TOKEN, r#"{"dataset":"warehouse/orders"}"#));
    assert_eq!(r.status, 201, "{}", r.body);
    assert!(r.body.starts_with(r#"{"event_id":2,"#), "{}", r.body);
    let r = call(&s, &req("GET", "/api/v1/datasets"));
    assert!(
        r.body
            .contains(r#"{"name":"warehouse/orders","events":2,"last":{"event_id":2,"#),
        "{}",
        r.body
    );
}

#[test]
fn external_dataset_event_bodies_and_roles_are_checked() {
    let s = state();
    for body in [
        "",
        "not json",
        "[]",
        "{}",
        r#"{"dataset":7}"#,
        r#"{"dataset":"bad name"}"#,
        r#"{"dataset":"ok","extra":1}"#,
    ] {
        let r = call(&s, &post_event(TOKEN, body));
        assert_eq!(r.status, 400, "{body}: {}", r.body);
        assert!(r.body.contains("invalid_request"), "{body}: {}", r.body);
    }
    let r = call(&s, &req("GET", "/api/v1/datasets"));
    assert!(
        r.body.starts_with(r#"{"datasets":[]"#),
        "nothing was recorded: {}",
        r.body
    );

    let r = call(&s, &req("GET", "/api/v1/datasets/events"));
    assert_eq!(r.status, 405, "{}", r.body);
    assert!(
        r.headers.contains(&("Allow".to_owned(), "POST".to_owned())),
        "{:?}",
        r.headers
    );

    let viewer = {
        let r = call(
            &s,
            &Request {
                method: "POST".to_owned(),
                target: "/api/v1/tokens".to_owned(),
                headers: vec![("Authorization".to_owned(), format!("Bearer {TOKEN}"))],
                body: br#"{"name":"read-only","role":"viewer"}"#.to_vec(),
            },
        );
        assert_eq!(r.status, 201, "{}", r.body);
        field(&r.body, "token").unwrap()
    };
    let r = call(
        &s,
        &post_event(&viewer, r#"{"dataset":"warehouse/orders"}"#),
    );
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(r.body.contains("forbidden"), "{}", r.body);

    let operator = {
        let r = call(
            &s,
            &Request {
                method: "POST".to_owned(),
                target: "/api/v1/tokens".to_owned(),
                headers: vec![("Authorization".to_owned(), format!("Bearer {TOKEN}"))],
                body: br#"{"name":"ops","role":"operator"}"#.to_vec(),
            },
        );
        assert_eq!(r.status, 201, "{}", r.body);
        field(&r.body, "token").unwrap()
    };
    let r = call(
        &s,
        &post_event(&operator, r#"{"dataset":"warehouse/orders"}"#),
    );
    assert_eq!(r.status, 201, "{}", r.body);
    let r = call(&s, &req("GET", "/api/v1/datasets"));
    assert!(
        r.body
            .contains(r#"{"name":"warehouse/orders","events":1,"last":{"event_id":1,"#),
        "only the operator's event was recorded: {}",
        r.body
    );
}

#[test]
fn run_detail_and_export_list_the_dataset_events_that_started_the_run() {
    let s = state();
    s.with_store(|st| {
        st.record_external_dataset_event("warehouse/orders", T0)
            .unwrap();
        st.record_external_dataset_event("other", UnixMillis(T0.0 + 1_000))
            .unwrap();
    });
    let created = s.with_store(|st| evaluate_datasets(st, T0).unwrap());
    assert_eq!(created.created.len(), 1, "{created:?}");
    assert_eq!(created.created[0].through_event, 2);
    let id = created.created[0].run_id.clone();

    let r = call(&s, &req("GET", &format!("/api/v1/runs/{id}")));
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(
        r.body
            .contains(r#""dataset_events":[{"event_id":1,"dataset":"warehouse/orders","at":""#),
        "{}",
        r.body
    );
    assert!(
        r.body.contains(r#""event_id":2,"dataset":"other","at":""#),
        "{}",
        r.body
    );
    let exported = s
        .with_store(|st| run_export_json(st, &id).unwrap())
        .unwrap();
    assert!(
        exported.contains(r#""dataset_events":[{"event_id":1,"dataset":"warehouse/orders","at":""#),
        "{exported}"
    );

    // A manual run of the same pipeline is started by no dataset event.
    let r = call(&s, &req("POST", "/api/v1/workflows/report/runs"));
    assert_eq!(r.status, 201, "{}", r.body);
    let manual = field(&r.body, "run_id").unwrap();
    let r = call(&s, &req("GET", &format!("/api/v1/runs/{manual}")));
    assert!(r.body.contains(r#""dataset_events":[]"#), "{}", r.body);
}
