//! RF-112 part 2, slice 3: hook rows are split from task rows in
//! `GET /runs/{id}/tasks` and in the export record.
//! See specs/RF-112-trigger-rules.md, docs/adr/ADR-032-pipeline-hooks.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;

use rustflow_api::{ApiState, Request, Response, Token, handle, run_export_json};
use rustflow_core::UnixMillis;
use rustflow_scheduler::{AttemptEnd, record_result, tick};
use rustflow_storage::Store;

const T0: UnixMillis = UnixMillis(1_766_000_000_000);
const TOKEN: &str = "0123456789abcdef0123456789abcdef-rf112";
const HOOKED: &str = "version: 1\nname: hooked\ntasks:\n  export:\n    command: [\"export\"]\non_success:\n  command: [\"notify\", \"ok\"]\non_finish:\n  command: [\"audit\"]\n";
const PLAIN: &str = "version: 1\nname: plain\ntasks:\n  export:\n    command: [\"export\"]\n";

fn state() -> ApiState {
    let state = ApiState::new(Store::open_for_tests().unwrap(), Token::new(TOKEN).unwrap());
    let mut w = BTreeMap::new();
    w.insert("hooked".to_owned(), HOOKED.to_owned());
    w.insert("plain".to_owned(), PLAIN.to_owned());
    state.set_workflows(w);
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

/// The JSON array stored under `"<name>":[` in `body`, brackets included.
fn array_at(body: &str, name: &str) -> String {
    let key = format!("\"{name}\":[");
    let start = body
        .find(&key)
        .unwrap_or_else(|| panic!("no {name} in {body}"))
        + key.len()
        - 1;
    let mut depth = 0usize;
    for (i, c) in body[start..].char_indices() {
        match c {
            '[' => depth += 1,
            ']' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return body[start..=start + i].to_owned();
                }
            }
            _ => {}
        }
    }
    panic!("unclosed {name} in {body}");
}

fn count(haystack: &str, needle: &str) -> usize {
    haystack.matches(needle).count()
}

/// Create a run of `workflow` and let its one task succeed at `T0`, so the
/// hooks it declares are recorded.
fn finished_run(s: &ApiState, workflow: &str) -> String {
    let r = call(
        s,
        &req("POST", &format!("/api/v1/workflows/{workflow}/runs")),
    );
    assert_eq!(r.status, 201, "{}", r.body);
    let id = field(&r.body, "run_id").unwrap();
    s.with_store(|st| {
        tick(st, T0).unwrap();
        let c = st
            .claim(&id, "export", "w1", UnixMillis(T0.0 + 60_000), T0)
            .unwrap();
        record_result(st, c.attempt_id, c.fence, &AttemptEnd::Exited(0), T0).unwrap();
        tick(st, T0).unwrap();
    });
    id
}

#[test]
fn run_tasks_list_hooks_apart_from_tasks() {
    let s = state();
    let id = finished_run(&s, "hooked");
    let r = call(&s, &req("GET", &format!("/api/v1/runs/{id}/tasks")));
    assert_eq!(r.status, 200, "{}", r.body);
    let tasks = array_at(&r.body, "tasks");
    let hooks = array_at(&r.body, "hooks");
    assert_eq!(count(&tasks, "\"task_id\":"), 1, "{tasks}");
    assert!(tasks.contains("\"task_id\":\"export\""), "{tasks}");
    assert_eq!(count(&hooks, "\"task_id\":"), 2, "{hooks}");
    assert!(hooks.contains("\"task_id\":\"@on_success\""), "{hooks}");
    assert!(hooks.contains("\"task_id\":\"@on_finish\""), "{hooks}");
    assert_eq!(count(&hooks, "\"attempt_history\":"), 2, "{hooks}");
    assert!(
        hooks.find("@on_finish") < hooks.find("@on_success"),
        "hooks in task ID order: {hooks}"
    );
}

#[test]
fn run_without_hooks_has_an_empty_hooks_list() {
    let s = state();
    let id = finished_run(&s, "plain");
    let r = call(&s, &req("GET", &format!("/api/v1/runs/{id}/tasks")));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(array_at(&r.body, "hooks"), "[]", "{}", r.body);
    assert_eq!(count(&array_at(&r.body, "tasks"), "\"task_id\":"), 1);
}

#[test]
fn export_record_splits_hooks_from_tasks() {
    let s = state();
    let id = finished_run(&s, "hooked");
    let json = s.with_store(|st| run_export_json(st, &id).unwrap().unwrap());
    let tasks = array_at(&json, "tasks");
    let hooks = array_at(&json, "hooks");
    assert_eq!(count(&tasks, "\"task_id\":"), 1, "{tasks}");
    assert!(!tasks.contains("@on_"), "{tasks}");
    assert_eq!(count(&hooks, "\"task_id\":"), 2, "{hooks}");
    assert!(hooks.contains("\"task_id\":\"@on_success\""), "{hooks}");
    assert!(hooks.contains("\"task_id\":\"@on_finish\""), "{hooks}");
}
