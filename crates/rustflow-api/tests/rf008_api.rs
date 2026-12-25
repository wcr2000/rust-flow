//! RF-008: dashboard assets and the graph endpoints.
//! See specs/RF-008-logs-and-dashboard.md, sections HTTP API additions and
//! Dashboard.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;

use rustflow_api::{ApiState, Request, Response, Token, handle};
use rustflow_core::UnixMillis;
use rustflow_storage::Store;

const T0: UnixMillis = UnixMillis(1_766_000_000_000);
const TOKEN: &str = "0123456789abcdef0123456789abcdef-test";

const ETL: &str = "version: 1\nname: etl\nschedule: \"0 * * * *\"\ntasks:\n  extract:\n    command: [\"true\"]\n  load:\n    command: [\"true\"]\n    depends_on: [extract, check]\n  check:\n    command: [\"true\"]\n    depends_on: [extract]\n";

const ASSETS: [(&str, &str); 5] = [
    ("/ui", "text/html; charset=utf-8"),
    ("/ui/", "text/html; charset=utf-8"),
    ("/ui/app.mjs", "text/javascript; charset=utf-8"),
    ("/ui/logic.mjs", "text/javascript; charset=utf-8"),
    ("/ui/app.css", "text/css; charset=utf-8"),
];

fn state() -> ApiState {
    let mut store = Store::open_for_tests().unwrap();
    rustflow_scheduler::register_schedule(&mut store, ETL, T0).unwrap();
    let state = ApiState::new(store, Token::new(TOKEN).unwrap());
    let mut w = BTreeMap::new();
    w.insert("etl".to_owned(), ETL.to_owned());
    state.set_workflows(w);
    state
}

fn req(method: &str, target: &str, auth: bool) -> Request {
    let mut headers = Vec::new();
    if auth {
        headers.push(("Authorization".to_owned(), format!("Bearer {TOKEN}")));
    }
    Request {
        method: method.to_owned(),
        target: target.to_owned(),
        headers,
        body: Vec::new(),
    }
}

fn header<'a>(r: &'a Response, name: &str) -> Option<&'a str> {
    r.headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

#[test]
fn dashboard_assets_are_served_without_a_token_with_strict_headers() {
    let s = state();
    for (path, content_type) in ASSETS {
        let r = handle(&s, &req("GET", path, false), T0);
        assert_eq!(r.status, 200, "{path}");
        assert_eq!(header(&r, "Content-Type"), Some(content_type), "{path}");
        assert!(!r.body.is_empty());
        assert_eq!(
            header(&r, "Content-Security-Policy"),
            Some(
                "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
            ),
            "{path}"
        );
        assert_eq!(header(&r, "X-Content-Type-Options"), Some("nosniff"));
        assert_eq!(header(&r, "X-Frame-Options"), Some("DENY"));
        assert_eq!(header(&r, "Referrer-Policy"), Some("no-referrer"));
        assert_eq!(header(&r, "Cache-Control"), Some("no-store"));
    }
}

#[test]
fn other_methods_on_assets_are_405_and_other_paths_keep_rf007_rules() {
    let s = state();
    let r = handle(&s, &req("POST", "/ui/", false), T0);
    assert_eq!(r.status, 405);
    assert_eq!(header(&r, "Allow"), Some("GET"));
    // Not an asset: still needs the token, then 404.
    assert_eq!(
        handle(&s, &req("GET", "/ui/other.js", false), T0).status,
        401
    );
    assert_eq!(
        handle(&s, &req("GET", "/ui/other.js", true), T0).status,
        404
    );
    assert_eq!(handle(&s, &req("GET", "/", true), T0).status, 404);
}

#[test]
fn the_page_is_original_and_loads_only_its_own_files() {
    let s = state();
    for (path, _) in ASSETS {
        let body = handle(&s, &req("GET", path, false), T0).body;
        let lower = body.to_ascii_lowercase();
        assert!(!lower.contains("airflow"), "{path} mentions Airflow");
        // The SVG namespace is an identifier, not a resource that is loaded.
        let lower = lower.replace("http://www.w3.org/2000/svg", "");
        assert!(!lower.contains("http://"), "{path} loads a remote resource");
        assert!(
            !lower.contains("https://"),
            "{path} loads a remote resource"
        );
        assert!(!lower.contains("innerhtml"), "{path} inserts HTML");
        assert!(!lower.contains("eval("), "{path} evaluates code");
    }
    let page = handle(&s, &req("GET", "/ui/", false), T0).body;
    assert!(page.starts_with("<!doctype html>"));
    assert!(page.contains("<html lang=\"en\">"));
    assert!(page.contains("<title>RustFlow</title>"));
    assert!(page.contains("<script type=\"module\" src=\"/ui/app.mjs\"></script>"));
    assert!(page.contains("<link rel=\"stylesheet\" href=\"/ui/app.css\">"));
    assert!(page.contains("<a href=\"#/datasets\">Datasets</a>"));
    assert!(!page.contains("<script>"), "no inline script");
    assert!(!page.contains("style=\""), "no inline style");
    for landmark in ["<header", "<main", "id=\"token-form\""] {
        assert!(page.contains(landmark), "missing {landmark}");
    }
}

#[test]
fn the_script_uses_the_endpoints_the_views_need() {
    let s = state();
    let app = handle(&s, &req("GET", "/ui/app.mjs", false), T0).body;
    for needle in [
        "/api/v1/workflows",
        "/api/v1/runs",
        "/graph",
        "/tasks",
        "/cancel",
        "/logs?",
        "/api/v1/datasets",
        "sessionStorage",
        "Authorization",
        "Load more",
        "Cancel run",
        "confirm(",
    ] {
        assert!(app.contains(needle), "app.mjs lacks {needle}");
    }
}

#[test]
fn a_workflow_shows_its_graph() {
    let s = state();
    let r = handle(&s, &req("GET", "/api/v1/workflows/etl", true), T0);
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(
        r.body
            .starts_with("{\"name\":\"etl\",\"project\":\"default\",\"tasks\":3,"),
        "{}",
        r.body
    );
    assert!(r.body.contains("\"schedule\":\"0 * * * *\""), "{}", r.body);
    assert!(r.body.contains("\"paused\":false"), "{}", r.body);
    assert!(
        r.body.contains(
            "\"graph\":[{\"task_id\":\"check\",\"depends_on\":[\"extract\"]},{\"task_id\":\"extract\",\"depends_on\":[]},{\"task_id\":\"load\",\"depends_on\":[\"check\",\"extract\"]}]"
        ),
        "{}",
        r.body
    );
    assert_eq!(
        handle(&s, &req("GET", "/api/v1/workflows/nope", true), T0).status,
        404
    );
    assert_eq!(
        handle(&s, &req("GET", "/api/v1/workflows/etl", false), T0).status,
        401
    );
}

#[test]
fn a_run_shows_the_graph_of_its_snapshot() {
    let s = state();
    let created = handle(&s, &req("POST", "/api/v1/workflows/etl/runs", true), T0);
    assert_eq!(created.status, 201, "{}", created.body);
    let key = "\"run_id\":\"";
    let start = created.body.find(key).unwrap() + key.len();
    let run_id = &created.body[start..start + created.body[start..].find('"').unwrap()];

    // The loaded pipeline changes afterwards; the run keeps its snapshot.
    let mut w = BTreeMap::new();
    w.insert(
        "etl".to_owned(),
        "version: 1\nname: etl\ntasks:\n  other:\n    command: [\"true\"]\n".to_owned(),
    );
    s.set_workflows(w);

    let r = handle(
        &s,
        &req("GET", &format!("/api/v1/runs/{run_id}/graph"), true),
        T0,
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        format!(
            "{{\"run_id\":\"{run_id}\",\"workflow\":\"etl\",\"graph\":[{{\"task_id\":\"check\",\"depends_on\":[\"extract\"]}},{{\"task_id\":\"extract\",\"depends_on\":[]}},{{\"task_id\":\"load\",\"depends_on\":[\"check\",\"extract\"]}}]}}"
        )
    );
    assert_eq!(
        handle(&s, &req("GET", "/api/v1/runs/missing/graph", true), T0).status,
        404
    );
    assert_eq!(
        handle(
            &s,
            &req("GET", &format!("/api/v1/runs/{run_id}/graph"), false),
            T0
        )
        .status,
        401
    );
}
