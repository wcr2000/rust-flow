//! RF-116 part 3: stored variables over the API.
//! See specs/RF-116-secrets-and-variables.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_api::{ApiState, Request, Response, Token, handle};
use rustflow_core::UnixMillis;
use rustflow_storage::Store;

const T0: UnixMillis = UnixMillis(1_766_000_000_000);
const TOKEN: &str = "0123456789abcdef0123456789abcdef-test";

fn state() -> ApiState {
    ApiState::new(Store::open_for_tests().unwrap(), Token::new(TOKEN).unwrap())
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

#[test]
fn variables_can_be_set_read_listed_and_deleted() {
    let s = state();
    let r = call(&s, &req("GET", "/api/v1/variables", ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.body, r#"{"variables":[]}"#);

    let r = call(
        &s,
        &req(
            "PUT",
            "/api/v1/variables/api_endpoint",
            r#"{"value":"https://v1.example"}"#,
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        format!(
            r#"{{"name":"api_endpoint","value":"https://v1.example","updated_at":"{}","last_used_at":null}}"#,
            T0.to_rfc3339()
        )
    );
    let r = call(&s, &req("GET", "/api/v1/variables/api_endpoint", ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(
        r.body.contains(r#""value":"https://v1.example""#),
        "{}",
        r.body
    );

    // A second put replaces the value; the list is ordered by name.
    let r = call(
        &s,
        &req(
            "PUT",
            "/api/v1/variables/api_endpoint",
            r#"{"value":"https://v2.example"}"#,
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    let r = call(
        &s,
        &req("PUT", "/api/v1/variables/threshold", r#"{"value":"42"}"#),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    let r = call(&s, &req("GET", "/api/v1/variables", ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        format!(
            r#"{{"variables":[{{"name":"api_endpoint","value":"https://v2.example","updated_at":"{}","last_used_at":null}},{{"name":"threshold","value":"42","updated_at":"{}","last_used_at":null}}]}}"#,
            T0.to_rfc3339(),
            T0.to_rfc3339()
        )
    );

    // Every change is audited with the API as actor.
    let audit = s.with_store(|st| st.variable_audit(None, 10).unwrap());
    assert_eq!(audit.len(), 3);
    assert!(audit.iter().all(|a| a.actor == "api"));
    assert_eq!(audit[1].old_value.as_deref(), Some("https://v1.example"));
    assert_eq!(audit[1].new_value.as_deref(), Some("https://v2.example"));

    let r = call(&s, &req("DELETE", "/api/v1/variables/threshold", ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.body, r#"{"name":"threshold","deleted":true}"#);
    for r in [
        call(&s, &req("GET", "/api/v1/variables/threshold", "")),
        call(&s, &req("DELETE", "/api/v1/variables/threshold", "")),
        call(&s, &req("GET", "/api/v1/variables/missing", "")),
    ] {
        assert_eq!(r.status, 404, "{}", r.body);
    }
    let audit = s.with_store(|st| st.variable_audit(Some("threshold"), 10).unwrap());
    assert_eq!(audit.len(), 2);
    assert_eq!(audit[1].old_value.as_deref(), Some("42"));
    assert_eq!(audit[1].new_value, None);
}

#[test]
fn bad_variable_requests_are_refused_without_a_change() {
    let s = state();
    for (method, target, body, status) in [
        ("PUT", "/api/v1/variables/a.b", r#"{"value":"v"}"#, 400),
        ("PUT", "/api/v1/variables/ok", r#"{"value": 1}"#, 400),
        (
            "PUT",
            "/api/v1/variables/ok",
            r#"{"value":"v","extra":1}"#,
            400,
        ),
        ("PUT", "/api/v1/variables/ok", r#"{"nope":"v"}"#, 400),
        ("PUT", "/api/v1/variables/ok", "", 400),
        ("PUT", "/api/v1/variables/ok", "not json", 400),
        ("GET", "/api/v1/variables/ok", "", 404),
        ("POST", "/api/v1/variables/ok", "", 405),
        ("POST", "/api/v1/variables", "", 405),
    ] {
        let r = call(&s, &req(method, target, body));
        assert_eq!(r.status, status, "{method} {target} {body}: {}", r.body);
    }
    // A value over the 4 KiB limit is refused.
    let long = format!(r#"{{"value":"{}"}}"#, "x".repeat(4097));
    let r = call(&s, &req("PUT", "/api/v1/variables/ok", &long));
    assert_eq!(r.status, 400, "{}", r.body);
    // Nothing was stored or audited by the refused requests.
    assert!(s.with_store(|st| st.variables().unwrap()).is_empty());
    assert!(
        s.with_store(|st| st.variable_audit(None, 10).unwrap())
            .is_empty()
    );

    // Reads and mutations both need the token.
    for r in [
        Request {
            method: "PUT".to_owned(),
            target: "/api/v1/variables/ok".to_owned(),
            headers: Vec::new(),
            body: br#"{"value":"v"}"#.to_vec(),
        },
        Request {
            method: "GET".to_owned(),
            target: "/api/v1/variables".to_owned(),
            headers: Vec::new(),
            body: Vec::new(),
        },
    ] {
        assert_eq!(call(&s, &r).status, 401);
    }

    // An empty value is allowed; variables are non-secret and shown in full.
    let r = call(
        &s,
        &req("PUT", "/api/v1/variables/empty", r#"{"value":""}"#),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(r.body.contains(r#""value":"""#), "{}", r.body);
}

#[test]
fn a_recorded_use_is_shown_as_last_used_at_and_a_set_keeps_it() {
    let s = state();
    let r = call(
        &s,
        &req("PUT", "/api/v1/variables/api_endpoint", r#"{"value":"v1"}"#),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    let t1 = UnixMillis(T0.0 + 5_000);
    let written = s
        .with_store(|st| st.record_variable_use("api_endpoint", t1))
        .unwrap();
    assert!(written, "the first use is recorded");
    let r = call(&s, &req("GET", "/api/v1/variables/api_endpoint", ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        format!(
            r#"{{"name":"api_endpoint","value":"v1","updated_at":"{}","last_used_at":"{}"}}"#,
            T0.to_rfc3339(),
            t1.to_rfc3339()
        )
    );
    // A set records the change and its actor; the last use stays, and the
    // list shows it too.
    let r = call(
        &s,
        &req("PUT", "/api/v1/variables/api_endpoint", r#"{"value":"v2"}"#),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(
        r.body
            .contains(&format!(r#""last_used_at":"{}""#, t1.to_rfc3339())),
        "{}",
        r.body
    );
    let r = call(&s, &req("GET", "/api/v1/variables", ""));
    assert!(
        r.body
            .contains(&format!(r#""last_used_at":"{}""#, t1.to_rfc3339())),
        "{}",
        r.body
    );
    let audit = s.with_store(|st| st.variable_audit(Some("api_endpoint"), 10).unwrap());
    assert_eq!(audit.len(), 2, "a use adds no change-log row");
}
