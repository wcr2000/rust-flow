//! RF-105 part 1: named API tokens with roles, role boundaries and revocation
//! over the HTTP handler.
//! See specs/RF-105-auth-and-roles.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_api::{ApiState, Request, Response, Token, handle};
use rustflow_core::{Json, UnixMillis};
use rustflow_storage::Store;

const T0: UnixMillis = UnixMillis(1_766_000_000_000);
const BOOT: &str = "bootstrap-token-0123456789abcdef0123";

fn state() -> ApiState {
    ApiState::new(Store::open_for_tests().unwrap(), Token::new(BOOT).unwrap())
}

fn req_with(method: &str, target: &str, token: Option<&str>, body: &str) -> Request {
    let mut headers = Vec::new();
    if let Some(token) = token {
        headers.push(("Authorization".to_owned(), format!("Bearer {token}")));
    }
    Request {
        method: method.to_owned(),
        target: target.to_owned(),
        headers,
        body: body.as_bytes().to_vec(),
    }
}

fn call(s: &ApiState, r: &Request) -> Response {
    handle(s, r, T0)
}

fn call_at(s: &ApiState, r: &Request, t: UnixMillis) -> Response {
    handle(s, r, t)
}

fn json_field(body: &str, field: &str) -> String {
    let doc = Json::parse(body).unwrap();
    match doc.get(field) {
        Some(Json::String(v)) => v.clone(),
        other => panic!("field {field} is not a string in {body}: {other:?}"),
    }
}

/// Create a token as the bootstrap admin and return its one-time value.
fn create_token(s: &ApiState, admin: &str, name: &str, role: &str) -> String {
    let body = format!(r#"{{"name":"{name}","role":"{role}"}}"#);
    let r = call(s, &req_with("POST", "/api/v1/tokens", Some(admin), &body));
    assert_eq!(r.status, 201, "{}", r.body);
    assert!(
        r.body.contains(&format!(r#""name":"{name}""#)),
        "{}",
        r.body
    );
    assert!(
        r.body.contains(&format!(r#""role":"{role}""#)),
        "{}",
        r.body
    );
    let value = json_field(&r.body, "token");
    assert_eq!(value.len(), 64, "{}", r.body);
    assert!(
        value
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
        "{value}"
    );
    value
}

#[test]
fn admin_creates_lists_and_revokes_named_tokens() {
    let s = state();
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.body, r#"{"tokens":[]}"#);

    let body = r#"{"name":"viewer-one","role":"viewer"}"#;
    let r = call(&s, &req_with("POST", "/api/v1/tokens", Some(BOOT), body));
    assert_eq!(r.status, 201, "{}", r.body);
    let value = json_field(&r.body, "token");
    assert_eq!(
        r.body,
        format!(
            r#"{{"name":"viewer-one","role":"viewer","scopes":null,"projects":null,"token":"{value}","created_at":"{}","expires_at":null}}"#,
            T0.to_rfc3339()
        )
    );

    // The list shows the record but never the value.
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        format!(
            r#"{{"tokens":[{{"name":"viewer-one","role":"viewer","scopes":null,"projects":null,"created_at":"{}","expires_at":null,"revoked_at":null}}]}}"#,
            T0.to_rfc3339()
        )
    );
    assert!(!r.body.contains(&value));
    assert!(!r.body.contains(&rustflow_storage::hash_token(&value)));

    // The value authenticates as its role.
    let r = call(&s, &req_with("GET", "/api/v1/variables", Some(&value), ""));
    assert_eq!(r.status, 200, "{}", r.body);

    let r = call(
        &s,
        &req_with("DELETE", "/api/v1/tokens/viewer-one", Some(BOOT), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        format!(
            r#"{{"name":"viewer-one","revoked":true,"revoked_at":"{}"}}"#,
            T0.to_rfc3339()
        )
    );

    // Revoked means 401 on the next request.
    let r = call(&s, &req_with("GET", "/api/v1/variables", Some(&value), ""));
    assert_eq!(r.status, 401, "{}", r.body);
    assert!(r.body.contains(r#""code":"unauthorized""#), "{}", r.body);
    assert!(
        r.body
            .contains(r#""message":"a valid bearer token is required""#),
        "{}",
        r.body
    );
    assert!(
        r.headers
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("www-authenticate") && v == "Bearer")
    );

    // The record stays listed as revoked; revoking again keeps the first time.
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(
        r.body
            .contains(&format!(r#""revoked_at":"{}""#, T0.to_rfc3339())),
        "{}",
        r.body
    );
    let later = UnixMillis(T0.0 + 60_000);
    let r = call_at(
        &s,
        &req_with("DELETE", "/api/v1/tokens/viewer-one", Some(BOOT), ""),
        later,
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        format!(
            r#"{{"name":"viewer-one","revoked":true,"revoked_at":"{}"}}"#,
            T0.to_rfc3339()
        )
    );

    let r = call(
        &s,
        &req_with("DELETE", "/api/v1/tokens/missing", Some(BOOT), ""),
    );
    assert_eq!(r.status, 404, "{}", r.body);
    assert!(r.body.contains(r#""code":"not_found""#), "{}", r.body);
}

#[test]
fn role_boundaries_are_enforced_for_every_route_class() {
    let s = state();
    let viewer = create_token(&s, BOOT, "viewer-one", "viewer");
    let operator = create_token(&s, BOOT, "operator-one", "operator");
    let admin = create_token(&s, BOOT, "admin-one", "admin");

    // viewer: reads yes, mutations no, token management no.
    let r = call(&s, &req_with("GET", "/api/v1/variables", Some(&viewer), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    let r = call(&s, &req_with("GET", "/metrics", Some(&viewer), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    let r = call(
        &s,
        &req_with(
            "PUT",
            "/api/v1/variables/api_endpoint",
            Some(&viewer),
            r#"{"value":"https://v.example"}"#,
        ),
    );
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(r.body.contains(r#""code":"forbidden""#), "{}", r.body);
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(&viewer), ""));
    assert_eq!(r.status, 403, "{}", r.body);
    let r = call(
        &s,
        &req_with(
            "POST",
            "/api/v1/tokens",
            Some(&viewer),
            r#"{"name":"nope","role":"viewer"}"#,
        ),
    );
    assert_eq!(r.status, 403, "{}", r.body);
    let r = call(
        &s,
        &req_with("DELETE", "/api/v1/tokens/operator-one", Some(&viewer), ""),
    );
    assert_eq!(r.status, 403, "{}", r.body);
    let r = call(&s, &req_with("GET", "/api/v1/variables", Some(&viewer), ""));
    assert_eq!(
        r.status, 200,
        "the viewer was not changed by rejected calls: {}",
        r.body
    );

    // operator: reads and ordinary mutations yes, token management no.
    let r = call(
        &s,
        &req_with(
            "PUT",
            "/api/v1/variables/api_endpoint",
            Some(&operator),
            r#"{"value":"https://v.example"}"#,
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    let r = call(
        &s,
        &req_with("GET", "/api/v1/variables", Some(&operator), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(&operator), ""));
    assert_eq!(r.status, 403, "{}", r.body);
    let r = call(
        &s,
        &req_with(
            "POST",
            "/api/v1/tokens",
            Some(&operator),
            r#"{"name":"nope","role":"viewer"}"#,
        ),
    );
    assert_eq!(r.status, 403, "{}", r.body);
    let r = call(
        &s,
        &req_with("DELETE", "/api/v1/tokens/viewer-one", Some(&operator), ""),
    );
    assert_eq!(r.status, 403, "{}", r.body);

    // admin: everything, including token management; the bootstrap token too.
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(&admin), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    let r = call(
        &s,
        &req_with("DELETE", "/api/v1/tokens/operator-one", Some(&admin), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    let _ = create_token(&s, &admin, "second-admin", "viewer");
    let r = call(&s, &req_with("GET", "/api/v1/variables", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);

    // A revoked named token is unauthorized, not forbidden.
    let r = call(
        &s,
        &req_with("GET", "/api/v1/variables", Some(&operator), ""),
    );
    assert_eq!(r.status, 401, "{}", r.body);
}

#[test]
fn token_requests_are_validated_and_bad_credentials_are_unauthorized() {
    let s = state();

    // No or wrong credentials, on API routes and /metrics.
    for (method, target) in [
        ("GET", "/api/v1/variables"),
        ("GET", "/api/v1/tokens"),
        ("GET", "/metrics"),
        ("POST", "/api/v1/tokens"),
    ] {
        let r = call(&s, &req_with(method, target, None, ""));
        assert_eq!(r.status, 401, "{method} {target}: {}", r.body);
        let r = call(&s, &req_with(method, target, Some("wrong-token"), ""));
        assert_eq!(r.status, 401, "{method} {target}: {}", r.body);
    }
    let r = call(&s, &req_with("GET", "/api/v1/variables", None, ""));
    assert!(
        r.headers
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("www-authenticate") && v == "Bearer")
    );

    for auth in [
        "Basic abcdef",
        "Bearer",
        "Bearer ",
        "Token abcdef",
        "Bearer abc def",
    ] {
        let mut r = req_with("GET", "/api/v1/variables", None, "");
        r.headers = vec![("Authorization".to_owned(), auth.to_owned())];
        let resp = call(&s, &r);
        assert_eq!(resp.status, 401, "{auth}: {}", resp.body);
    }
    let mut r = req_with("GET", "/api/v1/variables", None, "");
    r.headers = vec![
        ("Authorization".to_owned(), format!("Bearer {BOOT}")),
        ("Authorization".to_owned(), "Bearer wrong".to_owned()),
    ];
    assert_eq!(call(&s, &r).status, 401);

    // Admin token endpoints validate the body and the method.
    for (body, code) in [
        ("", "invalid_request"),
        ("[]", "invalid_request"),
        ("not json", "invalid_request"),
        ("{}", "invalid_request"),
        (r#"{"name":"deploy"}"#, "invalid_request"),
        (r#"{"role":"viewer"}"#, "invalid_request"),
        (r#"{"name":7,"role":"viewer"}"#, "invalid_request"),
        (r#"{"name":"deploy","role":7}"#, "invalid_request"),
        (r#"{"name":"deploy","role":"root"}"#, "invalid_request"),
        (r#"{"name":"bad name","role":"viewer"}"#, "invalid_request"),
        (
            r#"{"name":"deploy","role":"viewer","extra":true}"#,
            "invalid_request",
        ),
    ] {
        let r = call(&s, &req_with("POST", "/api/v1/tokens", Some(BOOT), body));
        assert_eq!(r.status, 400, "{body}: {}", r.body);
        assert!(r.body.contains(code), "{body}: {}", r.body);
    }
    assert!(
        call(&s, &req_with("GET", "/api/v1/tokens", Some(BOOT), ""))
            .body
            .contains(r#"{"tokens":[]}"#)
    );

    let _ = create_token(&s, BOOT, "deploy", "operator");
    let r = call(
        &s,
        &req_with(
            "POST",
            "/api/v1/tokens",
            Some(BOOT),
            r#"{"name":"deploy","role":"viewer"}"#,
        ),
    );
    assert_eq!(r.status, 409, "{}", r.body);
    assert!(r.body.contains(r#""code":"conflict""#), "{}", r.body);

    let r = call(&s, &req_with("PUT", "/api/v1/tokens", Some(BOOT), ""));
    assert_eq!(r.status, 405, "{}", r.body);
    assert!(
        r.headers
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("allow") && v == "GET, POST")
    );
    let r = call(
        &s,
        &req_with("POST", "/api/v1/tokens/deploy", Some(BOOT), ""),
    );
    assert_eq!(r.status, 405, "{}", r.body);
    let r = call(
        &s,
        &req_with("DELETE", "/api/v1/tokens/deploy?force=1", Some(BOOT), ""),
    );
    assert_eq!(r.status, 400, "{}", r.body);
}

#[test]
fn a_token_with_an_expiry_stops_authenticating_at_that_instant() {
    let s = state();
    let expires = UnixMillis(T0.0 + 3_600_000);
    let body = format!(
        r#"{{"name":"ci","role":"operator","expires_at":"{}"}}"#,
        expires.to_rfc3339()
    );
    let r = call(&s, &req_with("POST", "/api/v1/tokens", Some(BOOT), &body));
    assert_eq!(r.status, 201, "{}", r.body);
    let value = json_field(&r.body, "token");
    assert!(
        r.body
            .contains(&format!(r#""expires_at":"{}""#, expires.to_rfc3339())),
        "{}",
        r.body
    );

    // The list shows the expiry next to the record.
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        format!(
            r#"{{"tokens":[{{"name":"ci","role":"operator","scopes":null,"projects":null,"created_at":"{}","expires_at":"{}","revoked_at":null}}]}}"#,
            T0.to_rfc3339(),
            expires.to_rfc3339()
        )
    );

    // Valid just before the expiry, with the operator's rights.
    let just_before = UnixMillis(expires.0 - 1);
    let r = call_at(
        &s,
        &req_with("GET", "/api/v1/variables", Some(&value), ""),
        just_before,
    );
    assert_eq!(r.status, 200, "{}", r.body);
    let r = call_at(
        &s,
        &req_with(
            "PUT",
            "/api/v1/variables/api_endpoint",
            Some(&value),
            r#"{"value":"https://v.example"}"#,
        ),
        just_before,
    );
    assert_eq!(r.status, 200, "{}", r.body);

    // At the expiry instant and after it the token is unauthorized.
    for t in [expires, UnixMillis(expires.0 + 1)] {
        let r = call_at(
            &s,
            &req_with("GET", "/api/v1/variables", Some(&value), ""),
            t,
        );
        assert_eq!(r.status, 401, "at {}: {}", t.to_rfc3339(), r.body);
        assert!(r.body.contains(r#""code":"unauthorized""#), "{}", r.body);
        assert!(
            r.body
                .contains(r#""message":"a valid bearer token is required""#),
            "{}",
            r.body
        );
        assert!(
            r.headers
                .iter()
                .any(|(k, v)| k.eq_ignore_ascii_case("www-authenticate") && v == "Bearer"),
            "at {}: missing WWW-Authenticate",
            t.to_rfc3339()
        );
        let r = call_at(&s, &req_with("GET", "/api/v1/tokens", Some(&value), ""), t);
        assert_eq!(r.status, 401, "at {}: {}", t.to_rfc3339(), r.body);
    }

    // Still listed as it was, and revocable after it expired.
    let r = call_at(
        &s,
        &req_with("GET", "/api/v1/tokens", Some(BOOT), ""),
        UnixMillis(expires.0 + 60_000),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(
        r.body
            .contains(&format!(r#""expires_at":"{}""#, expires.to_rfc3339())),
        "{}",
        r.body
    );
    assert!(r.body.contains(r#""revoked_at":null"#), "{}", r.body);
    let later = UnixMillis(expires.0 + 120_000);
    let r = call_at(
        &s,
        &req_with("DELETE", "/api/v1/tokens/ci", Some(BOOT), ""),
        later,
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        format!(
            r#"{{"name":"ci","revoked":true,"revoked_at":"{}"}}"#,
            later.to_rfc3339()
        )
    );
}

#[test]
fn an_expired_admin_token_is_unauthorized_not_forbidden() {
    let s = state();
    let expires = UnixMillis(T0.0 + 1_000);
    let body = format!(
        r#"{{"name":"short-admin","role":"admin","expires_at":"{}"}}"#,
        expires.to_rfc3339()
    );
    let r = call(&s, &req_with("POST", "/api/v1/tokens", Some(BOOT), &body));
    assert_eq!(r.status, 201, "{}", r.body);
    let value = json_field(&r.body, "token");

    // Before expiry the admin token manages tokens.
    let r = call_at(
        &s,
        &req_with("GET", "/api/v1/tokens", Some(&value), ""),
        UnixMillis(expires.0 - 1),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    // At and after expiry it is rejected by authentication, not by role.
    for t in [expires, UnixMillis(expires.0 + 1)] {
        let r = call_at(&s, &req_with("GET", "/api/v1/tokens", Some(&value), ""), t);
        assert_eq!(r.status, 401, "at {}: {}", t.to_rfc3339(), r.body);
        assert!(r.body.contains(r#""code":"unauthorized""#), "{}", r.body);
    }
}

#[test]
fn expiry_is_validated_when_a_token_is_created() {
    let s = state();
    let past = UnixMillis(T0.0 - 1_000).to_rfc3339();
    for body in [
        // Not in the future: equal to the creation time, then in the past.
        format!(
            r#"{{"name":"ci","role":"viewer","expires_at":"{}"}}"#,
            T0.to_rfc3339()
        ),
        format!(r#"{{"name":"ci","role":"viewer","expires_at":"{past}"}}"#),
        // Not an RFC 3339 timestamp with an offset.
        r#"{"name":"ci","role":"viewer","expires_at":"2030-01-01"}"#.to_owned(),
        r#"{"name":"ci","role":"viewer","expires_at":"2030-01-01T00:00:00"}"#.to_owned(),
        r#"{"name":"ci","role":"viewer","expires_at":"tomorrow"}"#.to_owned(),
        r#"{"name":"ci","role":"viewer","expires_at":""}"#.to_owned(),
        // Not a string or null.
        r#"{"name":"ci","role":"viewer","expires_at":1893456000000}"#.to_owned(),
        r#"{"name":"ci","role":"viewer","expires_at":true}"#.to_owned(),
        r#"{"name":"ci","role":"viewer","expires_at":[]}"#.to_owned(),
    ] {
        let r = call(&s, &req_with("POST", "/api/v1/tokens", Some(BOOT), &body));
        assert_eq!(r.status, 400, "{body}: {}", r.body);
        assert!(r.body.contains("invalid_request"), "{body}: {}", r.body);
    }
    assert_eq!(
        call(&s, &req_with("GET", "/api/v1/tokens", Some(BOOT), "")).body,
        r#"{"tokens":[]}"#
    );

    // `null` or absent means no expiry; an explicit offset is normalised.
    let r = call(
        &s,
        &req_with(
            "POST",
            "/api/v1/tokens",
            Some(BOOT),
            r#"{"name":"null-exp","role":"viewer","expires_at":null}"#,
        ),
    );
    assert_eq!(r.status, 201, "{}", r.body);
    assert!(r.body.contains(r#""expires_at":null"#), "{}", r.body);
    let r = call(
        &s,
        &req_with(
            "POST",
            "/api/v1/tokens",
            Some(BOOT),
            r#"{"name":"offset-exp","role":"viewer","expires_at":"2027-01-01T07:00:00+07:00"}"#,
        ),
    );
    assert_eq!(r.status, 201, "{}", r.body);
    assert!(
        r.body
            .contains(r#""expires_at":"2027-01-01T00:00:00.000Z""#),
        "{}",
        r.body
    );
}
#[test]
fn admin_reads_the_token_audit_trail_and_other_roles_cannot() {
    let s = state();
    let r = call(&s, &req_with("GET", "/api/v1/audit/tokens", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.body, r#"{"events":[]}"#);

    let _ci = create_token(&s, BOOT, "ci", "operator");
    let viewer = create_token(&s, BOOT, "viewer-one", "viewer");
    let operator = create_token(&s, BOOT, "operator-one", "operator");
    let r = call(&s, &req_with("DELETE", "/api/v1/tokens/ci", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    // Revoking again keeps the first revocation time and adds no event.
    let r = call_at(
        &s,
        &req_with("DELETE", "/api/v1/tokens/ci", Some(BOOT), ""),
        UnixMillis(T0.0 + 5000),
    );
    assert_eq!(r.status, 200, "{}", r.body);

    let r = call(&s, &req_with("GET", "/api/v1/audit/tokens", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body.matches(r#""action":"created""#).count(),
        3,
        "{}",
        r.body
    );
    assert_eq!(
        r.body.matches(r#""action":"revoked""#).count(),
        1,
        "{}",
        r.body
    );
    assert!(
        r.body
            .contains(r#"{"id":1,"name":"ci","action":"created","at":"#,),
        "{}",
        r.body
    );
    assert!(r.body.contains(r#""actor":"api""#), "{}", r.body);
    assert!(r.body.contains(r#""role":"operator""#), "{}", r.body);
    assert!(r.body.contains(r#""expires_at":null"#), "{}", r.body);
    assert!(
        r.body.contains(r#""id":4,"name":"ci","action":"revoked""#),
        "{}",
        r.body
    );

    // Filtering by name and bounding the rows.
    let r = call(
        &s,
        &req_with("GET", "/api/v1/audit/tokens?name=ci", Some(BOOT), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.body.matches(r#""name":"ci""#).count(), 2, "{}", r.body);
    assert!(!r.body.contains("viewer-one"), "{}", r.body);
    let r = call(
        &s,
        &req_with("GET", "/api/v1/audit/tokens?limit=2", Some(BOOT), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.body.matches(r#""id":"#).count(), 2, "{}", r.body);
    let r = call(
        &s,
        &req_with(
            "GET",
            "/api/v1/audit/tokens?name=nope&limit=10",
            Some(BOOT),
            "",
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.body, r#"{"events":[]}"#);

    // Only admin reads the audit trail; bad queries and methods are refused.
    for token in [&viewer, &operator] {
        let r = call(
            &s,
            &req_with("GET", "/api/v1/audit/tokens", Some(token), ""),
        );
        assert_eq!(r.status, 403, "{}", r.body);
        assert!(r.body.contains("forbidden"), "{}", r.body);
    }
    for target in [
        "/api/v1/audit/tokens?limit=0",
        "/api/v1/audit/tokens?limit=1001",
        "/api/v1/audit/tokens?limit=x",
        "/api/v1/audit/tokens?name=bad.name",
        "/api/v1/audit/tokens?other=1",
    ] {
        let r = call(&s, &req_with("GET", target, Some(BOOT), ""));
        assert_eq!(r.status, 400, "{target}: {}", r.body);
        assert!(r.body.contains("invalid_request"), "{target}: {}", r.body);
    }
    let r = call(
        &s,
        &req_with("POST", "/api/v1/audit/tokens", Some(BOOT), ""),
    );
    assert_eq!(r.status, 405, "{}", r.body);
    let r = call(&s, &req_with("GET", "/api/v1/audit/other", Some(BOOT), ""));
    assert_eq!(r.status, 404, "{}", r.body);
}

#[test]
fn admin_rotates_a_token_and_the_old_value_stops_working() {
    let s = state();
    let old = create_token(&s, BOOT, "ci", "operator");
    let expires = UnixMillis(T0.0 + 3_600_000);
    let body = format!(r#"{{"expires_at":"{}"}}"#, expires.to_rfc3339());
    let r = call(
        &s,
        &req_with("POST", "/api/v1/tokens/ci/rotate", Some(BOOT), &body),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    let new = json_field(&r.body, "token");
    assert_ne!(new, old);
    assert_eq!(new.len(), 64);
    assert_eq!(
        r.body,
        format!(
            r#"{{"name":"ci","role":"operator","scopes":null,"projects":null,"token":"{new}","created_at":"{}","expires_at":"{}","rotated_at":"{}"}}"#,
            T0.to_rfc3339(),
            expires.to_rfc3339(),
            T0.to_rfc3339()
        )
    );

    // The old value is unauthorized on the next request; the new one works
    // with the same role.
    let r = call(&s, &req_with("GET", "/api/v1/variables", Some(&old), ""));
    assert_eq!(r.status, 401, "{}", r.body);
    let r = call(&s, &req_with("GET", "/api/v1/variables", Some(&new), ""));
    assert_eq!(r.status, 200, "{}", r.body);

    // Still one record, same name, role and creation time, new expiry; the
    // list never carries a value.
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        format!(
            r#"{{"tokens":[{{"name":"ci","role":"operator","scopes":null,"projects":null,"created_at":"{}","expires_at":"{}","revoked_at":null}}]}}"#,
            T0.to_rfc3339(),
            expires.to_rfc3339()
        )
    );
    assert!(
        !r.body.contains(&new) && !r.body.contains(&old),
        "{}",
        r.body
    );

    // The audit trail records the rotation with the role and the new expiry.
    let r = call(
        &s,
        &req_with("GET", "/api/v1/audit/tokens?name=ci", Some(BOOT), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(r.body.contains(r#""action":"created""#), "{}", r.body);
    assert!(r.body.contains(r#""action":"rotated""#), "{}", r.body);
    assert!(
        r.body
            .contains(&format!(r#""expires_at":"{}""#, expires.to_rfc3339())),
        "{}",
        r.body
    );
    assert!(
        !r.body.contains(&new) && !r.body.contains(&old),
        "{}",
        r.body
    );

    // An empty body rotates without an expiry: the old expiry does not carry over.
    let r = call(
        &s,
        &req_with("POST", "/api/v1/tokens/ci/rotate", Some(BOOT), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    let newest = json_field(&r.body, "token");
    assert_ne!(newest, new);
    assert!(r.body.contains(r#""expires_at":null"#), "{}", r.body);
    assert!(
        r.body
            .contains(&format!(r#""created_at":"{}""#, T0.to_rfc3339())),
        "{}",
        r.body
    );
    let r = call(&s, &req_with("GET", "/api/v1/variables", Some(&new), ""));
    assert_eq!(r.status, 401, "{}", r.body);
    let r = call(&s, &req_with("GET", "/api/v1/variables", Some(&newest), ""));
    assert_eq!(r.status, 200, "{}", r.body);

    // `{}` and a null expiry mean the same as an empty body.
    for body in ["{}", r#"{"expires_at":null}"#] {
        let r = call(
            &s,
            &req_with("POST", "/api/v1/tokens/ci/rotate", Some(BOOT), body),
        );
        assert_eq!(r.status, 200, "{body}: {}", r.body);
        assert!(
            r.body.contains(r#""expires_at":null"#),
            "{body}: {}",
            r.body
        );
    }
}

#[test]
fn rotation_is_validated_and_refused_for_revoked_unknown_and_low_roles() {
    let s = state();
    let viewer = create_token(&s, BOOT, "viewer-one", "viewer");
    let operator = create_token(&s, BOOT, "operator-one", "operator");
    let _ = create_token(&s, BOOT, "revoked-one", "viewer");
    let r = call(
        &s,
        &req_with("DELETE", "/api/v1/tokens/revoked-one", Some(BOOT), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);

    // Only an admin rotates.
    for token in [&viewer, &operator] {
        let r = call(
            &s,
            &req_with(
                "POST",
                "/api/v1/tokens/operator-one/rotate",
                Some(token),
                "",
            ),
        );
        assert_eq!(r.status, 403, "{}", r.body);
        assert!(r.body.contains(r#""code":"forbidden""#), "{}", r.body);
    }

    // Unknown name: not found.
    let r = call(
        &s,
        &req_with("POST", "/api/v1/tokens/missing/rotate", Some(BOOT), ""),
    );
    assert_eq!(r.status, 404, "{}", r.body);
    assert!(r.body.contains(r#""code":"not_found""#), "{}", r.body);

    // Revoked is terminal: conflict, and the audit trail gains nothing.
    let r = call(
        &s,
        &req_with("POST", "/api/v1/tokens/revoked-one/rotate", Some(BOOT), ""),
    );
    assert_eq!(r.status, 409, "{}", r.body);
    assert!(r.body.contains(r#""code":"conflict""#), "{}", r.body);
    let r = call(
        &s,
        &req_with(
            "GET",
            "/api/v1/audit/tokens?name=revoked-one",
            Some(BOOT),
            "",
        ),
    );
    assert!(!r.body.contains(r#""action":"rotated""#), "{}", r.body);

    // Bad bodies and bad expiries are refused and change nothing.
    for body in [
        "not json",
        "[]",
        r#"{"extra":true}"#,
        r#"{"expires_at":1893456000000}"#,
        r#"{"expires_at":"tomorrow"}"#,
        r#"{"expires_at":"2030-01-01"}"#,
    ] {
        let r = call(
            &s,
            &req_with(
                "POST",
                "/api/v1/tokens/operator-one/rotate",
                Some(BOOT),
                body,
            ),
        );
        assert_eq!(r.status, 400, "{body}: {}", r.body);
        assert!(
            r.body.contains(r#""code":"invalid_request""#),
            "{body}: {}",
            r.body
        );
    }
    let past = format!(r#"{{"expires_at":"{}"}}"#, T0.to_rfc3339());
    let r = call(
        &s,
        &req_with(
            "POST",
            "/api/v1/tokens/operator-one/rotate",
            Some(BOOT),
            &past,
        ),
    );
    assert_eq!(r.status, 400, "{}", r.body);

    // The operator token still works and no rotation was recorded for it.
    let r = call(
        &s,
        &req_with("GET", "/api/v1/variables", Some(&operator), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    let r = call(
        &s,
        &req_with(
            "GET",
            "/api/v1/audit/tokens?name=operator-one",
            Some(BOOT),
            "",
        ),
    );
    assert!(r.body.contains(r#""action":"created""#), "{}", r.body);
    assert!(!r.body.contains(r#""action":"rotated""#), "{}", r.body);

    // Wrong method and query parameters are refused.
    let r = call(
        &s,
        &req_with("GET", "/api/v1/tokens/operator-one/rotate", Some(BOOT), ""),
    );
    assert_eq!(r.status, 405, "{}", r.body);
    let r = call(
        &s,
        &req_with(
            "POST",
            "/api/v1/tokens/operator-one/rotate?force=1",
            Some(BOOT),
            "",
        ),
    );
    assert_eq!(r.status, 400, "{}", r.body);
}

#[test]
fn admin_changes_a_token_role_in_place_and_the_audit_records_it() {
    let s = state();
    let value = create_token(&s, BOOT, "ci", "operator");

    // The role changes; the record keeps name, creation time and expiry.
    let r = call(
        &s,
        &req_with(
            "PATCH",
            "/api/v1/tokens/ci",
            Some(BOOT),
            r#"{"role":"admin"}"#,
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        format!(
            r#"{{"name":"ci","role":"admin","scopes":null,"projects":null,"created_at":"{}","expires_at":null,"revoked_at":null}}"#,
            T0.to_rfc3339()
        )
    );
    assert!(!r.body.contains(&value), "{}", r.body);

    // The same value now does what an admin may do: it can list the tokens.
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(&value), ""));
    assert_eq!(r.status, 200, "{}", r.body);

    // Setting the role it already has is a no-op that adds no audit row.
    let r = call(
        &s,
        &req_with(
            "PATCH",
            "/api/v1/tokens/ci",
            Some(BOOT),
            r#"{"role":"admin"}"#,
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);

    // The audit trail records one role_changed row with the new role and the
    // expiry the token kept; never a value.
    let r = call(
        &s,
        &req_with("GET", "/api/v1/audit/tokens?name=ci", Some(BOOT), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(r.body.contains(r#""action":"created""#), "{}", r.body);
    assert_eq!(
        r.body.matches(r#""action":"role_changed""#).count(),
        1,
        "{}",
        r.body
    );
    assert!(
        r.body.contains(&format!(
            r#""action":"role_changed","at":"{}","actor":"api","role":"admin","expires_at":null"#,
            T0.to_rfc3339()
        )),
        "{}",
        r.body
    );
    assert!(!r.body.contains(&value), "{}", r.body);
}

#[test]
fn role_change_is_validated_and_refused_for_revoked_unknown_and_low_roles() {
    let s = state();
    let viewer = create_token(&s, BOOT, "viewer-one", "viewer");
    let operator = create_token(&s, BOOT, "operator-one", "operator");
    let _ = create_token(&s, BOOT, "revoked-one", "viewer");
    let r = call(
        &s,
        &req_with("DELETE", "/api/v1/tokens/revoked-one", Some(BOOT), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);

    // Only an admin changes a role.
    for token in [&viewer, &operator] {
        let r = call(
            &s,
            &req_with(
                "PATCH",
                "/api/v1/tokens/operator-one",
                Some(token),
                r#"{"role":"admin"}"#,
            ),
        );
        assert_eq!(r.status, 403, "{}", r.body);
        assert!(r.body.contains(r#""code":"forbidden""#), "{}", r.body);
    }

    // Unknown name: not found.
    let r = call(
        &s,
        &req_with(
            "PATCH",
            "/api/v1/tokens/missing",
            Some(BOOT),
            r#"{"role":"admin"}"#,
        ),
    );
    assert_eq!(r.status, 404, "{}", r.body);
    assert!(r.body.contains(r#""code":"not_found""#), "{}", r.body);

    // Revoked is terminal: conflict.
    let r = call(
        &s,
        &req_with(
            "PATCH",
            "/api/v1/tokens/revoked-one",
            Some(BOOT),
            r#"{"role":"admin"}"#,
        ),
    );
    assert_eq!(r.status, 409, "{}", r.body);
    assert!(r.body.contains(r#""code":"conflict""#), "{}", r.body);

    // Bad bodies are refused and change nothing.
    for body in [
        "not json",
        "[]",
        "",
        r#"{}"#,
        r#"{"extra":true}"#,
        r#"{"role":"root"}"#,
        r#"{"role":1}"#,
        r#"{"role":"admin","name":"x"}"#,
    ] {
        let r = call(
            &s,
            &req_with("PATCH", "/api/v1/tokens/operator-one", Some(BOOT), body),
        );
        assert_eq!(r.status, 400, "{body}: {}", r.body);
        assert!(
            r.body.contains(r#""code":"invalid_request""#),
            "{body}: {}",
            r.body
        );
    }

    // A bad name in the path is invalid, and a query string is refused.
    let r = call(
        &s,
        &req_with(
            "PATCH",
            "/api/v1/tokens/bad.name",
            Some(BOOT),
            r#"{"role":"admin"}"#,
        ),
    );
    assert_eq!(r.status, 400, "{}", r.body);
    let r = call(
        &s,
        &req_with(
            "PATCH",
            "/api/v1/tokens/operator-one?force=1",
            Some(BOOT),
            r#"{"role":"admin"}"#,
        ),
    );
    assert_eq!(r.status, 400, "{}", r.body);

    // Wrong method: refused with the allowed pair.
    let r = call(
        &s,
        &req_with(
            "PUT",
            "/api/v1/tokens/operator-one",
            Some(BOOT),
            r#"{"role":"admin"}"#,
        ),
    );
    assert_eq!(r.status, 405, "{}", r.body);
    assert!(
        r.headers
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("allow") && v == "DELETE, PATCH"),
        "{:?}",
        r.headers
    );

    // Nothing was changed: the operator token still cannot manage tokens and
    // the audit trail holds no role_changed row.
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(&operator), ""));
    assert_eq!(r.status, 403, "{}", r.body);
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(BOOT), ""));
    assert!(
        r.body
            .contains(r#""name":"operator-one","role":"operator""#),
        "{}",
        r.body
    );
    let r = call(
        &s,
        &req_with(
            "GET",
            "/api/v1/audit/tokens?name=operator-one",
            Some(BOOT),
            "",
        ),
    );
    assert!(r.body.contains(r#""action":"created""#), "{}", r.body);
    assert!(!r.body.contains(r#""action":"role_changed""#), "{}", r.body);
}

#[test]
fn admin_renames_a_token_in_place_and_the_same_value_keeps_working() {
    let s = state();
    let value = create_token(&s, BOOT, "ci", "operator");

    // The name changes; the record keeps role, creation time and expiry, and
    // the response never carries the value or its hash.
    let r = call(
        &s,
        &req_with(
            "PATCH",
            "/api/v1/tokens/ci",
            Some(BOOT),
            r#"{"name":"ci-deploy"}"#,
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        format!(
            r#"{{"name":"ci-deploy","role":"operator","scopes":null,"projects":null,"created_at":"{}","expires_at":null,"revoked_at":null}}"#,
            T0.to_rfc3339()
        )
    );
    assert!(!r.body.contains(&value), "{}", r.body);

    // The list shows only the new name, and the old path no longer exists.
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(r.body.contains(r#""name":"ci-deploy""#), "{}", r.body);
    assert!(!r.body.contains(r#""name":"ci""#), "{}", r.body);
    let r = call(
        &s,
        &req_with(
            "PATCH",
            "/api/v1/tokens/ci",
            Some(BOOT),
            r#"{"role":"viewer"}"#,
        ),
    );
    assert_eq!(r.status, 404, "{}", r.body);

    // The existing value authenticates as its role under the new name.
    let r = call(&s, &req_with("GET", "/api/v1/variables", Some(&value), ""));
    assert_eq!(r.status, 200, "{}", r.body);

    // Renaming to the name it already has is a no-op; a second rename records
    // one renamed row under the newer name.
    let r = call(
        &s,
        &req_with(
            "PATCH",
            "/api/v1/tokens/ci-deploy",
            Some(BOOT),
            r#"{"name":"ci-deploy"}"#,
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    let r = call(
        &s,
        &req_with(
            "PATCH",
            "/api/v1/tokens/ci-deploy",
            Some(BOOT),
            r#"{"name":"ci-nightly"}"#,
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(r.body.contains(r#""name":"ci-nightly""#), "{}", r.body);

    // Audit: the created row stays under the old name, the first rename is
    // recorded under the intermediate name and the second under the newest.
    let r = call(
        &s,
        &req_with("GET", "/api/v1/audit/tokens?name=ci", Some(BOOT), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body.matches(r#""action":"created""#).count(),
        1,
        "{}",
        r.body
    );
    assert_eq!(
        r.body.matches(r#""action":"renamed""#).count(),
        0,
        "{}",
        r.body
    );
    let r = call(
        &s,
        &req_with("GET", "/api/v1/audit/tokens?name=ci-deploy", Some(BOOT), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body.matches(r#""action":"renamed""#).count(),
        1,
        "{}",
        r.body
    );
    let r = call(
        &s,
        &req_with(
            "GET",
            "/api/v1/audit/tokens?name=ci-nightly",
            Some(BOOT),
            "",
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body.matches(r#""action":"renamed""#).count(),
        1,
        "{}",
        r.body
    );
    assert!(
        r.body.contains(&format!(
            r#""action":"renamed","at":"{}","actor":"api","role":"operator","expires_at":null"#,
            T0.to_rfc3339()
        )),
        "{}",
        r.body
    );
    assert!(!r.body.contains(&value), "{}", r.body);
}

#[test]
fn rename_is_validated_and_refused_for_taken_revoked_unknown_and_low_roles() {
    let s = state();
    let viewer = create_token(&s, BOOT, "viewer-one", "viewer");
    let operator = create_token(&s, BOOT, "operator-one", "operator");
    let _ = create_token(&s, BOOT, "revoked-one", "viewer");
    let r = call(
        &s,
        &req_with("DELETE", "/api/v1/tokens/revoked-one", Some(BOOT), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);

    // Only an admin renames.
    for token in [&viewer, &operator] {
        let r = call(
            &s,
            &req_with(
                "PATCH",
                "/api/v1/tokens/operator-one",
                Some(token),
                r#"{"name":"renamed"}"#,
            ),
        );
        assert_eq!(r.status, 403, "{}", r.body);
        assert!(r.body.contains(r#""code":"forbidden""#), "{}", r.body);
    }

    // Unknown old name: not found. A taken name and a revoked token: conflict.
    let r = call(
        &s,
        &req_with(
            "PATCH",
            "/api/v1/tokens/missing",
            Some(BOOT),
            r#"{"name":"x"}"#,
        ),
    );
    assert_eq!(r.status, 404, "{}", r.body);
    assert!(r.body.contains(r#""code":"not_found""#), "{}", r.body);
    let r = call(
        &s,
        &req_with(
            "PATCH",
            "/api/v1/tokens/operator-one",
            Some(BOOT),
            r#"{"name":"viewer-one"}"#,
        ),
    );
    assert_eq!(r.status, 409, "{}", r.body);
    assert!(r.body.contains(r#""code":"conflict""#), "{}", r.body);
    let r = call(
        &s,
        &req_with(
            "PATCH",
            "/api/v1/tokens/operator-one",
            Some(BOOT),
            r#"{"name":"revoked-one"}"#,
        ),
    );
    assert_eq!(r.status, 409, "{}", r.body);
    let r = call(
        &s,
        &req_with(
            "PATCH",
            "/api/v1/tokens/revoked-one",
            Some(BOOT),
            r#"{"name":"x"}"#,
        ),
    );
    assert_eq!(r.status, 409, "{}", r.body);

    // Bad bodies and invalid names are refused.
    for body in [
        r#"{"role":"admin","name":"x"}"#,
        r#"{"name":1}"#,
        r#"{"name":null}"#,
        r#"{"name":""}"#,
        r#"{"name":"bad name"}"#,
        r#"{"other":true}"#,
    ] {
        let r = call(
            &s,
            &req_with("PATCH", "/api/v1/tokens/operator-one", Some(BOOT), body),
        );
        assert_eq!(r.status, 400, "{body}: {}", r.body);
        assert!(
            r.body.contains(r#""code":"invalid_request""#),
            "{body}: {}",
            r.body
        );
    }
    let long_name = "n".repeat(rustflow_storage::MAX_TOKEN_NAME_LEN + 1);
    let body = format!(r#"{{"name":"{long_name}"}}"#);
    let r = call(
        &s,
        &req_with("PATCH", "/api/v1/tokens/operator-one", Some(BOOT), &body),
    );
    assert_eq!(r.status, 400, "{}", r.body);

    // Query strings and wrong methods are refused.
    let r = call(
        &s,
        &req_with(
            "PATCH",
            "/api/v1/tokens/operator-one?force=1",
            Some(BOOT),
            r#"{"name":"x"}"#,
        ),
    );
    assert_eq!(r.status, 400, "{}", r.body);
    let r = call(
        &s,
        &req_with(
            "PUT",
            "/api/v1/tokens/operator-one",
            Some(BOOT),
            r#"{"name":"x"}"#,
        ),
    );
    assert_eq!(r.status, 405, "{}", r.body);

    // Nothing changed: names, roles and the audit trail are as they were.
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(BOOT), ""));
    assert!(
        r.body
            .contains(r#""name":"operator-one","role":"operator""#),
        "{}",
        r.body
    );
    assert!(!r.body.contains(r#""name":"x""#), "{}", r.body);
    let r = call(
        &s,
        &req_with(
            "GET",
            "/api/v1/audit/tokens?name=operator-one",
            Some(BOOT),
            "",
        ),
    );
    assert!(r.body.contains(r#""action":"created""#), "{}", r.body);
    assert!(!r.body.contains(r#""action":"renamed""#), "{}", r.body);
}

#[test]
fn admin_creates_a_scoped_token_and_every_response_shows_its_scopes() {
    let s = state();

    // Scopes are stored and returned sorted by name; the creation response
    // carries its one-time value and the scopes.
    let body = r#"{"name":"ci-run","role":"operator","scopes":["workflows","runs"]}"#;
    let r = call(&s, &req_with("POST", "/api/v1/tokens", Some(BOOT), body));
    assert_eq!(r.status, 201, "{}", r.body);
    let value = json_field(&r.body, "token");
    assert_eq!(
        r.body,
        format!(
            r#"{{"name":"ci-run","role":"operator","scopes":["runs","workflows"],"projects":null,"token":"{value}","created_at":"{}","expires_at":null}}"#,
            T0.to_rfc3339()
        )
    );

    // The list carries the sorted scopes and never the value.
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        format!(
            r#"{{"tokens":[{{"name":"ci-run","role":"operator","scopes":["runs","workflows"],"projects":null,"created_at":"{}","expires_at":null,"revoked_at":null}}]}}"#,
            T0.to_rfc3339()
        )
    );
    assert!(!r.body.contains(&value), "{}", r.body);

    // A role change and a rename keep the scopes and show them.
    let r = call(
        &s,
        &req_with(
            "PATCH",
            "/api/v1/tokens/ci-run",
            Some(BOOT),
            r#"{"role":"admin"}"#,
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        format!(
            r#"{{"name":"ci-run","role":"admin","scopes":["runs","workflows"],"projects":null,"created_at":"{}","expires_at":null,"revoked_at":null}}"#,
            T0.to_rfc3339()
        )
    );
    let r = call(
        &s,
        &req_with(
            "PATCH",
            "/api/v1/tokens/ci-run",
            Some(BOOT),
            r#"{"name":"ci-run-2"}"#,
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        format!(
            r#"{{"name":"ci-run-2","role":"admin","scopes":["runs","workflows"],"projects":null,"created_at":"{}","expires_at":null,"revoked_at":null}}"#,
            T0.to_rfc3339()
        )
    );

    // Rotation keeps the scopes on the response and in the list.
    let r = call(
        &s,
        &req_with("POST", "/api/v1/tokens/ci-run-2/rotate", Some(BOOT), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    let rotated = json_field(&r.body, "token");
    assert_ne!(rotated, value);
    assert_eq!(
        r.body,
        format!(
            r#"{{"name":"ci-run-2","role":"admin","scopes":["runs","workflows"],"projects":null,"token":"{rotated}","created_at":"{}","expires_at":null,"rotated_at":"{}"}}"#,
            T0.to_rfc3339(),
            T0.to_rfc3339()
        )
    );
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        format!(
            r#"{{"tokens":[{{"name":"ci-run-2","role":"admin","scopes":["runs","workflows"],"projects":null,"created_at":"{}","expires_at":null,"revoked_at":null}}]}}"#,
            T0.to_rfc3339()
        )
    );
    assert!(
        !r.body.contains(&rotated) && !r.body.contains(&value),
        "{}",
        r.body
    );
}

#[test]
fn scopes_are_validated_on_creation_and_a_refusal_stores_nothing() {
    let s = state();

    // An empty list, an unknown name, a repeated name, a non-string element
    // or a non-array value are refused, naming `scopes`.
    for body in [
        r#"{"name":"a","role":"operator","scopes":[]}"#,
        r#"{"name":"a","role":"operator","scopes":["nope"]}"#,
        r#"{"name":"a","role":"operator","scopes":["runs","runs"]}"#,
        r#"{"name":"a","role":"operator","scopes":["runs",1]}"#,
        r#"{"name":"a","role":"operator","scopes":["runs",null]}"#,
        r#"{"name":"a","role":"operator","scopes":"runs"}"#,
        r#"{"name":"a","role":"operator","scopes":true}"#,
    ] {
        let r = call(&s, &req_with("POST", "/api/v1/tokens", Some(BOOT), body));
        assert_eq!(r.status, 400, "{body}: {}", r.body);
        assert!(
            r.body.contains(r#""code":"invalid_request""#),
            "{body}: {}",
            r.body
        );
        assert!(r.body.contains("scopes"), "{body}: {}", r.body);
    }

    // Nothing was stored or audited by the refusals.
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.body, r#"{"tokens":[]}"#);
    let r = call(&s, &req_with("GET", "/api/v1/audit/tokens", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.body, r#"{"events":[]}"#);

    // Absent and null both mean unscoped.
    for body in [
        r#"{"name":"plain","role":"viewer"}"#,
        r#"{"name":"null-scopes","role":"viewer","scopes":null}"#,
    ] {
        let r = call(&s, &req_with("POST", "/api/v1/tokens", Some(BOOT), body));
        assert_eq!(r.status, 201, "{body}: {}", r.body);
        assert!(r.body.contains(r#""scopes":null"#), "{body}: {}", r.body);
    }
}

#[test]
fn admin_creates_a_project_restricted_token_and_every_response_shows_its_projects() {
    let s = state();

    // Projects are stored and returned sorted by name after any scopes; the
    // creation response carries its one-time value, the scopes and the
    // projects.
    let body = r#"{"name":"ci-qa","role":"operator","scopes":["runs"],"projects":["qa","prod"]}"#;
    let r = call(&s, &req_with("POST", "/api/v1/tokens", Some(BOOT), body));
    assert_eq!(r.status, 201, "{}", r.body);
    let value = json_field(&r.body, "token");
    assert_eq!(
        r.body,
        format!(
            r#"{{"name":"ci-qa","role":"operator","scopes":["runs"],"projects":["prod","qa"],"token":"{value}","created_at":"{}","expires_at":null}}"#,
            T0.to_rfc3339()
        )
    );

    // The list carries the sorted projects and never the value.
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        format!(
            r#"{{"tokens":[{{"name":"ci-qa","role":"operator","scopes":["runs"],"projects":["prod","qa"],"created_at":"{}","expires_at":null,"revoked_at":null}}]}}"#,
            T0.to_rfc3339()
        )
    );
    assert!(!r.body.contains(&value), "{}", r.body);

    // A role change and a rename keep the scopes and the projects.
    let r = call(
        &s,
        &req_with(
            "PATCH",
            "/api/v1/tokens/ci-qa",
            Some(BOOT),
            r#"{"role":"admin"}"#,
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        format!(
            r#"{{"name":"ci-qa","role":"admin","scopes":["runs"],"projects":["prod","qa"],"created_at":"{}","expires_at":null,"revoked_at":null}}"#,
            T0.to_rfc3339()
        )
    );
    let r = call(
        &s,
        &req_with(
            "PATCH",
            "/api/v1/tokens/ci-qa",
            Some(BOOT),
            r#"{"name":"ci-qa-2"}"#,
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        format!(
            r#"{{"name":"ci-qa-2","role":"admin","scopes":["runs"],"projects":["prod","qa"],"created_at":"{}","expires_at":null,"revoked_at":null}}"#,
            T0.to_rfc3339()
        )
    );

    // Rotation keeps the projects on the response and in the list.
    let r = call(
        &s,
        &req_with("POST", "/api/v1/tokens/ci-qa-2/rotate", Some(BOOT), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    let rotated = json_field(&r.body, "token");
    assert_ne!(rotated, value);
    assert_eq!(
        r.body,
        format!(
            r#"{{"name":"ci-qa-2","role":"admin","scopes":["runs"],"projects":["prod","qa"],"token":"{rotated}","created_at":"{}","expires_at":null,"rotated_at":"{}"}}"#,
            T0.to_rfc3339(),
            T0.to_rfc3339()
        )
    );
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        r.body,
        format!(
            r#"{{"tokens":[{{"name":"ci-qa-2","role":"admin","scopes":["runs"],"projects":["prod","qa"],"created_at":"{}","expires_at":null,"revoked_at":null}}]}}"#,
            T0.to_rfc3339()
        )
    );
}

#[test]
fn projects_are_validated_on_creation_and_a_refusal_stores_nothing() {
    let s = state();

    // An empty list, an invalid name, a repeated name, a non-string element
    // or a non-array value are refused, naming `projects`.
    let long_body = format!(
        r#"{{"name":"a","role":"operator","projects":["{}"]}}"#,
        "a".repeat(65)
    );
    for body in [
        r#"{"name":"a","role":"operator","projects":[]}"#.to_owned(),
        r#"{"name":"a","role":"operator","projects":["bad name"]}"#.to_owned(),
        r#"{"name":"a","role":"operator","projects":["a.b"]}"#.to_owned(),
        long_body,
        r#"{"name":"a","role":"operator","projects":["qa","qa"]}"#.to_owned(),
        r#"{"name":"a","role":"operator","projects":["qa",1]}"#.to_owned(),
        r#"{"name":"a","role":"operator","projects":"qa"}"#.to_owned(),
        r#"{"name":"a","role":"operator","projects":true}"#.to_owned(),
    ] {
        let r = call(&s, &req_with("POST", "/api/v1/tokens", Some(BOOT), &body));
        assert_eq!(r.status, 400, "{body}: {}", r.body);
        assert!(
            r.body.contains(r#""code":"invalid_request""#),
            "{body}: {}",
            r.body
        );
        assert!(r.body.contains("projects"), "{body}: {}", r.body);
    }

    // Nothing was stored or audited by the refusals.
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.body, r#"{"tokens":[]}"#);
    let r = call(&s, &req_with("GET", "/api/v1/audit/tokens", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.body, r#"{"events":[]}"#);

    // Absent and null both reach every project.
    for body in [
        r#"{"name":"plain","role":"viewer"}"#,
        r#"{"name":"null-projects","role":"viewer","projects":null}"#,
    ] {
        let r = call(&s, &req_with("POST", "/api/v1/tokens", Some(BOOT), body));
        assert_eq!(r.status, 201, "{body}: {}", r.body);
        assert!(r.body.contains(r#""projects":null"#), "{body}: {}", r.body);
    }
}

/// Create a token with scopes as the bootstrap admin and return its value.
fn create_scoped_token(s: &ApiState, name: &str, role: &str, scopes: &[&str]) -> String {
    let list: Vec<String> = scopes.iter().map(|scope| format!(r#""{scope}""#)).collect();
    let body = format!(
        r#"{{"name":"{name}","role":"{role}","scopes":[{}]}}"#,
        list.join(",")
    );
    let r = call(s, &req_with("POST", "/api/v1/tokens", Some(BOOT), &body));
    assert_eq!(r.status, 201, "{}", r.body);
    json_field(&r.body, "token")
}

#[test]
fn a_scoped_token_is_refused_outside_its_groups_naming_the_group() {
    let s = state();
    let runs_only = create_scoped_token(&s, "runs-only", "operator", &["runs"]);

    // Its own group works.
    let r = call(&s, &req_with("GET", "/api/v1/runs", Some(&runs_only), ""));
    assert_eq!(r.status, 200, "{}", r.body);

    // Every other group is refused, naming the group and changing nothing.
    for (method, target, group) in [
        ("GET", "/api/v1/variables", "variables"),
        ("PUT", "/api/v1/variables/one", "variables"),
        ("GET", "/api/v1/workflows", "workflows"),
        ("POST", "/api/v1/workflows/daily/runs", "workflows"),
        ("GET", "/api/v1/datasets", "datasets"),
        ("POST", "/api/v1/datasets/events", "datasets"),
        ("GET", "/api/v1/workers", "workers"),
        ("GET", "/api/v1/workers/unserved", "workers"),
        ("GET", "/metrics", "metrics"),
    ] {
        let body = if method == "POST" { "{}" } else { "" };
        let r = call(&s, &req_with(method, target, Some(&runs_only), body));
        assert_eq!(r.status, 403, "{method} {target}: {}", r.body);
        assert!(
            r.body.contains(r#""code":"forbidden""#),
            "{method} {target}: {}",
            r.body
        );
        assert!(
            r.body
                .contains(&format!("this token's scopes do not allow {group}")),
            "{method} {target}: {}",
            r.body
        );
    }

    // The refused run was not created.
    let r = call(&s, &req_with("GET", "/api/v1/runs", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.body, r#"{"runs":[]}"#);
}

#[test]
fn the_role_check_runs_before_the_scope_check() {
    let s = state();

    // A viewer token scoped to workflows may read them; a write is refused
    // for its role, with the role message rather than the scope message.
    let viewer = create_scoped_token(&s, "wf-viewer", "viewer", &["workflows"]);
    let r = call(&s, &req_with("GET", "/api/v1/workflows", Some(&viewer), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    let r = call(
        &s,
        &req_with("POST", "/api/v1/workflows/daily/runs", Some(&viewer), "{}"),
    );
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(
        r.body
            .contains("this action needs an operator or admin token"),
        "{}",
        r.body
    );
    assert!(!r.body.contains("scopes do not allow"), "{}", r.body);

    // An operator token scoped to tokens is still not admin.
    let operator = create_scoped_token(&s, "tok-op", "operator", &["tokens"]);
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(&operator), ""));
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(
        r.body.contains("this endpoint needs an admin token"),
        "{}",
        r.body
    );
    assert!(!r.body.contains("scopes do not allow"), "{}", r.body);

    // An admin token scoped to tokens reaches the token endpoints and the
    // audit trail, and nothing else.
    let admin = create_scoped_token(&s, "tok-admin", "admin", &["tokens"]);
    let r = call(&s, &req_with("GET", "/api/v1/tokens", Some(&admin), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    let r = call(
        &s,
        &req_with("GET", "/api/v1/audit/tokens", Some(&admin), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    let r = call(&s, &req_with("GET", "/api/v1/workflows", Some(&admin), ""));
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(
        r.body
            .contains("this token's scopes do not allow workflows"),
        "{}",
        r.body
    );
}

#[test]
fn the_scope_check_runs_before_method_and_query_validation() {
    let s = state();
    let runs_only = create_scoped_token(&s, "runs-only", "operator", &["runs"]);

    // A wrong method in another group is 403, not 405.
    let r = call(
        &s,
        &req_with("PATCH", "/api/v1/workflows", Some(&runs_only), ""),
    );
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(
        r.body
            .contains("this token's scopes do not allow workflows"),
        "{}",
        r.body
    );

    // A bad query in another group is 403, not 400.
    let r = call(
        &s,
        &req_with("GET", "/api/v1/variables?limit=nope", Some(&runs_only), ""),
    );
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(
        r.body
            .contains("this token's scopes do not allow variables"),
        "{}",
        r.body
    );

    // /metrics is behind the scope check before its method check too.
    let r = call(&s, &req_with("POST", "/metrics", Some(&runs_only), ""));
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(
        r.body.contains("this token's scopes do not allow metrics"),
        "{}",
        r.body
    );

    // Inside its group the handler's own checks still answer.
    let r = call(
        &s,
        &req_with("DELETE", "/api/v1/runs", Some(&runs_only), ""),
    );
    assert_eq!(r.status, 405, "{}", r.body);
    let r = call(
        &s,
        &req_with("GET", "/api/v1/attempts/1/logs", Some(&runs_only), ""),
    );
    assert_eq!(r.status, 404, "{}", r.body);
    assert!(r.body.contains(r#""code":"not_found""#), "{}", r.body);
}

#[test]
fn metrics_needs_the_metrics_scope() {
    let s = state();

    // A scoped token with the metrics scope reads the metrics and nothing
    // else; a wrong method is 405 once the group is allowed.
    let metrics_only = create_scoped_token(&s, "metrics", "viewer", &["metrics"]);
    let r = call(&s, &req_with("GET", "/metrics", Some(&metrics_only), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    let r = call(&s, &req_with("POST", "/metrics", Some(&metrics_only), ""));
    assert_eq!(r.status, 405, "{}", r.body);
    let r = call(
        &s,
        &req_with("GET", "/api/v1/runs", Some(&metrics_only), ""),
    );
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(
        r.body.contains("this token's scopes do not allow runs"),
        "{}",
        r.body
    );

    // A scoped token without it is refused; an unscoped one keeps access.
    let viewer = create_scoped_token(&s, "plain-viewer", "viewer", &["runs"]);
    let r = call(&s, &req_with("GET", "/metrics", Some(&viewer), ""));
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(r.body.contains(r#""code":"forbidden""#), "{}", r.body);
    let unscoped = create_token(&s, BOOT, "unscoped-viewer", "viewer");
    let r = call(&s, &req_with("GET", "/metrics", Some(&unscoped), ""));
    assert_eq!(r.status, 200, "{}", r.body);
}

#[test]
fn an_unscoped_token_keeps_its_roles_access_and_an_unknown_path_is_404() {
    let s = state();

    // An unscoped token is decided by its role alone, as before.
    let operator = create_token(&s, BOOT, "operator", "operator");
    for target in [
        "/api/v1/workflows",
        "/api/v1/runs",
        "/api/v1/variables",
        "/api/v1/datasets",
        "/api/v1/workers",
    ] {
        let r = call(&s, &req_with("GET", target, Some(&operator), ""));
        assert_eq!(r.status, 200, "{target}: {}", r.body);
    }

    // A scoped token on a path that matches no group or route is 404.
    let runs_only = create_scoped_token(&s, "runs-only", "operator", &["runs"]);
    for target in ["/api/v1/nope", "/api/v1/attempts/1/bogus"] {
        let r = call(&s, &req_with("GET", target, Some(&runs_only), ""));
        assert_eq!(r.status, 404, "{target}: {}", r.body);
        assert!(
            r.body.contains(r#""code":"not_found""#),
            "{target}: {}",
            r.body
        );
    }
}

// ---- RF-105 part 8: project permissions (ADR-035) ----

const LOAD_A: &str = "version: 1\nname: load-a\nproject: alpha\ntasks:\n  w:\n    command: [\"true\"]\n    produces: [warehouse/orders]\n";
const LOAD_B: &str = "version: 1\nname: load-b\nproject: beta\ntasks:\n  w:\n    command: [\"true\"]\n    produces: [billing/invoices]\n";
const REPORT_A: &str = "version: 1\nname: report-a\nproject: alpha\ntrigger: { datasets: [warehouse/orders], mode: all }\ntasks:\n  b:\n    command: [\"true\"]\n";
const REPORT_B: &str = "version: 1\nname: report-b\nproject: beta\ntrigger: { datasets: [billing/invoices], mode: all }\ntasks:\n  b:\n    command: [\"true\"]\n";

/// Create a token restricted to some projects as the bootstrap admin and
/// return its one-time value.
fn create_project_token(s: &ApiState, name: &str, role: &str, projects: &[&str]) -> String {
    let list: Vec<String> = projects.iter().map(|p| format!(r#""{p}""#)).collect();
    let body = format!(
        r#"{{"name":"{name}","role":"{role}","projects":[{}]}}"#,
        list.join(",")
    );
    let r = call(s, &req_with("POST", "/api/v1/tokens", Some(BOOT), &body));
    assert_eq!(r.status, 201, "{}", r.body);
    json_field(&r.body, "token")
}

/// The `name` (or `workflow`) of every item in the array `field` of a body.
fn item_names(body: &str, field: &str) -> Vec<String> {
    let doc = Json::parse(body).unwrap();
    let Some(Json::Array(items)) = doc.get(field) else {
        panic!("{field} is not an array in {body}");
    };
    items
        .iter()
        .map(|i| match i.get("name").or_else(|| i.get("workflow")) {
            Some(Json::String(s)) => s.clone(),
            other => panic!("{field} item has no name in {body}: {other:?}"),
        })
        .collect()
}

/// Two pipelines, one per project, each producing one dataset, and one
/// dataset trigger per project on its own project's dataset.
fn two_project_state() -> ApiState {
    use rustflow_scheduler::register_dataset_trigger;
    use std::collections::BTreeMap;

    let s = ApiState::new(Store::open_for_tests().unwrap(), Token::new(BOOT).unwrap());
    let mut w = BTreeMap::new();
    for (name, text) in [
        ("load-a", LOAD_A),
        ("load-b", LOAD_B),
        ("report-a", REPORT_A),
        ("report-b", REPORT_B),
    ] {
        w.insert(name.to_owned(), text.to_owned());
    }
    s.set_workflows(w);
    s.with_store(|st| {
        register_dataset_trigger(st, REPORT_A, T0).unwrap();
        register_dataset_trigger(st, REPORT_B, T0).unwrap();
    });
    s
}

/// Trigger a run of `workflow` as the bootstrap token and take its single
/// task to success, which records the task's produced dataset events.
fn produce(s: &ApiState, workflow: &str) -> String {
    use rustflow_scheduler::{AttemptEnd, record_result, tick};

    let r = call(
        s,
        &req_with(
            "POST",
            &format!("/api/v1/workflows/{workflow}/runs"),
            Some(BOOT),
            "",
        ),
    );
    assert_eq!(r.status, 201, "{workflow}: {}", r.body);
    let run_id = json_field(&r.body, "run_id");
    let id = run_id.clone();
    s.with_store(|st| {
        tick(st, T0).unwrap();
        let c = st
            .claim(&id, "w", "w1", UnixMillis(T0.0 + 60_000), T0)
            .unwrap();
        record_result(st, c.attempt_id, c.fence, &AttemptEnd::Exited(0), T0).unwrap();
    });
    run_id
}

#[test]
fn a_project_restricted_token_sees_only_its_projects_datasets_and_triggers() {
    let s = two_project_state();
    produce(&s, "load-a");
    produce(&s, "load-b");
    // An external event belongs to no project and stays visible to all.
    let r = call(
        &s,
        &req_with(
            "POST",
            "/api/v1/datasets/events",
            Some(BOOT),
            r#"{"dataset":"external/thing"}"#,
        ),
    );
    assert_eq!(r.status, 201, "{}", r.body);

    // An unrestricted token is unchanged: every dataset, event and trigger.
    let r = call(&s, &req_with("GET", "/api/v1/datasets", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        item_names(&r.body, "datasets"),
        ["billing/invoices", "external/thing", "warehouse/orders"]
    );
    assert_eq!(item_names(&r.body, "triggers"), ["report-a", "report-b"]);
    let full = r.body;

    // Alpha sees its own project's dataset and the external one, and only
    // its own trigger; beta's events are invisible to it.
    let alpha = create_project_token(&s, "alpha-viewer", "viewer", &["alpha"]);
    let r = call(&s, &req_with("GET", "/api/v1/datasets", Some(&alpha), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        item_names(&r.body, "datasets"),
        ["external/thing", "warehouse/orders"]
    );
    assert_eq!(item_names(&r.body, "triggers"), ["report-a"]);
    assert!(!r.body.contains("billing/invoices"), "{}", r.body);
    assert!(!r.body.contains("report-b"), "{}", r.body);
    assert!(
        r.body
            .contains(r#""name":"warehouse/orders","events":1,"last":{"event_id":"#),
        "{}",
        r.body
    );
    assert!(r.body.contains(r#""workflow":"load-a""#), "{}", r.body);
    assert!(
        r.body.contains(r#""updated":["warehouse/orders"]"#),
        "{}",
        r.body
    );

    // Beta is the mirror image.
    let beta = create_project_token(&s, "beta-viewer", "viewer", &["beta"]);
    let r = call(&s, &req_with("GET", "/api/v1/datasets", Some(&beta), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        item_names(&r.body, "datasets"),
        ["billing/invoices", "external/thing"]
    );
    assert_eq!(item_names(&r.body, "triggers"), ["report-b"]);
    assert!(!r.body.contains("warehouse/orders"), "{}", r.body);

    // A project with no events or triggers still sees external events only.
    let gamma = create_project_token(&s, "gamma-viewer", "viewer", &["gamma"]);
    let r = call(&s, &req_with("GET", "/api/v1/datasets", Some(&gamma), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(item_names(&r.body, "datasets"), ["external/thing"]);
    assert_eq!(item_names(&r.body, "triggers"), Vec::<String>::new());
    // The external event has no producing workflow.
    let doc = Json::parse(&r.body).unwrap();
    let Some(Json::Array(items)) = doc.get("datasets") else {
        panic!("datasets is not an array: {}", r.body);
    };
    let last = items[0].get("last").unwrap();
    assert_eq!(last.get("workflow"), Some(&Json::Null), "{}", r.body);
    assert_eq!(last.get("run_id"), Some(&Json::Null), "{}", r.body);
    // Its view is a subset of the unrestricted one and nothing of beta's leaks.
    assert!(full.contains(r#""name":"external/thing""#), "{full}");

    // Listing is filtered, not refused, for every restricted token.
    let viewer_all = create_project_token(&s, "all-viewer", "viewer", &["alpha", "beta"]);
    let r = call(
        &s,
        &req_with("GET", "/api/v1/datasets", Some(&viewer_all), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        item_names(&r.body, "datasets"),
        ["billing/invoices", "external/thing", "warehouse/orders"]
    );
    assert_eq!(item_names(&r.body, "triggers"), ["report-a", "report-b"]);
    assert_eq!(r.body, full);
}

#[test]
fn a_project_restricted_token_cannot_post_dataset_events() {
    let s = state();
    let alpha_ops = create_project_token(&s, "alpha-ops", "operator", &["alpha"]);
    let body = r#"{"dataset":"warehouse/orders"}"#;

    let r = call(
        &s,
        &req_with("POST", "/api/v1/datasets/events", Some(&alpha_ops), body),
    );
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(r.body.contains(r#""code":"forbidden""#), "{}", r.body);
    assert!(
        r.body
            .contains("this token's projects do not allow dataset events"),
        "{}",
        r.body
    );
    // Nothing was recorded.
    let r = call(&s, &req_with("GET", "/api/v1/datasets", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.body, r#"{"datasets":[],"triggers":[]}"#);

    // A wrong method is still 405 for a restricted token.
    let r = call(
        &s,
        &req_with("GET", "/api/v1/datasets/events", Some(&alpha_ops), ""),
    );
    assert_eq!(r.status, 405, "{}", r.body);

    // The order is role, then scope, then project: the role message wins
    // over the project refusal for a viewer, the scope message over the
    // project refusal for an operator scoped elsewhere.
    let alpha_viewer = create_project_token(&s, "alpha-viewer", "viewer", &["alpha"]);
    let r = call(
        &s,
        &req_with("POST", "/api/v1/datasets/events", Some(&alpha_viewer), body),
    );
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(
        r.body
            .contains("this action needs an operator or admin token"),
        "{}",
        r.body
    );
    assert!(!r.body.contains("projects do not allow"), "{}", r.body);

    let create =
        r#"{"name":"wf-only","role":"operator","scopes":["workflows"],"projects":["alpha"]}"#;
    let r = call(&s, &req_with("POST", "/api/v1/tokens", Some(BOOT), create));
    assert_eq!(r.status, 201, "{}", r.body);
    let wf_only = json_field(&r.body, "token");
    let r = call(
        &s,
        &req_with("POST", "/api/v1/datasets/events", Some(&wf_only), body),
    );
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(
        r.body.contains("this token's scopes do not allow datasets"),
        "{}",
        r.body
    );
    assert!(!r.body.contains("projects do not allow"), "{}", r.body);

    // An unrestricted operator token posts as before.
    let plain = create_token(&s, BOOT, "plain-ops", "operator");
    let r = call(
        &s,
        &req_with("POST", "/api/v1/datasets/events", Some(&plain), body),
    );
    assert_eq!(r.status, 201, "{}", r.body);
    assert!(
        r.body.contains(r#""dataset":"warehouse/orders""#),
        "{}",
        r.body
    );
    assert!(r.body.contains(r#""workflow":null"#), "{}", r.body);

    // A restricted token still reads the list (filtered), never 403.
    let r = call(
        &s,
        &req_with("GET", "/api/v1/datasets", Some(&alpha_ops), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(item_names(&r.body, "datasets"), ["warehouse/orders"]);
}

const ALPHA_ETL: &str = "version: 1\nname: alpha-etl\nproject: alpha\nschedule: \"0 0 * * *\"\ntimezone: UTC\nstart_date: \"2020-01-01\"\ntasks:\n  w:\n    command: [\"true\"]\n";
const BETA_ETL: &str = "version: 1\nname: beta-etl\nproject: beta\nschedule: \"0 0 * * *\"\ntimezone: UTC\nstart_date: \"2020-01-01\"\ntasks:\n  w:\n    command: [\"true\"]\n";
const PLAIN_ETL: &str = "version: 1\nname: plain-etl\nschedule: \"0 0 * * *\"\ntimezone: UTC\nstart_date: \"2020-01-01\"\ntasks:\n  w:\n    command: [\"true\"]\n";

/// Three scheduled pipelines: one in project alpha, one in beta and one
/// without a project label (so in `default`), each with its schedule
/// registered.
fn workflow_project_state() -> ApiState {
    use rustflow_scheduler::register_schedule;
    use std::collections::BTreeMap;

    let mut store = Store::open_for_tests().unwrap();
    for text in [ALPHA_ETL, BETA_ETL, PLAIN_ETL] {
        register_schedule(&mut store, text, T0).unwrap();
    }
    let s = ApiState::new(store, Token::new(BOOT).unwrap());
    let mut w = BTreeMap::new();
    for (name, text) in [
        ("alpha-etl", ALPHA_ETL),
        ("beta-etl", BETA_ETL),
        ("plain-etl", PLAIN_ETL),
    ] {
        w.insert(name.to_owned(), text.to_owned());
    }
    s.set_workflows(w);
    s
}

#[test]
fn a_project_restricted_token_lists_and_reads_only_its_projects_workflows() {
    let s = workflow_project_state();

    // An unrestricted token sees every workflow, each carrying its project
    // after its name; a pipeline without the label is in `default`.
    let r = call(&s, &req_with("GET", "/api/v1/workflows", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        item_names(&r.body, "workflows"),
        ["alpha-etl", "beta-etl", "plain-etl"]
    );
    assert!(
        r.body.contains(r#""name":"alpha-etl","project":"alpha","#),
        "{}",
        r.body
    );
    assert!(
        r.body
            .contains(r#""name":"plain-etl","project":"default","#),
        "{}",
        r.body
    );

    // Alpha lists its own workflow only.
    let alpha = create_project_token(&s, "alpha-viewer", "viewer", &["alpha"]);
    let r = call(&s, &req_with("GET", "/api/v1/workflows", Some(&alpha), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(item_names(&r.body, "workflows"), ["alpha-etl"]);
    assert!(!r.body.contains("beta-etl"), "{}", r.body);
    assert!(!r.body.contains("plain-etl"), "{}", r.body);

    // A project with no workflows lists none, not a refusal.
    let gamma = create_project_token(&s, "gamma-viewer", "viewer", &["gamma"]);
    let r = call(&s, &req_with("GET", "/api/v1/workflows", Some(&gamma), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.body, r#"{"workflows":[]}"#);

    // A token allowing two projects sees those two.
    let both = create_project_token(&s, "both-viewer", "viewer", &["alpha", "default"]);
    let r = call(&s, &req_with("GET", "/api/v1/workflows", Some(&both), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(item_names(&r.body, "workflows"), ["alpha-etl", "plain-etl"]);

    // The detail of an allowed workflow is served with its project.
    let r = call(
        &s,
        &req_with("GET", "/api/v1/workflows/alpha-etl", Some(&alpha), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(r.body.contains(r#""project":"alpha""#), "{}", r.body);

    // A known workflow in another project is 403 forbidden naming its
    // project; an unknown name stays 404.
    for (name, project) in [("beta-etl", "beta"), ("plain-etl", "default")] {
        let r = call(
            &s,
            &req_with(
                "GET",
                &format!("/api/v1/workflows/{name}"),
                Some(&alpha),
                "",
            ),
        );
        assert_eq!(r.status, 403, "{name}: {}", r.body);
        assert!(
            r.body.contains(r#""code":"forbidden""#),
            "{name}: {}",
            r.body
        );
        assert!(
            r.body
                .contains(&format!("this token's projects do not allow {project}")),
            "{name}: {}",
            r.body
        );
    }
    let r = call(
        &s,
        &req_with("GET", "/api/v1/workflows/nope", Some(&alpha), ""),
    );
    assert_eq!(r.status, 404, "{}", r.body);

    // Unrestricted tokens read every detail as before.
    let r = call(
        &s,
        &req_with("GET", "/api/v1/workflows/beta-etl", Some(BOOT), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(r.body.contains(r#""project":"beta""#), "{}", r.body);
}

#[test]
fn a_project_restricted_token_changes_nothing_outside_its_projects() {
    let s = workflow_project_state();
    let alpha_ops = create_project_token(&s, "alpha-ops", "operator", &["alpha"]);

    // Triggering another project's workflow is 403 naming its project and
    // records no run.
    let r = call(
        &s,
        &req_with(
            "POST",
            "/api/v1/workflows/beta-etl/runs",
            Some(&alpha_ops),
            "",
        ),
    );
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(
        r.body.contains("this token's projects do not allow beta"),
        "{}",
        r.body
    );
    let r = call(&s, &req_with("GET", "/api/v1/runs", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.body, r#"{"runs":[]}"#);

    // Its own project starts runs as before.
    let r = call(
        &s,
        &req_with(
            "POST",
            "/api/v1/workflows/alpha-etl/runs",
            Some(&alpha_ops),
            "",
        ),
    );
    assert_eq!(r.status, 201, "{}", r.body);

    // Pausing and resuming another project's workflow are refused and
    // change nothing.
    for action in ["pause", "resume"] {
        let r = call(
            &s,
            &req_with(
                "POST",
                &format!("/api/v1/workflows/beta-etl/{action}"),
                Some(&alpha_ops),
                "",
            ),
        );
        assert_eq!(r.status, 403, "{action}: {}", r.body);
        assert!(
            r.body.contains("this token's projects do not allow beta"),
            "{action}: {}",
            r.body
        );
    }
    assert!(!s.with_store(|st| st.schedule("beta-etl").unwrap().unwrap().paused));

    // Pausing and resuming its own project's workflow still works.
    let r = call(
        &s,
        &req_with(
            "POST",
            "/api/v1/workflows/alpha-etl/pause",
            Some(&alpha_ops),
            "",
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(r.body.contains(r#""changed":true"#), "{}", r.body);
    assert!(s.with_store(|st| st.schedule("alpha-etl").unwrap().unwrap().paused));
    let r = call(
        &s,
        &req_with(
            "POST",
            "/api/v1/workflows/alpha-etl/resume",
            Some(&alpha_ops),
            "",
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);

    // Backfilling another project's workflow is refused and creates nothing.
    let body = r#"{"from":"2020-01-02","to":"2020-01-03"}"#;
    let r = call(
        &s,
        &req_with(
            "POST",
            "/api/v1/workflows/beta-etl/backfill",
            Some(&alpha_ops),
            body,
        ),
    );
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(
        r.body.contains("this token's projects do not allow beta"),
        "{}",
        r.body
    );
    assert!(
        s.with_store(|st| st.runs(Some("beta-etl"), 100))
            .unwrap()
            .is_empty()
    );
    // The same request on its own project is accepted.
    let r = call(
        &s,
        &req_with(
            "POST",
            "/api/v1/workflows/alpha-etl/backfill",
            Some(&alpha_ops),
            body,
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(r.body.contains(r#""workflow":"alpha-etl""#), "{}", r.body);
    // The refused backfill created nothing for beta either.
    assert!(
        s.with_store(|st| st.runs(Some("beta-etl"), 100))
            .unwrap()
            .is_empty()
    );

    // An unknown workflow keeps its 404 for a run.
    let r = call(
        &s,
        &req_with("POST", "/api/v1/workflows/nope/runs", Some(&alpha_ops), ""),
    );
    assert_eq!(r.status, 404, "{}", r.body);

    // The order is authentication, role, scope, then project.
    let r = call(
        &s,
        &req_with("POST", "/api/v1/workflows/beta-etl/runs", None, ""),
    );
    assert_eq!(r.status, 401, "{}", r.body);

    let alpha_viewer = create_project_token(&s, "alpha-viewer", "viewer", &["alpha"]);
    let r = call(
        &s,
        &req_with(
            "POST",
            "/api/v1/workflows/beta-etl/runs",
            Some(&alpha_viewer),
            "",
        ),
    );
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(
        r.body
            .contains("this action needs an operator or admin token"),
        "{}",
        r.body
    );
    assert!(!r.body.contains("projects do not allow"), "{}", r.body);

    let scoped = r#"{"name":"runs-only","role":"operator","scopes":["runs"],"projects":["alpha"]}"#;
    let r = call(&s, &req_with("POST", "/api/v1/tokens", Some(BOOT), scoped));
    assert_eq!(r.status, 201, "{}", r.body);
    let runs_only = json_field(&r.body, "token");
    let r = call(
        &s,
        &req_with("GET", "/api/v1/workflows/beta-etl", Some(&runs_only), ""),
    );
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(
        r.body
            .contains("this token's scopes do not allow workflows"),
        "{}",
        r.body
    );
    assert!(!r.body.contains("projects do not allow"), "{}", r.body);
}

// ---- RF-105 part 8: project checks on the run routes (ADR-035) ----

/// Three manual pipelines, one per project (alpha, beta and the unlabeled
/// default), each loaded with its single task `w`.
fn run_project_state() -> ApiState {
    use std::collections::BTreeMap;

    let s = ApiState::new(Store::open_for_tests().unwrap(), Token::new(BOOT).unwrap());
    let mut w = BTreeMap::new();
    for (name, text) in [
        ("alpha-etl", ALPHA_ETL),
        ("beta-etl", BETA_ETL),
        ("plain-etl", PLAIN_ETL),
    ] {
        w.insert(name.to_owned(), text.to_owned());
    }
    s.set_workflows(w);
    s
}

/// Start a manual run of `workflow` as the bootstrap token, claim its task
/// `w` (so the run has one attempt) and, when `review` is set, fail that
/// attempt so the scheduler leaves the task in `needs_review`. Returns the
/// run ID and the attempt ID.
fn project_run(s: &ApiState, workflow: &str, review: bool) -> (String, i64) {
    use rustflow_scheduler::{AttemptEnd, record_result, tick};

    let r = call(
        s,
        &req_with(
            "POST",
            &format!("/api/v1/workflows/{workflow}/runs"),
            Some(BOOT),
            "",
        ),
    );
    assert_eq!(r.status, 201, "{workflow}: {}", r.body);
    let run_id = json_field(&r.body, "run_id");
    let id = run_id.clone();
    let attempt = s.with_store(|st| {
        tick(st, T0).unwrap();
        let c = st
            .claim(&id, "w", "w1", UnixMillis(T0.0 + 60_000), T0)
            .unwrap();
        if review {
            record_result(
                st,
                c.attempt_id,
                c.fence,
                &AttemptEnd::Unknown("lost".into()),
                T0,
            )
            .unwrap();
            tick(st, T0).unwrap();
        }
        c.attempt_id
    });
    (run_id, attempt)
}

/// The `run_id` of every item in the `runs` array of a body.
fn run_ids(body: &str) -> Vec<String> {
    let doc = Json::parse(body).unwrap();
    let Some(Json::Array(items)) = doc.get("runs") else {
        panic!("runs is not an array in {body}");
    };
    items
        .iter()
        .map(|i| match i.get("run_id") {
            Some(Json::String(s)) => s.clone(),
            other => panic!("runs item has no run_id in {body}: {other:?}"),
        })
        .collect()
}

#[test]
fn a_project_restricted_token_lists_and_reads_only_its_projects_runs() {
    let s = run_project_state();
    let (alpha_run, _) = project_run(&s, "alpha-etl", false);
    let (beta_run, beta_attempt) = project_run(&s, "beta-etl", true);
    let (plain_run, _) = project_run(&s, "plain-etl", false);

    // An unrestricted token lists every run.
    let r = call(&s, &req_with("GET", "/api/v1/runs", Some(BOOT), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    let mut got = run_ids(&r.body);
    got.sort();
    let mut want = vec![alpha_run.clone(), beta_run.clone(), plain_run.clone()];
    want.sort();
    assert_eq!(got, want);

    // A token restricted to alpha lists only alpha's run.
    let alpha = create_project_token(&s, "runs-alpha-viewer", "viewer", &["alpha"]);
    let r = call(&s, &req_with("GET", "/api/v1/runs", Some(&alpha), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(run_ids(&r.body), vec![alpha_run.clone()]);
    assert!(!r.body.contains(&beta_run), "{}", r.body);
    assert!(!r.body.contains(&plain_run), "{}", r.body);

    // A project with no run lists none, not a refusal.
    let gamma = create_project_token(&s, "runs-gamma-viewer", "viewer", &["gamma"]);
    let r = call(&s, &req_with("GET", "/api/v1/runs", Some(&gamma), ""));
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.body, r#"{"runs":[]}"#);

    // `?workflow` naming its own project's workflow lists its runs.
    let r = call(
        &s,
        &req_with("GET", "/api/v1/runs?workflow=alpha-etl", Some(&alpha), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(run_ids(&r.body), vec![alpha_run.clone()]);

    // `?workflow` naming another project's workflow is refused naming its
    // project.
    for (workflow, project) in [("beta-etl", "beta"), ("plain-etl", "default")] {
        let r = call(
            &s,
            &req_with(
                "GET",
                &format!("/api/v1/runs?workflow={workflow}"),
                Some(&alpha),
                "",
            ),
        );
        assert_eq!(r.status, 403, "{workflow}: {}", r.body);
        assert!(
            r.body.contains(r#""code":"forbidden""#),
            "{workflow}: {}",
            r.body
        );
        assert!(
            r.body
                .contains(&format!("this token's projects do not allow {project}")),
            "{workflow}: {}",
            r.body
        );
    }

    // An unknown workflow keeps the empty list the API answers today.
    let r = call(
        &s,
        &req_with("GET", "/api/v1/runs?workflow=nope", Some(&alpha), ""),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.body, r#"{"runs":[]}"#);

    // Reading another project's run, its graph, tasks and task output is
    // refused naming its project; its own run is served.
    for target in [
        format!("/api/v1/runs/{beta_run}"),
        format!("/api/v1/runs/{beta_run}/graph"),
        format!("/api/v1/runs/{beta_run}/tasks"),
        format!("/api/v1/runs/{beta_run}/tasks/w/output"),
    ] {
        let r = call(&s, &req_with("GET", &target, Some(&alpha), ""));
        assert_eq!(r.status, 403, "{target}: {}", r.body);
        assert!(
            r.body.contains("this token's projects do not allow beta"),
            "{target}: {}",
            r.body
        );
    }
    for target in [
        format!("/api/v1/runs/{alpha_run}"),
        format!("/api/v1/runs/{alpha_run}/graph"),
        format!("/api/v1/runs/{alpha_run}/tasks"),
        format!("/api/v1/runs/{alpha_run}/tasks/w/output"),
    ] {
        let r = call(&s, &req_with("GET", &target, Some(&alpha), ""));
        assert_eq!(r.status, 200, "{target}: {}", r.body);
    }

    // An unknown run keeps its 404 for a restricted token.
    for target in [
        "/api/v1/runs/nope".to_owned(),
        "/api/v1/runs/nope/tasks".to_owned(),
    ] {
        let r = call(&s, &req_with("GET", &target, Some(&alpha), ""));
        assert_eq!(r.status, 404, "{target}: {}", r.body);
    }

    // Another project's attempt logs are refused naming its project; its
    // own project's logs are served; an unknown attempt stays 404.
    let beta = create_project_token(&s, "runs-beta-viewer", "viewer", &["beta"]);
    let r = call(
        &s,
        &req_with(
            "GET",
            &format!("/api/v1/attempts/{beta_attempt}/logs"),
            Some(&alpha),
            "",
        ),
    );
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(
        r.body.contains("this token's projects do not allow beta"),
        "{}",
        r.body
    );
    let r = call(
        &s,
        &req_with(
            "GET",
            &format!("/api/v1/attempts/{beta_attempt}/logs"),
            Some(&beta),
            "",
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    let r = call(
        &s,
        &req_with("GET", "/api/v1/attempts/999999/logs", Some(&alpha), ""),
    );
    assert_eq!(r.status, 404, "{}", r.body);
}

#[test]
fn a_project_restricted_token_changes_nothing_on_runs_outside_its_projects() {
    let s = run_project_state();
    let (alpha_run, _) = project_run(&s, "alpha-etl", false);
    let (beta_run, _) = project_run(&s, "beta-etl", true);
    let alpha_ops = create_project_token(&s, "runs-alpha-ops", "operator", &["alpha"]);
    let beta_ops = create_project_token(&s, "runs-beta-ops", "operator", &["beta"]);

    // Cancelling another project's run is refused naming its project and
    // marks nothing for cancellation.
    let r = call(
        &s,
        &req_with(
            "POST",
            &format!("/api/v1/runs/{beta_run}/cancel"),
            Some(&alpha_ops),
            "",
        ),
    );
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(
        r.body.contains("this token's projects do not allow beta"),
        "{}",
        r.body
    );
    assert!(
        !s.with_store(|st| st.run(&beta_run).unwrap().unwrap().cancel_requested),
        "the run was marked for cancellation"
    );

    // Deciding a task of another project's run is refused naming its project
    // and leaves the task in needs_review.
    for action in ["retry", "mark-succeeded", "mark-failed"] {
        let r = call(
            &s,
            &req_with(
                "POST",
                &format!("/api/v1/runs/{beta_run}/tasks/w/{action}"),
                Some(&alpha_ops),
                "",
            ),
        );
        assert_eq!(r.status, 403, "{action}: {}", r.body);
        assert!(
            r.body.contains("this token's projects do not allow beta"),
            "{action}: {}",
            r.body
        );
    }
    assert_eq!(
        s.with_store(|st| st.task(&beta_run, "w").unwrap().unwrap().state),
        rustflow_core::TaskState::NeedsReview
    );

    // Its own project's run is cancelled and another project's own token
    // decides its task as before.
    let r = call(
        &s,
        &req_with(
            "POST",
            &format!("/api/v1/runs/{alpha_run}/cancel"),
            Some(&alpha_ops),
            "",
        ),
    );
    assert_eq!(r.status, 202, "{}", r.body);
    let r = call(
        &s,
        &req_with(
            "POST",
            &format!("/api/v1/runs/{beta_run}/tasks/w/mark-succeeded"),
            Some(&beta_ops),
            "",
        ),
    );
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        s.with_store(|st| st.task(&beta_run, "w").unwrap().unwrap().state),
        rustflow_core::TaskState::Succeeded
    );

    // The order is authentication, role, scope, then project.
    let r = call(
        &s,
        &req_with("POST", &format!("/api/v1/runs/{beta_run}/cancel"), None, ""),
    );
    assert_eq!(r.status, 401, "{}", r.body);

    let alpha_viewer = create_project_token(&s, "runs-alpha-viewer", "viewer", &["alpha"]);
    let r = call(
        &s,
        &req_with(
            "POST",
            &format!("/api/v1/runs/{beta_run}/cancel"),
            Some(&alpha_viewer),
            "",
        ),
    );
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(
        r.body
            .contains("this action needs an operator or admin token"),
        "{}",
        r.body
    );
    assert!(!r.body.contains("projects do not allow"), "{}", r.body);

    // A scoped token missing the `runs` group is refused for the scope
    // before the project check.
    let scoped =
        r#"{"name":"runs-wf-only","role":"operator","scopes":["workflows"],"projects":["alpha"]}"#;
    let r = call(&s, &req_with("POST", "/api/v1/tokens", Some(BOOT), scoped));
    assert_eq!(r.status, 201, "{}", r.body);
    let wf_only = json_field(&r.body, "token");
    let r = call(
        &s,
        &req_with(
            "GET",
            &format!("/api/v1/runs/{beta_run}/tasks"),
            Some(&wf_only),
            "",
        ),
    );
    assert_eq!(r.status, 403, "{}", r.body);
    assert!(
        r.body.contains("this token's scopes do not allow runs"),
        "{}",
        r.body
    );
    assert!(!r.body.contains("projects do not allow"), "{}", r.body);
}
