//! RF-105 part 8: the optional `project` label in the pipeline schema.
//! See specs/RF-105-auth-and-roles.md and docs/adr/ADR-035-project-permissions.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::MAX_PROJECT_NAME_LEN;
use rustflow_dag::{DiagnosticKind as K, Diagnostics, load_pipeline};

fn errors(yaml: &str) -> Diagnostics {
    match load_pipeline(yaml) {
        Ok(spec) => panic!("expected diagnostics, decoded {spec:?}"),
        Err(d) => d,
    }
}

fn assert_has(d: &Diagnostics, kind: K, path: &str) {
    assert!(
        d.iter().any(|x| x.kind == kind && x.path == path),
        "expected {kind:?} at `{path}`, got:\n{d}"
    );
}

fn base(extra: &str) -> String {
    format!("version: 1\nname: p\n{extra}tasks:\n  a:\n    command: [\"true\"]\n")
}

#[test]
fn project_defaults_to_default_when_absent() {
    let spec = load_pipeline(&base("")).unwrap();
    assert_eq!(spec.project, "default");
}

#[test]
fn project_accepts_the_token_name_rule() {
    for value in [
        "default".to_owned(),
        "Team_1-prod".to_owned(),
        "a".repeat(MAX_PROJECT_NAME_LEN),
        "0".to_owned(),
        "-_".to_owned(),
    ] {
        let spec = load_pipeline(&base(&format!("project: \"{value}\"\n"))).unwrap();
        assert_eq!(spec.project, value);
    }
}

#[test]
fn an_invalid_project_is_a_schema_diagnostic_that_names_project() {
    for value in [
        "has space".to_owned(),
        "dot.name".to_owned(),
        "slash/name".to_owned(),
        "next\\nline".to_owned(),
        "a".repeat(MAX_PROJECT_NAME_LEN + 1),
    ] {
        let d = errors(&base(&format!("project: \"{value}\"\n")));
        assert_has(&d, K::InvalidValue, "project");
    }
    let d = errors(&base("project: \"\"\n"));
    assert_has(&d, K::InvalidValue, "project");
}

#[test]
fn project_must_be_a_string() {
    for value in ["3", "true", "[a]", "{a: b}"] {
        let d = errors(&base(&format!("project: {value}\n")));
        assert_has(&d, K::InvalidType, "project");
    }
}
