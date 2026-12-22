//! RF-003: the pipeline-level `run_timeout_seconds` field.
//! See specs/RF-003-run-persistence.md and docs/adr/ADR-027-run-timeout.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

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

#[test]
fn run_timeout_seconds_is_optional_and_decoded() {
    let spec = load_pipeline(
        "version: 1\nname: p\nrun_timeout_seconds: 3600\ntasks:\n  a:\n    command: [\"true\"]\n",
    )
    .expect("valid");
    assert_eq!(spec.run_timeout_seconds, Some(3600));

    let spec = load_pipeline("version: 1\nname: p\ntasks:\n  a:\n    command: [\"true\"]\n")
        .expect("valid");
    assert_eq!(spec.run_timeout_seconds, None);
}

#[test]
fn run_timeout_seconds_needs_a_positive_integer() {
    let cases = [
        ("run_timeout_seconds: 0", K::InvalidValue),
        ("run_timeout_seconds: -5", K::InvalidValue),
        ("run_timeout_seconds: \"60\"", K::InvalidType),
        ("run_timeout_seconds: 1.5", K::InvalidType),
    ];
    for (line, kind) in cases {
        let yaml = format!("version: 1\nname: p\n{line}\ntasks:\n  a:\n    command: [\"true\"]\n");
        let d = errors(&yaml);
        assert_has(&d, kind, "run_timeout_seconds");
    }
}
