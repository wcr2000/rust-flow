//! RF-115: pipeline-level task defaults and limit fields.
//! See specs/RF-115-concurrency-and-defaults.md.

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
fn defaults_apply_and_task_values_win() {
    let spec = load_pipeline(
        r#"
version: 1
name: p
max_active_runs: 1
defaults:
  max_attempts: 3
  retry_delay_seconds: 30
  timeout_seconds: 600
  idempotent: true
tasks:
  a:
    command: ["true"]
    max_concurrency: 4
  b:
    command: ["true"]
    depends_on: [a]
    max_attempts: 1
    timeout_seconds: 5
    idempotent: false
"#,
    )
    .expect("valid");
    assert_eq!(spec.max_active_runs, Some(1));
    assert_eq!(spec.defaults.max_attempts, Some(3));
    let a = &spec.tasks["a"];
    assert_eq!(a.max_attempts, Some(3));
    assert_eq!(a.retry_delay_seconds, Some(30));
    assert_eq!(a.timeout_seconds, Some(600));
    assert!(a.idempotent);
    assert_eq!(a.max_concurrency, Some(4));
    let b = &spec.tasks["b"];
    assert_eq!(b.max_attempts, Some(1));
    assert_eq!(b.retry_delay_seconds, Some(30));
    assert_eq!(b.timeout_seconds, Some(5));
    assert!(!b.idempotent);
    assert_eq!(b.max_concurrency, None);
}

#[test]
fn no_defaults_and_no_limits_is_the_old_behavior() {
    let spec = load_pipeline("version: 1\nname: p\ntasks:\n  a:\n    command: [\"true\"]\n")
        .expect("valid");
    assert_eq!(spec.max_active_runs, None);
    assert_eq!(spec.defaults, Default::default());
    let a = &spec.tasks["a"];
    assert_eq!(a.max_attempts, None);
    assert!(!a.idempotent);
    assert_eq!(a.max_concurrency, None);
}

#[test]
fn invalid_limits_and_defaults_are_reported_with_paths() {
    let d = errors(
        r#"
version: 1
name: p
max_active_runs: 0
defaults:
  max_attempts: 0
  idempotent: "yes"
  retries: 2
tasks:
  a:
    command: ["true"]
    max_concurrency: 0
  b:
    command: ["true"]
    max_concurrency: "x"
"#,
    );
    assert_has(&d, K::InvalidValue, "max_active_runs");
    assert_has(&d, K::InvalidValue, "defaults.max_attempts");
    assert_has(&d, K::InvalidType, "defaults.idempotent");
    assert_has(&d, K::UnknownField, "defaults.retries");
    assert_has(&d, K::InvalidValue, "tasks.a.max_concurrency");
    assert_has(&d, K::InvalidType, "tasks.b.max_concurrency");
}

#[test]
fn defaults_must_be_a_mapping_and_limits_have_upper_bounds() {
    let d = errors(
        "version: 1\nname: p\nmax_active_runs: 1001\ndefaults: [1]\ntasks:\n  a:\n    command: [\"true\"]\n    max_concurrency: 10001\n",
    );
    assert_has(&d, K::InvalidType, "defaults");
    assert_has(&d, K::InvalidValue, "max_active_runs");
    assert_has(&d, K::InvalidValue, "tasks.a.max_concurrency");
}
