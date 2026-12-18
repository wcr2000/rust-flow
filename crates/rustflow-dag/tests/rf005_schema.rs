//! RF-005: retry fields added to the pipeline schema
//! (`retry_delay_seconds`, `idempotent`). See specs/RF-005-retry-and-recovery.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use common::*;
use rustflow_dag::{DiagnosticKind as K, MAX_RETRY_DELAY_SECONDS, Value, decode};

fn one_task(extra: Vec<(&str, Value)>) -> Value {
    let mut entries = vec![("command".to_owned(), strs(&["true"]))];
    entries.extend(extra.into_iter().map(|(k, v)| (k.to_owned(), v)));
    pipeline(vec![("a", Value::Map(entries))])
}

#[test]
fn retry_fields_default_when_absent() {
    let spec = decode(&one_task(vec![])).expect("valid");
    let a = &spec.tasks["a"];
    assert_eq!(a.retry_delay_seconds, None);
    assert!(!a.idempotent);
}

#[test]
fn retry_fields_decode_when_valid() {
    let spec = decode(&one_task(vec![
        ("retry_delay_seconds", i(0)),
        ("idempotent", Value::Bool(true)),
    ]))
    .expect("valid");
    assert_eq!(spec.tasks["a"].retry_delay_seconds, Some(0));
    assert!(spec.tasks["a"].idempotent);

    let max = i64::try_from(MAX_RETRY_DELAY_SECONDS).unwrap();
    let spec = decode(&one_task(vec![("retry_delay_seconds", i(max))])).expect("valid");
    assert_eq!(
        spec.tasks["a"].retry_delay_seconds,
        Some(MAX_RETRY_DELAY_SECONDS)
    );
}

#[test]
fn retry_delay_out_of_range_rejected() {
    let max = i64::try_from(MAX_RETRY_DELAY_SECONDS).unwrap();
    for bad in [-1, max + 1] {
        let d = decode(&one_task(vec![("retry_delay_seconds", i(bad))])).unwrap_err();
        assert!(
            d.iter()
                .any(|x| x.kind == K::InvalidValue && x.path == "tasks.a.retry_delay_seconds"),
            "{bad}: {d}"
        );
    }
}

#[test]
fn retry_fields_with_wrong_types_rejected() {
    let d = decode(&one_task(vec![
        ("retry_delay_seconds", s("10")),
        ("idempotent", s("yes")),
    ]))
    .unwrap_err();
    for path in ["tasks.a.retry_delay_seconds", "tasks.a.idempotent"] {
        assert!(
            d.iter().any(|x| x.kind == K::InvalidType && x.path == path),
            "{path}: {d}"
        );
    }
}
