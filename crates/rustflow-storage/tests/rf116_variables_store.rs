//! RF-116 part 3: the variable store and its audit history.
//! See specs/RF-116-secrets-and-variables.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::UnixMillis;
use rustflow_storage::{
    MAX_VARIABLE_NAME_LEN, MAX_VARIABLE_VALUE_BYTES, Store, StoreError, VARIABLE_USE_GRANULARITY_MS,
};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);

fn at(ms: i64) -> UnixMillis {
    UnixMillis(T0.0 + ms)
}

#[test]
fn set_get_list_and_delete_record_each_change() {
    let mut s = Store::open_for_tests().unwrap();
    s.set_actor("tester");
    assert!(s.variable("missing").unwrap().is_none());
    assert!(s.variables().unwrap().is_empty());

    s.set_variable("api_endpoint", "https://v1", T0).unwrap();
    s.set_variable("api_endpoint", "https://v2", at(1)).unwrap();
    s.set_variable("threshold", "42", T0).unwrap();
    let one = s.variable("api_endpoint").unwrap().unwrap();
    assert_eq!(one.value, "https://v2");
    assert_eq!(one.updated_at, at(1));
    let names: Vec<String> = s.variables().unwrap().into_iter().map(|v| v.name).collect();
    assert_eq!(names, ["api_endpoint", "threshold"]);

    assert!(s.delete_variable("threshold", T0).unwrap());
    assert!(!s.delete_variable("threshold", T0).unwrap(), "already gone");
    assert!(s.variable("threshold").unwrap().is_none());

    let audit = s.variable_audit(Some("api_endpoint"), 10).unwrap();
    assert_eq!(audit.len(), 2);
    assert_eq!(audit[0].old_value, None);
    assert_eq!(audit[0].new_value.as_deref(), Some("https://v1"));
    assert_eq!(audit[1].old_value.as_deref(), Some("https://v1"));
    assert_eq!(audit[1].new_value.as_deref(), Some("https://v2"));
    assert!(audit.iter().all(|a| a.actor == "tester"));

    let all = s.variable_audit(None, 10).unwrap();
    assert_eq!(
        all.len(),
        4,
        "two sets of one name, one other set, one delete"
    );
    assert_eq!(all[2].name, "threshold");
    assert_eq!(all[3].old_value.as_deref(), Some("42"));
    assert_eq!(all[3].new_value, None);
    assert_eq!(s.variable_audit(None, 2).unwrap().len(), 2, "limited");
}

#[test]
fn bad_names_and_values_are_refused_without_a_change() {
    let mut s = Store::open_for_tests().unwrap();
    let too_long = "x".repeat(MAX_VARIABLE_NAME_LEN + 1);
    for bad in ["", "has space", "a.b", too_long.as_str()] {
        let err = s.set_variable(bad, "v", T0).unwrap_err();
        assert!(matches!(err, StoreError::Invalid(_)), "{err}");
        let err = s.delete_variable(bad, T0).unwrap_err();
        assert!(matches!(err, StoreError::Invalid(_)), "{err}");
    }
    let long = "x".repeat(MAX_VARIABLE_VALUE_BYTES + 1);
    let err = s.set_variable("ok", &long, T0).unwrap_err();
    assert!(matches!(err, StoreError::Invalid(_)), "{err}");
    let err = s.set_variable("ok", "a\0b", T0).unwrap_err();
    assert!(matches!(err, StoreError::Invalid(_)), "{err}");
    assert!(s.variables().unwrap().is_empty());
    assert!(s.variable_audit(None, 10).unwrap().is_empty());

    // The limits themselves are accepted.
    let long = "x".repeat(MAX_VARIABLE_VALUE_BYTES);
    s.set_variable("ok", &long, T0).unwrap();
    assert_eq!(s.variable("ok").unwrap().unwrap().value, long);
    let name = "x".repeat(MAX_VARIABLE_NAME_LEN);
    s.set_variable(&name, "", T0).unwrap();
    assert_eq!(s.variable(&name).unwrap().unwrap().value, "");
}

#[test]
fn a_recorded_use_is_written_once_per_granule_and_kept_by_a_set() {
    let mut s = Store::open_for_tests().unwrap();
    s.set_actor("tester");
    s.set_variable("api_endpoint", "https://v1", T0).unwrap();
    assert_eq!(
        s.variable("api_endpoint").unwrap().unwrap().last_used_at,
        None,
        "never used yet"
    );

    // An unknown name records nothing; an invalid name is an error.
    assert!(!s.record_variable_use("missing", T0).unwrap());
    let err = s.record_variable_use("a.b", T0).unwrap_err();
    assert!(matches!(err, StoreError::Invalid(_)), "{err}");

    // The first use is written at the time it happened.
    let t1 = at(5_000);
    assert!(s.record_variable_use("api_endpoint", t1).unwrap());
    assert_eq!(
        s.variable("api_endpoint").unwrap().unwrap().last_used_at,
        Some(t1)
    );

    // A use inside the granule writes nothing and keeps the earlier instant.
    assert!(
        !s.record_variable_use("api_endpoint", at(5_000 + VARIABLE_USE_GRANULARITY_MS - 1))
            .unwrap()
    );
    assert_eq!(
        s.variable("api_endpoint").unwrap().unwrap().last_used_at,
        Some(t1)
    );

    // A use one whole granule later writes the new instant.
    let t2 = at(5_000 + VARIABLE_USE_GRANULARITY_MS);
    assert!(s.record_variable_use("api_endpoint", t2).unwrap());
    assert_eq!(
        s.variable("api_endpoint").unwrap().unwrap().last_used_at,
        Some(t2)
    );

    // An instant older than the stored one (the clock went back) is ignored.
    assert!(!s.record_variable_use("api_endpoint", at(0)).unwrap());
    assert_eq!(
        s.variable("api_endpoint").unwrap().unwrap().last_used_at,
        Some(t2)
    );

    // Uses add no change-log row; a set keeps the recorded use and records
    // its own row.
    assert_eq!(s.variable_audit(Some("api_endpoint"), 10).unwrap().len(), 1);
    let v = s
        .set_variable("api_endpoint", "https://v2", at(10_000))
        .unwrap();
    assert_eq!(v.last_used_at, Some(t2), "a set keeps the recorded use");
    assert_eq!(v.updated_at, at(10_000));
    assert_eq!(s.variables().unwrap()[0].last_used_at, Some(t2));
    assert_eq!(s.variable_audit(Some("api_endpoint"), 10).unwrap().len(), 2);

    // A deleted and re-created variable starts unused.
    assert!(s.delete_variable("api_endpoint", at(20_000)).unwrap());
    let v = s
        .set_variable("api_endpoint", "https://v3", at(30_000))
        .unwrap();
    assert_eq!(v.last_used_at, None);
}
