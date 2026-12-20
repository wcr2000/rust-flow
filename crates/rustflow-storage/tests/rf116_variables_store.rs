//! RF-116 part 3: the variable store and its audit history.
//! See specs/RF-116-secrets-and-variables.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::UnixMillis;
use rustflow_storage::{MAX_VARIABLE_NAME_LEN, MAX_VARIABLE_VALUE_BYTES, Store, StoreError};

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
