//! RF-113: versioned task bundles (ADR-020): the pipeline's `bundle` label.
//! See specs/RF-113-worker-pool.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_dag::{MAX_BUNDLE_LABEL_LEN, is_bundle_label, load_pipeline};

const VERSIONED: &str =
    "version: 1\nname: p\nbundle: v1.2.3\ntasks:\n  t:\n    command: [\"true\"]\n";

const PLAIN: &str = "version: 1\nname: p\ntasks:\n  t:\n    command: [\"true\"]\n";

#[test]
fn bundle_decodes_and_defaults_to_none() {
    let spec = load_pipeline(VERSIONED).unwrap();
    assert_eq!(spec.bundle.as_deref(), Some("v1.2.3"));
    assert!(load_pipeline(PLAIN).unwrap().bundle.is_none());
}

#[test]
fn invalid_bundle_labels_are_rejected() {
    for bad in [
        "\"\"".to_owned(),
        "'   '".to_owned(),
        "'a b'".to_owned(),
        "'a/b'".to_owned(),
        "'a@b'".to_owned(),
        "123".to_owned(),
        "[v1]".to_owned(),
        format!("'{}'", "a".repeat(MAX_BUNDLE_LABEL_LEN + 1)),
    ] {
        let text = format!("version: 1\nname: p\nbundle: {bad}\ntasks:\n  t:\n    command: [x]\n");
        assert!(load_pipeline(&text).is_err(), "{bad}");
    }
}

#[test]
fn bundle_label_rule_is_one_to_64_url_safe_characters() {
    assert!(is_bundle_label("v1"));
    assert!(is_bundle_label("release-2026.12.22_1"));
    assert!(is_bundle_label(&"a".repeat(MAX_BUNDLE_LABEL_LEN)));
    assert!(!is_bundle_label(""));
    assert!(!is_bundle_label(&"a".repeat(MAX_BUNDLE_LABEL_LEN + 1)));
    assert!(!is_bundle_label("v1 2"));
    assert!(!is_bundle_label("v1/2"));
    assert!(!is_bundle_label("v1:2"));
}
