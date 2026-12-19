//! RF-112: `trigger_rule` and `allow_failure` in the schema.
//! See specs/RF-112-trigger-rules.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_dag::{DiagnosticKind as K, TriggerRule, load_pipeline};

#[test]
fn defaults_are_all_success_and_no_allowed_failure() {
    let spec = load_pipeline("version: 1\nname: p\ntasks:\n  a:\n    command: [\"x\"]\n").unwrap();
    assert_eq!(spec.tasks["a"].trigger_rule, TriggerRule::AllSuccess);
    assert!(!spec.tasks["a"].allow_failure);
}

#[test]
fn every_rule_name_parses() {
    for rule in TriggerRule::ALL {
        let yaml = format!(
            "version: 1\nname: p\ntasks:\n  a:\n    command: [\"x\"]\n  b:\n    command: [\"x\"]\n    depends_on: [a]\n    trigger_rule: {}\n    allow_failure: true\n",
            rule.as_str()
        );
        let spec = load_pipeline(&yaml).unwrap();
        assert_eq!(spec.tasks["b"].trigger_rule, rule);
        assert!(spec.tasks["b"].allow_failure);
        assert_eq!(TriggerRule::parse(rule.as_str()), Some(rule));
    }
    assert_eq!(TriggerRule::parse("always"), None);
}

#[test]
fn bad_values_are_reported() {
    let d = load_pipeline(
        "version: 1\nname: p\ntasks:\n  a:\n    command: [\"x\"]\n    trigger_rule: always\n  b:\n    command: [\"x\"]\n    trigger_rule: 3\n    allow_failure: \"no\"\n",
    )
    .unwrap_err();
    let has = |kind: K, path: &str| d.iter().any(|x| x.kind == kind && x.path == path);
    assert!(has(K::InvalidValue, "tasks.a.trigger_rule"), "{d}");
    assert!(d.iter().any(|x| x.message.contains("one_failed")), "{d}");
    assert!(has(K::InvalidType, "tasks.b.trigger_rule"), "{d}");
    assert!(has(K::InvalidType, "tasks.b.allow_failure"), "{d}");
}
