//! RF-112: `on_success`, `on_failure` and `on_finish` pipeline hooks in the
//! schema. See specs/RF-112-trigger-rules.md and docs/adr/ADR-032-pipeline-hooks.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_dag::{
    DiagnosticKind as K, EnvValue, HOOK_ON_FAILURE, HOOK_ON_FINISH, HOOK_ON_SUCCESS,
    is_hook_task_id, load_pipeline,
};

#[test]
fn absent_hooks_are_none() {
    let spec = load_pipeline("version: 1\nname: p\ntasks:\n  a:\n    command: [\"x\"]\n").unwrap();
    assert!(spec.on_success.is_none());
    assert!(spec.on_failure.is_none());
    assert!(spec.on_finish.is_none());
}

#[test]
fn every_hook_parses_with_its_settings() {
    let yaml = "version: 1\nname: p\ntasks:\n  a:\n    command: [\"x\"]\n\
        on_success:\n  command: [\"notify\", \"ok\", \"${params.batch}\"]\n  timeout_seconds: 30\n  max_attempts: 2\n  retry_delay_seconds: 5\n  idempotent: true\n  env:\n    LEVEL: ok\n    TOKEN:\n      from_env: NOTIFY_TOKEN\n\
        on_failure:\n  command: [\"notify\", \"failed\"]\n\
        on_finish:\n  command: [\"audit\", \"${run.id}\"]\n  env:\n    RUN: \"${run.id}\"\n\
        params:\n  batch: { type: integer, default: 10 }\n";
    let spec = load_pipeline(yaml).unwrap();
    let ok = spec.on_success.as_ref().unwrap();
    assert_eq!(ok.command, ["notify", "ok", "${params.batch}"]);
    assert_eq!(ok.timeout_seconds, Some(30));
    assert_eq!(ok.max_attempts, Some(2));
    assert_eq!(ok.retry_delay_seconds, Some(5));
    assert!(ok.idempotent);
    assert_eq!(ok.env["LEVEL"], EnvValue::Literal("ok".into()));
    assert_eq!(ok.env["TOKEN"], EnvValue::FromEnv("NOTIFY_TOKEN".into()));

    let failed = spec.on_failure.as_ref().unwrap();
    assert_eq!(failed.command, ["notify", "failed"]);
    assert_eq!(failed.timeout_seconds, None);
    assert_eq!(failed.max_attempts, None);
    assert_eq!(failed.retry_delay_seconds, None);
    assert!(!failed.idempotent);
    assert!(failed.env.is_empty());

    let finish = spec.on_finish.as_ref().unwrap();
    assert_eq!(finish.command, ["audit", "${run.id}"]);
    assert_eq!(finish.env["RUN"], EnvValue::Literal("${run.id}".into()));
}

#[test]
fn bad_hooks_are_reported_at_the_hook_path() {
    let yaml = "version: 1\nname: p\ntasks:\n  a:\n    command: [\"x\"]\n\
        on_success: [\"notify\"]\n\
        on_failure:\n  command: [\"notify\"]\n  timeout_seconds: \"10\"\n\
        on_finish:\n  command: []\n  timeout_seconds: 0\n  max_attempts: 0\n  idempotent: \"yes\"\n  depends_on: [a]\n  trigger_rule: one_failed\n";
    let d = load_pipeline(yaml).unwrap_err();
    let has = |kind: K, path: &str| d.iter().any(|x| x.kind == kind && x.path == path);
    assert!(has(K::InvalidType, "on_success"), "{d}");
    assert!(has(K::InvalidType, "on_failure.timeout_seconds"), "{d}");
    assert!(has(K::InvalidValue, "on_finish.command"), "{d}");
    assert!(has(K::InvalidValue, "on_finish.timeout_seconds"), "{d}");
    assert!(has(K::InvalidValue, "on_finish.max_attempts"), "{d}");
    assert!(has(K::InvalidType, "on_finish.idempotent"), "{d}");
    assert!(has(K::UnknownField, "on_finish.depends_on"), "{d}");
    assert!(has(K::UnknownField, "on_finish.trigger_rule"), "{d}");
    assert!(has(K::InvalidType, "on_failure.timeout_seconds"), "{d}");
}

#[test]
fn hook_placeholders_are_params_and_run_fields_only() {
    let yaml = "version: 1\nname: p\ntasks:\n  a:\n    command: [\"x\"]\n\
        on_success:\n  command: [\"notify\", \"${run.key}\", \"$${params.batch}\"]\n\
        on_failure:\n  command: [\"notify\", \"${params.unknown}\"]\n  env:\n    NOTE: \"${run.id}\"\n\
        on_finish:\n  command: [\"notify\", \"${output.a}\", \"${map.item}\"]\n  env:\n    NOTE: \"${params.missing}\"\n\
        params:\n  batch: { type: integer, default: 10 }\n";
    let d = load_pipeline(yaml).unwrap_err();
    let paths: Vec<(&str, String)> = d
        .iter()
        .filter(|x| x.kind == K::InvalidValue)
        .map(|x| (x.path.as_str(), x.message.clone()))
        .collect();
    assert_eq!(
        paths.iter().map(|(p, _)| *p).collect::<Vec<_>>(),
        [
            "on_failure.command[1]",
            "on_finish.command[1]",
            "on_finish.command[2]",
            "on_finish.env.NOTE",
        ],
        "{d}"
    );
    assert!(paths[0].1.contains("unknown"), "{d}");
    assert!(paths[1].1.contains("not allowed"), "{d}");
    assert!(paths[2].1.contains("not allowed"), "{d}");
    assert!(paths[3].1.contains("missing"), "{d}");
}

#[test]
fn hook_env_references_share_the_task_rules() {
    let d = load_pipeline(
        "version: 1\nname: p\ntasks:\n  a:\n    command: [\"x\"]\n\
         on_success:\n  command: [\"notify\"]\n  env:\n    BAD: 5\n",
    )
    .unwrap_err();
    assert!(
        d.iter()
            .any(|x| x.kind == K::InvalidType && x.path == "on_success.env.BAD"),
        "{d}"
    );
}

#[test]
fn a_hook_is_found_by_its_reserved_task_id() {
    let spec = load_pipeline(
        "version: 1\nname: p\ntasks:\n  a:\n    command: [\"x\"]\n\
         on_success:\n  command: [\"notify\", \"ok\"]\n\
         on_finish:\n  command: [\"audit\"]\n",
    )
    .unwrap();
    assert_eq!(
        spec.hook(HOOK_ON_SUCCESS).map(|h| h.command.clone()),
        Some(vec!["notify".to_owned(), "ok".to_owned()])
    );
    assert_eq!(
        spec.hook(HOOK_ON_FINISH).map(|h| h.command.clone()),
        Some(vec!["audit".to_owned()])
    );
    assert!(spec.hook(HOOK_ON_FAILURE).is_none(), "not declared");
    assert!(spec.hook("a").is_none(), "a task is not a hook");
    assert!(is_hook_task_id("@on_finish"));
    assert!(!is_hook_task_id("on_finish"));
    assert!(!is_hook_task_id("a"));
}
