//! RF-001: YAML v1 pipeline schema. See specs/RF-001-pipeline-schema.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use common::*;
use rustflow_dag::{DiagnosticKind as K, Diagnostics, EnvValue, Value, decode};

fn errors(doc: &Value) -> Diagnostics {
    match decode(doc) {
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
fn valid_fixture_decodes() {
    let spec = decode(&daily_etl()).expect("fixture is valid");
    assert_eq!(spec.version, 1);
    assert_eq!(spec.name, "daily_etl");
    assert_eq!(spec.schedule.as_deref(), Some("0 8 * * *"));
    assert_eq!(spec.timezone.as_deref(), Some("Asia/Bangkok"));
    assert_eq!(spec.tasks.len(), 3);

    let extract = &spec.tasks["extract"];
    assert_eq!(extract.command, ["python", "extract.py"]);
    assert_eq!(extract.timeout_seconds, Some(300));
    assert_eq!(extract.max_attempts, Some(3));
    assert!(extract.depends_on.is_empty());
    assert_eq!(extract.env["LOG_LEVEL"], EnvValue::Literal("info".into()));
    assert_eq!(
        extract.env["DB_PASSWORD"],
        EnvValue::FromEnv("ETL_DB_PASSWORD".into())
    );

    let load = &spec.tasks["load"];
    assert_eq!(load.depends_on.len(), 1);
    assert_eq!(load.depends_on[0].as_str(), "transform");
    assert_eq!(load.timeout_seconds, None);
    assert_eq!(load.max_attempts, None);
}

#[test]
fn fixture_file_matches_test_mirror() {
    // Guard so the YAML fixture and its in-test mirror do not drift apart.
    let yaml = include_str!("../../../specs/fixtures/rf001/daily_etl.yaml");
    for needle in [
        "version: 1",
        "name: daily_etl",
        "\"0 8 * * *\"",
        "Asia/Bangkok",
        "[\"python\", \"extract.py\"]",
        "timeout_seconds: 300",
        "max_attempts: 3",
        "from_env: ETL_DB_PASSWORD",
        "depends_on: [extract]",
        "depends_on: [transform]",
    ] {
        assert!(yaml.contains(needle), "fixture lost `{needle}`");
    }
}

#[test]
fn unknown_top_level_field_rejected() {
    let mut doc = pipeline(vec![("a", task(&["true"], &[]))]);
    if let Value::Map(m) = &mut doc {
        m.push(("schedul".into(), s("0 * * * *")));
    }
    assert_has(&errors(&doc), K::UnknownField, "schedul");
}

#[test]
fn unknown_task_field_rejected() {
    let doc = pipeline(vec![(
        "a",
        map([("command", strs(&["true"])), ("retries", i(3))]),
    )]);
    assert_has(&errors(&doc), K::UnknownField, "tasks.a.retries");
}

#[test]
fn missing_required_fields_reported_together() {
    let doc = map([("tasks", map([("a", map([]))]))]);
    let d = errors(&doc);
    assert_has(&d, K::MissingField, "version");
    assert_has(&d, K::MissingField, "name");
    assert_has(&d, K::MissingField, "tasks.a.command");
}

#[test]
fn unsupported_version_rejected() {
    let doc = map([
        ("version", i(2)),
        ("name", s("p")),
        ("tasks", map([("a", task(&["true"], &[]))])),
    ]);
    assert_has(&errors(&doc), K::UnsupportedVersion, "version");
}

#[test]
fn root_must_be_mapping() {
    assert_has(&errors(&strs(&["a"])), K::InvalidType, "");
}

#[test]
fn duplicate_task_ids_rejected() {
    let doc = pipeline(vec![
        ("a", task(&["true"], &[])),
        ("b", task(&["true"], &[])),
        ("a", task(&["false"], &[])),
    ]);
    let d = errors(&doc);
    assert_has(&d, K::DuplicateTaskId, "tasks.a");
    assert_eq!(d.iter().filter(|x| x.kind == K::DuplicateTaskId).count(), 1);
}

#[test]
fn duplicate_keys_rejected() {
    let doc = map([
        ("version", i(1)),
        ("name", s("p")),
        ("name", s("q")),
        (
            "tasks",
            map([(
                "a",
                map([("command", strs(&["true"])), ("command", strs(&["false"]))]),
            )]),
        ),
    ]);
    let d = errors(&doc);
    assert_has(&d, K::DuplicateKey, "name");
    assert_has(&d, K::DuplicateKey, "tasks.a.command");
}

#[test]
fn dangling_dependency_rejected() {
    let doc = pipeline(vec![
        ("a", task(&["true"], &[])),
        ("b", task(&["true"], &["a", "missing"])),
    ]);
    assert_has(
        &errors(&doc),
        K::DanglingDependency,
        "tasks.b.depends_on[1]",
    );
}

#[test]
fn repeated_dependency_rejected() {
    let doc = pipeline(vec![
        ("a", task(&["true"], &[])),
        ("b", task(&["true"], &["a", "a"])),
    ]);
    assert_has(
        &errors(&doc),
        K::DuplicateDependency,
        "tasks.b.depends_on[1]",
    );
}

#[test]
fn dependency_on_invalid_but_declared_task_is_not_dangling() {
    // Task `a` exists but its body is invalid; only that error is reported.
    let doc = pipeline(vec![
        ("a", map([("command", strs(&[]))])),
        ("b", task(&["true"], &["a"])),
    ]);
    let d = errors(&doc);
    assert_has(&d, K::InvalidValue, "tasks.a.command");
    assert!(!d.iter().any(|x| x.kind == K::DanglingDependency), "{d}");
}

#[test]
fn empty_tasks_rejected() {
    let doc = pipeline(vec![]);
    assert_has(&errors(&doc), K::InvalidValue, "tasks");
}

#[test]
fn invalid_identifiers_rejected() {
    let mut doc = pipeline(vec![
        ("bad id", task(&["true"], &[])),
        ("-lead", task(&["true"], &[])),
        (&"x".repeat(129), task(&["true"], &[])),
        ("ok_1.v-2", task(&["true"], &[])),
    ]);
    if let Value::Map(m) = &mut doc {
        m[1].1 = s("has space");
    }
    let d = errors(&doc);
    assert_has(&d, K::InvalidValue, "name");
    assert_has(&d, K::InvalidValue, "tasks.bad id");
    assert_has(&d, K::InvalidValue, "tasks.-lead");
    assert!(!d.iter().any(|x| x.path == "tasks.ok_1.v-2"), "{d}");
}

#[test]
fn command_must_be_argv_of_strings() {
    let doc = pipeline(vec![
        ("shell_string", map([("command", s("python etl.py"))])),
        ("empty", map([("command", strs(&[]))])),
        ("empty_program", map([("command", strs(&["", "x"]))])),
        ("number_arg", map([("command", seq([s("sleep"), i(5)]))])),
        ("nul", map([("command", strs(&["echo", "a\0b"]))])),
        ("empty_arg_ok", map([("command", strs(&["printf", ""]))])),
    ]);
    let d = errors(&doc);
    assert_has(&d, K::InvalidType, "tasks.shell_string.command");
    assert_has(&d, K::InvalidValue, "tasks.empty.command");
    assert_has(&d, K::InvalidValue, "tasks.empty_program.command[0]");
    assert_has(&d, K::InvalidType, "tasks.number_arg.command[1]");
    assert_has(&d, K::InvalidValue, "tasks.nul.command[1]");
    assert!(
        !d.iter().any(|x| x.path.starts_with("tasks.empty_arg_ok")),
        "{d}"
    );
}

#[test]
fn numeric_limits_enforced() {
    let doc = pipeline(vec![
        (
            "t0",
            map([("command", strs(&["true"])), ("timeout_seconds", i(0))]),
        ),
        (
            "tneg",
            map([("command", strs(&["true"])), ("timeout_seconds", i(-5))]),
        ),
        (
            "tstr",
            map([("command", strs(&["true"])), ("timeout_seconds", s("300"))]),
        ),
        (
            "a0",
            map([("command", strs(&["true"])), ("max_attempts", i(0))]),
        ),
        (
            "a101",
            map([("command", strs(&["true"])), ("max_attempts", i(101))]),
        ),
        (
            "a100",
            map([("command", strs(&["true"])), ("max_attempts", i(100))]),
        ),
    ]);
    let d = errors(&doc);
    assert_has(&d, K::InvalidValue, "tasks.t0.timeout_seconds");
    assert_has(&d, K::InvalidValue, "tasks.tneg.timeout_seconds");
    assert_has(&d, K::InvalidType, "tasks.tstr.timeout_seconds");
    assert_has(&d, K::InvalidValue, "tasks.a0.max_attempts");
    assert_has(&d, K::InvalidValue, "tasks.a101.max_attempts");
    assert!(!d.iter().any(|x| x.path.starts_with("tasks.a100")), "{d}");
}

#[test]
fn env_refs_validated() {
    let doc = pipeline(vec![(
        "a",
        map([
            ("command", strs(&["true"])),
            (
                "env",
                map([
                    ("1BAD", s("x")),
                    ("REF_BAD_NAME", map([("from_env", s("not-valid"))])),
                    (
                        "REF_EXTRA",
                        map([("from_env", s("OK")), ("default", s("x"))]),
                    ),
                    ("REF_NUM", i(3)),
                    ("REF_EMPTY", map([])),
                    ("GOOD", map([("from_env", s("HOST_VAR"))])),
                ]),
            ),
        ]),
    )]);
    let d = errors(&doc);
    assert_has(&d, K::InvalidValue, "tasks.a.env.1BAD");
    assert_has(&d, K::InvalidValue, "tasks.a.env.REF_BAD_NAME.from_env");
    assert_has(&d, K::UnknownField, "tasks.a.env.REF_EXTRA.default");
    assert_has(&d, K::InvalidType, "tasks.a.env.REF_NUM");
    assert_has(&d, K::MissingField, "tasks.a.env.REF_EMPTY.from_env");
    assert!(
        !d.iter().any(|x| x.path.starts_with("tasks.a.env.GOOD")),
        "{d}"
    );
}

#[test]
fn blank_schedule_and_timezone_rejected() {
    let mut doc = pipeline(vec![("a", task(&["true"], &[]))]);
    if let Value::Map(m) = &mut doc {
        m.push(("schedule".into(), s("  ")));
        m.push(("timezone".into(), s("")));
    }
    let d = errors(&doc);
    assert_has(&d, K::InvalidValue, "schedule");
    assert_has(&d, K::InvalidValue, "timezone");
}

#[test]
fn diagnostics_render_path_and_code() {
    let doc = pipeline(vec![("b", task(&["true"], &["nope"]))]);
    let text = errors(&doc).to_string();
    assert!(text.contains("tasks.b.depends_on[0]"), "{text}");
    assert!(text.contains("dangling-dependency"), "{text}");
    assert!(text.contains("nope"), "{text}");
}

#[test]
fn decode_is_deterministic() {
    let a = decode(&daily_etl());
    let b = decode(&daily_etl());
    assert_eq!(a, b);
}
