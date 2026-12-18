//! RF-001: YAML text loader. See specs/RF-001-pipeline-schema.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use rustflow_dag::{DiagnosticKind as K, Diagnostics, Value, decode, load_pipeline, parse_yaml};

const FIXTURE: &str = include_str!("../../../specs/fixtures/rf001/daily_etl.yaml");

fn yaml_errors(text: &str) -> Diagnostics {
    match load_pipeline(text) {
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
fn fixture_file_loads_end_to_end() {
    let from_file = load_pipeline(FIXTURE).expect("fixture is valid");
    let from_tree = decode(&common::daily_etl()).unwrap();
    assert_eq!(from_file, from_tree);
}

#[test]
fn parser_keeps_order_and_duplicates() {
    let v = parse_yaml("b: 1\na: 2\nb: 3\n").unwrap();
    assert_eq!(
        v,
        Value::Map(vec![
            ("b".into(), Value::Int(1)),
            ("a".into(), Value::Int(2)),
            ("b".into(), Value::Int(3)),
        ])
    );
}

#[test]
fn duplicate_task_ids_in_yaml_rejected() {
    let text = "version: 1\nname: p\ntasks:\n  a:\n    command: [\"true\"]\n  a:\n    command: [\"false\"]\n";
    assert_has(&yaml_errors(text), K::DuplicateTaskId, "tasks.a");
}

#[test]
fn unknown_field_in_yaml_rejected() {
    let text = "version: 1\nname: p\ntasks:\n  a:\n    command: [\"true\"]\n    retries: 3\n";
    assert_has(&yaml_errors(text), K::UnknownField, "tasks.a.retries");
}

#[test]
fn dangling_dependency_in_yaml_rejected() {
    let text =
        "version: 1\nname: p\ntasks:\n  a:\n    command: [\"true\"]\n    depends_on: [ghost]\n";
    assert_has(
        &yaml_errors(text),
        K::DanglingDependency,
        "tasks.a.depends_on[0]",
    );
}

#[test]
fn unquoted_number_in_argv_is_a_type_error() {
    let text = "version: 1\nname: p\ntasks:\n  a:\n    command: [sleep, 5]\n  b:\n    command: [sleep, \"5\"]\n";
    let d = yaml_errors(text);
    assert_has(&d, K::InvalidType, "tasks.a.command[1]");
    assert!(!d.iter().any(|x| x.path.starts_with("tasks.b")), "{d}");
}

#[test]
fn syntax_error_reports_location() {
    let d = yaml_errors("version: 1\ntasks: [unclosed\n");
    let e = d
        .iter()
        .find(|x| x.kind == K::Syntax)
        .expect("syntax diagnostic");
    assert!(e.message.contains("line"), "{}", e.message);
}

#[test]
fn multiple_documents_rejected() {
    let d = yaml_errors("version: 1\n---\nversion: 1\n");
    assert!(
        d.iter()
            .any(|x| x.kind == K::Syntax && x.message.contains("document")),
        "{d}"
    );
}

#[test]
fn empty_document_rejected() {
    for text in ["", "# only a comment\n", "---\n"] {
        let d = yaml_errors(text);
        assert!(d.iter().any(|x| x.kind == K::Syntax), "{text:?}: {d}");
    }
}

#[test]
fn anchors_and_aliases_rejected() {
    let text = "base: &b [\"true\"]\nother: *b\n";
    let d = parse_yaml(text).unwrap_err();
    assert!(
        d.iter()
            .any(|x| x.kind == K::Syntax && x.message.contains("alias")),
        "{d}"
    );
}

#[test]
fn non_scalar_keys_rejected() {
    let d = parse_yaml("? [a, b]\n: 1\n").unwrap_err();
    assert!(d.iter().any(|x| x.kind == K::Syntax), "{d}");
}

#[test]
fn scalars_resolve_with_yaml_1_2_core_schema() {
    let text = "n1: null\nn2: ~\nn3:\nb1: true\nb2: False\ni1: 42\ni2: -7\ni3: 0x1F\ni4: 0o17\nf1: 1.5\nf2: 2e3\nf3: .inf\ns1: '42'\ns2: \"true\"\ns3: yes\ns4: hello world\ns5: !!str 5\nk: 1\n1: numeric key\n";
    let Value::Map(m) = parse_yaml(text).unwrap() else {
        panic!("expected mapping")
    };
    let get = |k: &str| {
        m.iter()
            .find(|(key, _)| key == k)
            .map(|(_, v)| v.clone())
            .unwrap()
    };
    assert_eq!(get("n1"), Value::Null);
    assert_eq!(get("n2"), Value::Null);
    assert_eq!(get("n3"), Value::Null);
    assert_eq!(get("b1"), Value::Bool(true));
    assert_eq!(get("b2"), Value::Bool(false));
    assert_eq!(get("i1"), Value::Int(42));
    assert_eq!(get("i2"), Value::Int(-7));
    assert_eq!(get("i3"), Value::Int(31));
    assert_eq!(get("i4"), Value::Int(15));
    assert_eq!(get("f1"), Value::Float(1.5));
    assert_eq!(get("f2"), Value::Float(2000.0));
    assert_eq!(get("f3"), Value::Float(f64::INFINITY));
    assert_eq!(get("s1"), Value::Str("42".into()));
    assert_eq!(get("s2"), Value::Str("true".into()));
    assert_eq!(get("s3"), Value::Str("yes".into())); // YAML 1.2: not a boolean
    assert_eq!(get("s4"), Value::Str("hello world".into()));
    assert_eq!(get("s5"), Value::Str("5".into()));
    assert_eq!(get("1"), Value::Str("numeric key".into()));
}

#[test]
fn unknown_tags_rejected() {
    let d = parse_yaml("a: !custom value\n").unwrap_err();
    assert!(
        d.iter()
            .any(|x| x.kind == K::Syntax && x.message.contains("tag")),
        "{d}"
    );
}

#[test]
fn nesting_depth_is_limited() {
    let deep = format!("{}{}", "[".repeat(200), "]".repeat(200));
    let d = parse_yaml(&deep).unwrap_err();
    assert!(
        d.iter()
            .any(|x| x.kind == K::Syntax && x.message.contains("nest")),
        "{d}"
    );
    let ok = format!("{}{}", "[".repeat(32), "]".repeat(32));
    assert!(parse_yaml(&ok).is_ok());
}

#[test]
fn input_size_is_limited() {
    let big = format!("a: \"{}\"\n", "x".repeat(rustflow_dag::MAX_YAML_BYTES));
    let d = parse_yaml(&big).unwrap_err();
    assert!(
        d.iter()
            .any(|x| x.kind == K::Syntax && x.message.contains("bytes")),
        "{d}"
    );
}
