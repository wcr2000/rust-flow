//! RF-117: `map` in the schema. See specs/RF-117-dynamic-mapping.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_dag::{DEFAULT_MAX_COPIES, DiagnosticKind as K, load_pipeline};

#[test]
fn a_mapped_task_decodes() {
    let spec = load_pipeline(
        "version: 1\nname: p\ntasks:\n  l:\n    command: [x]\n  m:\n    depends_on: [l]\n    map: { over: l, path: files.all }\n    command: [x, '${map.item.name}', '${map.index}']\n",
    )
    .unwrap();
    let m = spec.tasks["m"].map.as_ref().unwrap();
    assert_eq!(m.over.as_str(), "l");
    assert_eq!(m.path, "files.all");
    assert_eq!(m.max_copies, DEFAULT_MAX_COPIES);
    assert!(spec.tasks["l"].map.is_none());
}

#[test]
fn map_errors_are_reported() {
    let d = load_pipeline(
        r#"
version: 1
name: p
tasks:
  l:
    command: [x]
  a:
    map: { over: l }
    command: [x]
  b:
    depends_on: [l]
    map: { over: l, path: "a..b", max_copies: 0 }
    command: [x]
  c:
    depends_on: [l]
    command: [x, "${map.item}"]
  d:
    depends_on: [l]
    map: { path: x }
    command: [x]
  e:
    depends_on: [l]
    map: { over: l, max_copies: 10001, extra: 1 }
    command: [x, "${map.nope}"]
"#,
    )
    .unwrap_err();
    let has = |kind: K, path: &str| d.iter().any(|x| x.kind == kind && x.path == path);
    assert!(has(K::InvalidValue, "tasks.b.map.path"), "{d}");
    assert!(has(K::InvalidValue, "tasks.b.map.max_copies"), "{d}");
    assert!(has(K::MissingField, "tasks.d.map.over"), "{d}");
    assert!(has(K::InvalidValue, "tasks.e.map.max_copies"), "{d}");
    assert!(has(K::UnknownField, "tasks.e.map.extra"), "{d}");
}

/// Cross-task checks run once every task decodes.
#[test]
fn map_references_are_checked() {
    let d = load_pipeline(
        r#"
version: 1
name: p
tasks:
  l:
    command: [x]
  a:
    map: { over: l }
    command: [x]
  c:
    depends_on: [l]
    command: [x, "${map.item}"]
"#,
    )
    .unwrap_err();
    let has = |kind: K, path: &str| d.iter().any(|x| x.kind == kind && x.path == path);
    assert!(has(K::InvalidValue, "tasks.a.map.over"), "{d}");
    assert!(has(K::InvalidValue, "tasks.c.command[1]"), "{d}");
}

#[test]
fn mapping_over_a_mapped_task_is_refused() {
    let d = load_pipeline(
        "version: 1\nname: p\ntasks:\n  l:\n    command: [x]\n  a:\n    depends_on: [l]\n    map: { over: l }\n    command: [x]\n  b:\n    depends_on: [a]\n    map: { over: a }\n    command: [x]\n",
    )
    .unwrap_err();
    assert!(
        d.iter()
            .any(|x| x.kind == K::InvalidValue && x.path == "tasks.b.map.over"),
        "{d}"
    );
}
