//! RF-120: `runtime: container` in the schema.
//! See specs/RF-120-container-tasks.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_dag::{DiagnosticKind as K, load_pipeline, parse_cpu, parse_memory};

#[test]
fn a_container_task_decodes() {
    let spec = load_pipeline(
        r#"
version: 1
name: p
tasks:
  t:
    runtime: container
    image: registry.example.com/etl:1.4
    resources: { cpu: 500m, memory: 512Mi }
    node_selector: { kubernetes.io/arch: amd64 }
    labels: { team: data }
    annotations: { example.com/note: "anything at all" }
    command: [etl, --day, today]
  p:
    runtime: process
    command: [x]
"#,
    )
    .unwrap();
    let c = spec.tasks["t"].container.as_ref().unwrap();
    assert_eq!(c.image, "registry.example.com/etl:1.4");
    assert_eq!(c.cpu.as_deref(), Some("500m"));
    assert_eq!(c.cpu_millis, Some(500));
    assert_eq!(c.memory_bytes, Some(512 << 20));
    assert_eq!(c.node_selector["kubernetes.io/arch"], "amd64");
    assert_eq!(c.labels["team"], "data");
    assert_eq!(c.annotations["example.com/note"], "anything at all");
    assert!(spec.tasks["p"].container.is_none());
}

#[test]
fn quantities_parse() {
    assert_eq!(parse_cpu("2"), Some(2000));
    assert_eq!(parse_cpu("0.5"), Some(500));
    assert_eq!(parse_cpu(".25"), Some(250));
    assert_eq!(parse_cpu("250m"), Some(250));
    for bad in [
        "", "0", "0m", "5m", "1.2345", "-1", "1e3", "m", "2 ", "1001",
    ] {
        assert_eq!(parse_cpu(bad), None, "{bad:?}");
    }
    assert_eq!(parse_memory("6Mi"), Some(6 << 20));
    assert_eq!(parse_memory("4Gi"), Some(4 << 30));
    assert_eq!(parse_memory("1G"), Some(1_000_000_000));
    assert_eq!(parse_memory("8388608"), Some(8 << 20));
    for bad in ["", "1Ki", "1Mi", "1", "4gi", "1.5Gi", "-1Mi", "17Ti", "Mi"] {
        assert_eq!(parse_memory(bad), None, "{bad:?}");
    }
}

#[test]
fn container_errors_are_reported() {
    let d = load_pipeline(
        r#"
version: 1
name: p
tasks:
  a:
    runtime: vm
    command: [x]
  b:
    runtime: container
    command: [x]
  c:
    runtime: container
    image: "bad image"
    resources: { cpu: lots, memory: 1Ki, gpu: 1 }
    labels: { "Bad Key": x, ok: "not ok!", rustflow.task-key: x, "-bad.example.com/x": y }
    command: [x]
  d:
    image: busybox
    resources: { cpu: "1" }
    command: [x]
"#,
    )
    .unwrap_err();
    let has = |kind: K, path: &str| d.iter().any(|x| x.kind == kind && x.path == path);
    assert!(has(K::InvalidValue, "tasks.a.runtime"), "{d}");
    assert!(has(K::MissingField, "tasks.b.image"), "{d}");
    assert!(has(K::InvalidValue, "tasks.c.image"), "{d}");
    assert!(has(K::InvalidValue, "tasks.c.resources.cpu"), "{d}");
    assert!(has(K::InvalidValue, "tasks.c.resources.memory"), "{d}");
    assert!(has(K::UnknownField, "tasks.c.resources.gpu"), "{d}");
    assert!(has(K::InvalidValue, "tasks.c.labels.Bad Key"), "{d}");
    assert!(has(K::InvalidValue, "tasks.c.labels.ok"), "{d}");
    assert!(
        has(K::InvalidValue, "tasks.c.labels.rustflow.task-key"),
        "{d}"
    );
    assert!(
        has(K::InvalidValue, "tasks.c.labels.-bad.example.com/x"),
        "{d}"
    );
    assert!(has(K::InvalidValue, "tasks.d.image"), "{d}");
    assert!(has(K::InvalidValue, "tasks.d.resources.cpu"), "{d}");
}
