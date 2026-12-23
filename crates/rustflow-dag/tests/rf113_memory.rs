//! RF-113: per-task memory limit on a process task (ADR-033):
//! `resources.memory`. See specs/RF-113-worker-pool.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_dag::{DiagnosticKind as K, load_pipeline};

#[test]
fn process_task_memory_decodes() {
    let spec = load_pipeline(
        r#"
version: 1
name: p
tasks:
  t:
    resources: { memory: 512Mi }
    command: [x]
  r:
    runtime: process
    resources: { memory: 67108864 }
    command: [x]
  n:
    command: [x]
  c:
    runtime: container
    image: busybox
    resources: { cpu: "1", memory: 4Gi }
    command: [x]
"#,
    )
    .unwrap();
    assert_eq!(spec.tasks["t"].memory_bytes, Some(512 << 20));
    assert!(spec.tasks["t"].container.is_none());
    assert_eq!(spec.tasks["r"].memory_bytes, Some(64 << 20));
    assert!(spec.tasks["n"].memory_bytes.is_none());
    // A container's memory stays on its container spec, not the task.
    assert!(spec.tasks["c"].memory_bytes.is_none());
    let c = spec.tasks["c"].container.as_ref().unwrap();
    assert_eq!(c.memory_bytes, Some(4 << 30));
    assert_eq!(c.cpu_millis, Some(1000));
}

#[test]
fn process_memory_quantity_forms() {
    for (text, bytes) in [
        ("512Mi", 512 << 20),
        ("4Gi", 4 << 30),
        ("1G", 1_000_000_000),
        ("67108864", 64 << 20),
    ] {
        let spec = load_pipeline(&format!(
            "version: 1\nname: p\ntasks:\n  t:\n    resources: {{ memory: {text} }}\n    command: [x]\n"
        ))
        .unwrap();
        assert_eq!(spec.tasks["t"].memory_bytes, Some(bytes), "{text}");
    }
    // An empty mapping sets no limit.
    let spec =
        load_pipeline("version: 1\nname: p\ntasks:\n  t:\n    resources: {}\n    command: [x]\n")
            .unwrap();
    assert!(spec.tasks["t"].memory_bytes.is_none());
}

#[test]
fn process_task_memory_errors_are_reported() {
    let d = load_pipeline(
        r#"
version: 1
name: p
tasks:
  a:
    resources: { cpu: "1" }
    command: [x]
  b:
    resources: { memory: 1Mi }
    command: [x]
  c:
    resources: { memory: 8Mi, cpu: 500m, gpu: 1 }
    command: [x]
  d:
    resources: 8Mi
    command: [x]
  e:
    resources: { memory: lots }
    command: [x]
"#,
    )
    .unwrap_err();
    let has = |kind: K, path: &str| d.iter().any(|x| x.kind == kind && x.path == path);
    assert!(has(K::InvalidValue, "tasks.a.resources.cpu"), "{d}");
    assert!(
        d.iter()
            .any(|x| x.path == "tasks.a.resources.cpu" && x.message.contains("no CPU limit")),
        "{d}"
    );
    assert!(has(K::InvalidValue, "tasks.b.resources.memory"), "{d}");
    assert!(has(K::InvalidValue, "tasks.c.resources.cpu"), "{d}");
    assert!(has(K::UnknownField, "tasks.c.resources.gpu"), "{d}");
    assert!(
        !d.iter().any(|x| x.path == "tasks.c.resources.memory"),
        "{d}"
    );
    assert!(has(K::InvalidType, "tasks.d.resources"), "{d}");
    assert!(has(K::InvalidValue, "tasks.e.resources.memory"), "{d}");
}
