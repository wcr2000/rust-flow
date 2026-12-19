//! RF-121: `produces` and `trigger` in the schema.
//! See specs/RF-121-dataset-triggers.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_dag::{DatasetMode, DiagnosticKind as K, is_dataset_name, load_pipeline};

#[test]
fn produces_and_trigger_decode() {
    let spec = load_pipeline(
        r#"
version: 1
name: report
trigger:
  datasets: [warehouse/orders, "s3://bucket/daily"]
tasks:
  build:
    command: [x]
    produces: [reports.daily]
"#,
    )
    .unwrap();
    let t = spec.trigger.unwrap();
    assert_eq!(t.datasets, ["warehouse/orders", "s3://bucket/daily"]);
    assert_eq!(t.mode, DatasetMode::All, "all is the default");
    assert_eq!(spec.tasks["build"].produces, ["reports.daily"]);

    let any = load_pipeline(
        "version: 1\nname: p\ntrigger: { datasets: [a], mode: any }\ntasks:\n  t:\n    command: [x]\n",
    )
    .unwrap();
    assert_eq!(any.trigger.unwrap().mode, DatasetMode::Any);

    let plain = load_pipeline("version: 1\nname: p\ntasks:\n  t:\n    command: [x]\n").unwrap();
    assert!(plain.trigger.is_none());
    assert!(plain.tasks["t"].produces.is_empty());
}

#[test]
fn a_pipeline_may_have_a_schedule_and_a_trigger() {
    let spec = load_pipeline(
        "version: 1\nname: p\nschedule: '0 * * * *'\ntrigger: { datasets: [a] }\ntasks:\n  t:\n    command: [x]\n",
    )
    .unwrap();
    assert!(spec.schedule.is_some());
    assert!(spec.trigger.is_some());
}

#[test]
fn dataset_names_follow_the_rule() {
    for ok in [
        "a",
        "_x",
        "orders",
        "db.schema.table",
        "s3://b/k-1",
        "a:b/c.d_e",
    ] {
        assert!(is_dataset_name(ok), "{ok}");
    }
    let long = "a".repeat(201);
    for bad in ["", "-a", "/a", ".a", "a b", "a\nb", "ä", long.as_str()] {
        assert!(!is_dataset_name(bad), "{bad:?}");
    }
}

#[test]
fn trigger_and_produces_errors_are_reported() {
    let d = load_pipeline(
        r#"
version: 1
name: p
trigger:
  datasets: [ok, "bad name", ok]
  mode: sometimes
  extra: 1
tasks:
  a:
    command: [x]
    produces: [one, one, "-x"]
  b:
    command: [x]
    produces: dataset
"#,
    )
    .unwrap_err();
    let has = |kind: K, path: &str| d.iter().any(|x| x.kind == kind && x.path == path);
    assert!(has(K::InvalidValue, "trigger.datasets[1]"), "{d}");
    assert!(has(K::InvalidValue, "trigger.datasets[2]"), "{d}");
    assert!(has(K::InvalidValue, "trigger.mode"), "{d}");
    assert!(has(K::UnknownField, "trigger.extra"), "{d}");
    assert!(has(K::InvalidValue, "tasks.a.produces[1]"), "{d}");
    assert!(has(K::InvalidValue, "tasks.a.produces[2]"), "{d}");
    assert!(has(K::InvalidType, "tasks.b.produces"), "{d}");

    let empty = load_pipeline(
        "version: 1\nname: p\ntrigger: { datasets: [] }\ntasks:\n  t:\n    command: [x]\n",
    )
    .unwrap_err();
    assert!(
        empty
            .iter()
            .any(|x| x.kind == K::InvalidValue && x.path == "trigger.datasets"),
        "{empty}"
    );
    let missing =
        load_pipeline("version: 1\nname: p\ntrigger: {}\ntasks:\n  t:\n    command: [x]\n")
            .unwrap_err();
    assert!(
        missing
            .iter()
            .any(|x| x.kind == K::MissingField && x.path == "trigger.datasets"),
        "{missing}"
    );
}

#[test]
fn limits_on_counts() {
    let many: Vec<String> = (0..33).map(|i| format!("d{i}")).collect();
    let text = format!(
        "version: 1\nname: p\ntrigger: {{ datasets: [{}] }}\ntasks:\n  t:\n    command: [x]\n    produces: [{}]\n",
        many.join(", "),
        many[..17].join(", ")
    );
    let d = load_pipeline(&text).unwrap_err();
    let has = |path: &str| {
        d.iter()
            .any(|x| x.kind == K::InvalidValue && x.path == path)
    };
    assert!(has("trigger.datasets"), "{d}");
    assert!(has("tasks.t.produces"), "{d}");
}

#[test]
fn a_pipeline_cannot_trigger_itself_and_mapped_tasks_cannot_produce() {
    let d = load_pipeline(
        r#"
version: 1
name: p
trigger: { datasets: [loop] }
tasks:
  l:
    command: [x]
    produces: [loop]
"#,
    )
    .unwrap_err();
    let has = |path: &str| {
        d.iter()
            .any(|x| x.kind == K::InvalidValue && x.path == path)
    };
    assert!(has("trigger.datasets"), "{d}");

    let d = load_pipeline(
        r#"
version: 1
name: p
tasks:
  l:
    command: [x]
  m:
    depends_on: [l]
    map: { over: l }
    command: [x]
    produces: [parts]
"#,
    )
    .unwrap_err();
    assert!(
        d.iter()
            .any(|x| x.kind == K::InvalidValue && x.path == "tasks.m.produces"),
        "{d}"
    );
}
