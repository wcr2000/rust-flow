//! RF-104: sensors (`sensor:`) in the pipeline schema.
//! See specs/RF-104-sensors.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_dag::{
    DEFAULT_POKE_INTERVAL_SECONDS, DiagnosticKind as K, Diagnostics, MAX_POKE_INTERVAL_SECONDS,
    MAX_SENSOR_TIMEOUT_SECONDS, TriggerRule, load_pipeline,
};

fn errors(yaml: &str) -> Diagnostics {
    match load_pipeline(yaml) {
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

/// A pipeline with one task `t` running `command`, plus extra indented lines.
fn task(extra: &str) -> String {
    format!("version: 1\nname: p\ntasks:\n  t:\n    command: [probe, --ready]\n{extra}")
}

#[test]
fn a_sensor_task_decodes_with_defaults() {
    let spec = load_pipeline(&task("    sensor: { timeout_seconds: 3600 }\n")).unwrap();
    let t = &spec.tasks["t"];
    let s = t.sensor.unwrap();
    assert_eq!(DEFAULT_POKE_INTERVAL_SECONDS, 30);
    assert_eq!(s.poke_interval_seconds, DEFAULT_POKE_INTERVAL_SECONDS);
    assert_eq!(s.timeout_seconds, 3600);
    assert_eq!(t.command, ["probe", "--ready"]);
    assert_eq!(t.timeout_seconds, None);
    assert!(!t.idempotent);
}

#[test]
fn the_limits_are_inclusive() {
    let spec = load_pipeline(&task(
        "    sensor: { poke_interval_seconds: 3600, timeout_seconds: 604800 }\n",
    ))
    .unwrap();
    let s = spec.tasks["t"].sensor.unwrap();
    assert_eq!(MAX_POKE_INTERVAL_SECONDS, 3600);
    assert_eq!(MAX_SENSOR_TIMEOUT_SECONDS, 604_800);
    assert_eq!(s.poke_interval_seconds, 3600);
    assert_eq!(s.timeout_seconds, 604_800);
}

#[test]
fn a_sensor_keeps_the_ordinary_task_fields() {
    let spec = load_pipeline(
        "version: 1\nname: p\ntasks:\n  l:\n    command: [x]\n  t:\n    depends_on: [l]\n    \
         command: [probe]\n    timeout_seconds: 45\n    idempotent: true\n    \
         trigger_rule: all_done\n    allow_failure: true\n    pool: io\n    \
         max_concurrency: 2\n    map: { over: l, path: items }\n    \
         sensor: { poke_interval_seconds: 5, timeout_seconds: 600 }\n",
    )
    .unwrap();
    let t = &spec.tasks["t"];
    let s = t.sensor.unwrap();
    assert_eq!(s.poke_interval_seconds, 5);
    assert_eq!(s.timeout_seconds, 600);
    assert_eq!(t.timeout_seconds, Some(45));
    assert!(t.idempotent);
    assert_eq!(t.trigger_rule, TriggerRule::AllDone);
    assert!(t.allow_failure);
    assert_eq!(t.pool(), "io");
    assert_eq!(t.max_concurrency, Some(2));
    assert_eq!(t.map.as_ref().unwrap().over.as_str(), "l");
    assert!(spec.tasks["l"].sensor.is_none());
}

#[test]
fn defaults_do_not_give_a_sensor_retry_settings() {
    let spec = load_pipeline(
        "version: 1\nname: p\ndefaults:\n  max_attempts: 5\n  retry_delay_seconds: 20\n\
         tasks:\n  s:\n    command: [probe]\n    sensor: { timeout_seconds: 60 }\n  \
         t:\n    command: [x]\n",
    )
    .unwrap();
    assert_eq!(spec.tasks["s"].max_attempts, None);
    assert_eq!(spec.tasks["s"].retry_delay_seconds, None);
    assert_eq!(spec.tasks["s"].sensor.unwrap().timeout_seconds, 60);
    assert_eq!(spec.tasks["t"].max_attempts, Some(5));
    assert_eq!(spec.tasks["t"].retry_delay_seconds, Some(20));
}

#[test]
fn sensor_errors_are_reported() {
    let d = errors(
        r#"
version: 1
name: p
tasks:
  a:
    command: [x]
    sensor: 5
  b:
    command: [x]
    sensor: {}
  c:
    command: [x]
    sensor: { poke_interval_seconds: 0, timeout_seconds: 0 }
  d:
    command: [x]
    sensor: { poke_interval_seconds: 3601, timeout_seconds: 604801 }
  e:
    command: [x]
    sensor: { poke_interval_seconds: 120, timeout_seconds: 60 }
  f:
    command: [x]
    max_attempts: 3
    retry_delay_seconds: 5
    sensor: { timeout_seconds: 60 }
  g:
    runtime: container
    image: registry.example.com/etl:1.0
    command: [x]
    sensor: { timeout_seconds: 60 }
  h:
    command: [x]
    sensor: { timeout_seconds: 60, every: 5 }
  i:
    command: [x]
    sensor: { timeout_seconds: 60, timeout_seconds: 120 }
  j:
    command: [x]
    sensor: { poke_interval_seconds: "30", timeout_seconds: 60 }
"#,
    );
    assert_has(&d, K::InvalidType, "tasks.a.sensor");
    assert_has(&d, K::MissingField, "tasks.b.sensor.timeout_seconds");
    assert_has(&d, K::InvalidValue, "tasks.c.sensor.poke_interval_seconds");
    assert_has(&d, K::InvalidValue, "tasks.c.sensor.timeout_seconds");
    assert_has(&d, K::InvalidValue, "tasks.d.sensor.poke_interval_seconds");
    assert_has(&d, K::InvalidValue, "tasks.d.sensor.timeout_seconds");
    assert_has(&d, K::InvalidValue, "tasks.e.sensor.poke_interval_seconds");
    assert_has(&d, K::InvalidValue, "tasks.f.max_attempts");
    assert_has(&d, K::InvalidValue, "tasks.f.retry_delay_seconds");
    assert_has(&d, K::InvalidValue, "tasks.g.sensor");
    assert_has(&d, K::UnknownField, "tasks.h.sensor.every");
    assert_has(&d, K::DuplicateKey, "tasks.i.sensor.timeout_seconds");
    assert_has(&d, K::InvalidType, "tasks.j.sensor.poke_interval_seconds");
}
