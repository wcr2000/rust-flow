//! RF-102: `start_date` and `run_immediately` in the pipeline schema.
//! See specs/RF-102-backfill-and-intervals.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_dag::{DiagnosticKind as K, Diagnostics, load_pipeline};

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

fn base(extra: &str) -> String {
    format!(
        "version: 1\nname: p\nschedule: \"0 0 * * *\"\n{extra}tasks:\n  a:\n    command: [\"true\"]\n"
    )
}

#[test]
fn start_date_and_run_immediately_default_off() {
    let spec = load_pipeline(&base("")).unwrap();
    assert_eq!(spec.start_date, None);
    assert!(!spec.run_immediately);
}

#[test]
fn start_date_accepts_a_date_a_utc_timestamp_and_an_offset_timestamp() {
    for value in [
        "2026-12-01",
        "2026-12-01T00:00:00Z",
        "2026-12-01T00:00:00+07:00",
        "2026-12-01T00:00:00.000-05:00",
        "2024-02-29",
    ] {
        let yaml = base(&format!("start_date: \"{value}\"\n"));
        let spec = load_pipeline(&yaml).unwrap_or_else(|d| panic!("{value}: {d}"));
        assert_eq!(spec.start_date.as_deref(), Some(value));
    }
}

#[test]
fn start_date_rejects_bad_dates_and_naive_timestamps() {
    for value in [
        "",
        "  ",
        "2026-02-30",
        "2026-13-01",
        "2026-12-01T00:00:00",
        "2026-12-01 00:00:00Z",
        "2026-12-01T25:00:00Z",
        "2026-12-01T00:00:00+07",
        "yesterday",
        "2026-12-01T00:00:00Z ",
    ] {
        let yaml = base(&format!("start_date: \"{value}\"\n"));
        let d = errors(&yaml);
        assert_has(&d, K::InvalidValue, "start_date");
    }
}

#[test]
fn start_date_must_be_a_string() {
    for yaml_value in ["20261201", "[2026-12-01]", "{date: 2026-12-01}", "true"] {
        let d = errors(&base(&format!("start_date: {yaml_value}\n")));
        assert!(
            d.iter().any(|x| x.path == "start_date"),
            "{yaml_value}: {d}"
        );
    }
}

#[test]
fn run_immediately_must_be_a_boolean() {
    let spec = load_pipeline(&base("run_immediately: true\n")).unwrap();
    assert!(spec.run_immediately);
    let spec = load_pipeline(&base("run_immediately: false\n")).unwrap();
    assert!(!spec.run_immediately);
    for yaml_value in ["\"true\"", "1", "\"yes\""] {
        let d = errors(&base(&format!("run_immediately: {yaml_value}\n")));
        assert_has(&d, K::InvalidType, "run_immediately");
    }
}

#[test]
fn start_date_and_run_immediately_need_a_schedule() {
    let yaml = "version: 1\nname: p\nstart_date: \"2026-12-01\"\nrun_immediately: true\n\
                tasks:\n  a:\n    command: [\"true\"]\n";
    let d = errors(yaml);
    assert_has(&d, K::InvalidValue, "start_date");
    assert_has(&d, K::InvalidValue, "run_immediately");
    assert!(d.iter().any(|x| x.message.contains("without `schedule`")));
}
