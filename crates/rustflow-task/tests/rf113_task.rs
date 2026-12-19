//! RF-113: the native task helper. See specs/RF-113-worker-pool.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::HashMap;

use rustflow_task::{Json, MAX_OUTPUT_BYTES, TaskContext};

fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let map: HashMap<String, String> = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    move |name| map.get(name).cloned()
}

#[test]
fn the_context_is_read_from_the_environment() {
    let ctx = TaskContext::from_lookup(env(&[
        ("RUSTFLOW_RUN_ID", "r1"),
        ("RUSTFLOW_TASK_ID", "each[3]"),
        ("RUSTFLOW_ATTEMPT", "2"),
        ("RUSTFLOW_MAP_INDEX", "3"),
        ("RUSTFLOW_OUTPUT_FILE", "/tmp/out.json"),
    ]))
    .unwrap();
    assert_eq!(ctx.run_id, "r1");
    assert_eq!(ctx.task_id, "each[3]");
    assert_eq!(ctx.attempt, 2);
    assert_eq!(ctx.map_index, Some(3));
    assert_eq!(ctx.output_file.unwrap().to_str(), Some("/tmp/out.json"));

    let plain = TaskContext::from_lookup(env(&[
        ("RUSTFLOW_RUN_ID", "r1"),
        ("RUSTFLOW_TASK_ID", "t"),
        ("RUSTFLOW_ATTEMPT", "1"),
    ]))
    .unwrap();
    assert_eq!(plain.map_index, None);
    assert_eq!(plain.output_file, None);
}

#[test]
fn a_missing_or_bad_context_is_an_error() {
    assert!(TaskContext::from_lookup(env(&[])).is_err());
    for attempt in ["0", "x", ""] {
        assert!(
            TaskContext::from_lookup(env(&[
                ("RUSTFLOW_RUN_ID", "r"),
                ("RUSTFLOW_TASK_ID", "t"),
                ("RUSTFLOW_ATTEMPT", attempt),
            ]))
            .is_err(),
            "{attempt:?}"
        );
    }
}

#[test]
fn output_is_written_compact_and_limited() {
    let dir = std::env::temp_dir().join(format!("rf113-task-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("out.json");
    let ctx = TaskContext {
        run_id: "r".into(),
        task_id: "t".into(),
        attempt: 1,
        map_index: None,
        output_file: Some(file.clone()),
    };
    ctx.write_output(&Json::parse(r#"{ "a" : [1, 2] }"#).unwrap())
        .unwrap();
    assert_eq!(std::fs::read_to_string(&file).unwrap(), r#"{"a":[1,2]}"#);

    let big = Json::parse(&format!("\"{}\"", "x".repeat(MAX_OUTPUT_BYTES))).unwrap();
    assert!(ctx.write_output(&big).is_err());
    let none = TaskContext {
        output_file: None,
        ..ctx
    };
    assert!(none.write_output(&Json::parse("1").unwrap()).is_err());
    let _ = std::fs::remove_dir_all(&dir);
}
