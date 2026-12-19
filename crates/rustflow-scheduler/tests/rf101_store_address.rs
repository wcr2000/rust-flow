//! RF-101: the store's address (it may hold the database password) is never
//! handed to a task. See specs/RF-101-postgres-store.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::{Duration, Instant};

use rustflow_core::{Clock, RunState, SystemClock};
use rustflow_scheduler::{Runner, RunnerConfig, create_manual_run};
use rustflow_storage::Store;

const URL: &str = "postgres://rustflow:db-pa55word@db/rustflow";

fn lookup(name: &str) -> Option<String> {
    (name == "RUSTFLOW_DATABASE_URL").then(|| URL.to_owned())
}

#[test]
fn a_task_cannot_ask_for_the_store_address() {
    let mut store = Store::open_for_tests().unwrap();
    let p = "version: 1\nname: leak\ntasks:\n  t:\n    command: [sh, -c, 'echo \"$DB\"']\n    env:\n      DB: {from_env: RUSTFLOW_DATABASE_URL}\n";
    let run_id = create_manual_run(&mut store, p, None, SystemClock.now())
        .unwrap()
        .run_id()
        .to_owned();
    let mut runner = Runner::new(RunnerConfig {
        parallel: 1,
        env_lookup: lookup,
        ..RunnerConfig::default()
    });
    let deadline = Instant::now() + Duration::from_secs(20);
    let state = loop {
        runner.step(&mut store, SystemClock.now()).unwrap();
        let state = store.run(&run_id).unwrap().unwrap().state;
        if (state.is_terminal() || state == RunState::NeedsReview) && runner.active() == 0 {
            break state;
        }
        assert!(Instant::now() < deadline, "run still {state}");
        std::thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(state, RunState::Failed);
    let mut seen = String::new();
    for a in store.attempts(&run_id).unwrap() {
        if let Some(e) = &a.error {
            seen.push_str(e);
        }
        for c in store.logs(a.attempt_id, None, 1000).unwrap() {
            seen.push_str(&String::from_utf8_lossy(&c.data));
        }
    }
    assert!(seen.contains("RUSTFLOW_DATABASE_URL"), "{seen}");
    assert!(!seen.contains("db-pa55word"), "{seen}");
}
