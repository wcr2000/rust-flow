//! RF-007: the runner loses no output or result when the store fails for a
//! while, and records a process stopped for a canceled run as canceled.
//! See specs/RF-007-cli-and-api.md, section Runner.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;
use std::time::{Duration, Instant};

use rustflow_core::{AttemptState, Clock, RunState, SystemClock, TaskState, UnixMillis};
use rustflow_scheduler::{AttemptEnd, Runner, RunnerConfig, create_manual_run};
use rustflow_storage::{LogStream, Store};

fn now() -> UnixMillis {
    SystemClock.now()
}

fn db_path(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "rustflow-rf007-{name}-{}-{}",
        std::process::id(),
        rustflow_core::random_hex(4)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("rustflow.db")
}

fn wait_until(limit: Duration, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + limit;
    while !f() {
        assert!(Instant::now() < deadline, "condition not met in {limit:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

const ONE: &str = "version: 1\nname: one\ntasks:\n  work:\n    command: [sh, -c, 'echo before; sleep 0.3; echo after']\n";

#[test]
fn output_and_results_written_while_the_store_fails_are_kept_and_written_later() {
    let db = db_path("store-fail");
    let mut store = Store::open(&db).unwrap();
    let run_id = create_manual_run(&mut store, ONE, None, now())
        .unwrap()
        .run_id()
        .to_owned();
    let mut runner = Runner::new(RunnerConfig::default());
    wait_until(Duration::from_secs(10), || {
        runner.step(&mut store, now()).unwrap();
        runner.active() == 1
    });

    // Break log and attempt writes behind the store's back.
    let raw = rusqlite::Connection::open(&db).unwrap();
    raw.execute_batch("ALTER TABLE log_chunk RENAME TO log_chunk_away;")
        .unwrap();
    // The process finishes while the store cannot take its output.
    std::thread::sleep(Duration::from_millis(800));
    for _ in 0..5 {
        assert!(
            runner.step(&mut store, now()).is_err(),
            "the store is broken"
        );
        assert_eq!(
            runner.active(),
            1,
            "the unrecorded attempt is still counted"
        );
    }
    assert_eq!(
        store.task(&run_id, "work").unwrap().unwrap().state,
        TaskState::Running,
        "no result is recorded before its output"
    );

    raw.execute_batch("ALTER TABLE log_chunk_away RENAME TO log_chunk;")
        .unwrap();
    let report = runner.step(&mut store, now()).unwrap();
    assert_eq!(report.finished.len(), 1, "{report:?}");
    assert_eq!(report.finished[0].end, AttemptEnd::Exited(0));
    assert_eq!(runner.active(), 0);

    let attempt = store.attempts(&run_id).unwrap().pop().unwrap();
    assert_eq!(attempt.state, AttemptState::Succeeded);
    let stdout: Vec<u8> = store
        .logs(attempt.attempt_id, None, 100)
        .unwrap()
        .into_iter()
        .filter(|c| c.stream == LogStream::Stdout)
        .flat_map(|c| c.data)
        .collect();
    assert_eq!(String::from_utf8_lossy(&stdout), "before\nafter\n");
    wait_until(Duration::from_secs(5), || {
        runner.step(&mut store, now()).unwrap();
        store.run(&run_id).unwrap().unwrap().state == RunState::Succeeded
    });
}

const LONG: &str = "version: 1\nname: long\ntasks:\n  work:\n    command: [sleep, '30']\n";

#[test]
fn a_process_stopped_for_a_canceled_run_is_recorded_as_canceled_even_at_shutdown() {
    let mut store = Store::open_for_tests().unwrap();
    let run_id = create_manual_run(&mut store, LONG, None, now())
        .unwrap()
        .run_id()
        .to_owned();
    let mut runner = Runner::new(RunnerConfig::default());
    wait_until(Duration::from_secs(10), || {
        runner.step(&mut store, now()).unwrap();
        runner.active() == 1
    });
    assert!(store.request_cancel(&run_id, now()).unwrap());
    // One step asks the process to stop; shut down before it is collected.
    runner.step(&mut store, now()).unwrap();
    let stopped = runner.shutdown(&mut store, now()).unwrap();
    assert_eq!(stopped, 0, "the cancel, not the shutdown, stopped it");
    let attempt = store.attempts(&run_id).unwrap().pop().unwrap();
    assert_eq!(attempt.state, AttemptState::Canceled, "{attempt:?}");
}
