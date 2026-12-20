//! RF-116 part 3: stored variables resolved at task start.
//! See specs/RF-116-secrets-and-variables.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::{Duration, Instant};

use rustflow_core::{Clock, RunState, SystemClock, UnixMillis};
use rustflow_scheduler::{Runner, RunnerConfig, create_manual_run};
use rustflow_storage::Store;

fn now() -> UnixMillis {
    SystemClock.now()
}

fn drive(runner: &mut Runner, store: &mut Store, run_id: &str) -> RunState {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        runner.step(store, now()).unwrap();
        let state = store.run(run_id).unwrap().unwrap().state;
        if (state.is_terminal() || state == RunState::NeedsReview) && runner.active() == 0 {
            return state;
        }
        assert!(Instant::now() < deadline, "run still {state}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn run_pipeline(store: &mut Store, pipeline: &str, config: RunnerConfig) -> (String, RunState) {
    let run_id = create_manual_run(store, pipeline, None, now())
        .unwrap()
        .run_id()
        .to_owned();
    let mut runner = Runner::new(config);
    let state = drive(&mut runner, store, &run_id);
    (run_id, state)
}

#[test]
fn a_variable_reference_reads_the_store_at_task_start() {
    let mut store = Store::open_for_tests().unwrap();
    store
        .set_variable("api_endpoint", "https://v1.example", now())
        .unwrap();
    let pipeline = "version: 1\nname: vars\ntasks:\n  t:\n    command: [sh, -c, 'test \"$ENDPOINT\" = https://v1.example']\n    env:\n      ENDPOINT: {variable: api_endpoint}\n";
    let (run_id, state) = run_pipeline(
        &mut store,
        pipeline,
        RunnerConfig {
            parallel: 1,
            ..RunnerConfig::default()
        },
    );
    assert_eq!(state, RunState::Succeeded);
    let attempt = store.attempts(&run_id).unwrap().pop().unwrap();
    assert_eq!(attempt.exit_code, Some(0));
}

#[test]
fn a_missing_variable_fails_the_attempt_before_start_and_retries() {
    let pipeline = "version: 1\nname: vars\ntasks:\n  t:\n    command: [sh, -c, 'echo started']\n    env:\n      ENDPOINT: {variable: api_endpoint}\n    max_attempts: 2\n    retry_delay_seconds: 0\n    idempotent: true\n";
    let mut store = Store::open_for_tests().unwrap();
    let (run_id, state) = run_pipeline(
        &mut store,
        pipeline,
        RunnerConfig {
            parallel: 1,
            ..RunnerConfig::default()
        },
    );
    assert_eq!(state, RunState::Failed);
    let attempts = store.attempts(&run_id).unwrap();
    assert_eq!(attempts.len(), 2, "the retry policy applies (RF-005)");
    for a in &attempts {
        let err = a.error.clone().unwrap_or_default();
        assert!(err.contains("task variable ENDPOINT"), "{err}");
        assert!(err.contains("api_endpoint"), "{err}");
        assert!(err.contains("not set"), "{err}");
        assert_eq!(a.exit_code, None, "no process was started");
    }
}

#[test]
fn each_attempt_reads_the_variable_again() {
    let mut store = Store::open_for_tests().unwrap();
    store
        .set_variable("endpoint", "first-value", now())
        .unwrap();
    let pipeline = "version: 1\nname: flip\ntasks:\n  t:\n    command: [sh, -c, 'test \"$ENDPOINT\" = second-value']\n    env:\n      ENDPOINT: {variable: endpoint}\n    max_attempts: 2\n    retry_delay_seconds: 1\n    idempotent: true\n";
    let run_id = create_manual_run(&mut store, pipeline, None, now())
        .unwrap()
        .run_id()
        .to_owned();
    let mut runner = Runner::new(RunnerConfig {
        parallel: 1,
        ..RunnerConfig::default()
    });
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        runner.step(&mut store, now()).unwrap();
        if store.attempts(&run_id).unwrap().len() == 1 && runner.active() == 0 {
            break;
        }
        assert!(Instant::now() < deadline, "first attempt did not finish");
        std::thread::sleep(Duration::from_millis(10));
    }
    // The value changes while the run waits for its retry: the next attempt
    // resolves the stored value again.
    store
        .set_variable("endpoint", "second-value", now())
        .unwrap();
    let state = drive(&mut runner, &mut store, &run_id);
    assert_eq!(state, RunState::Succeeded);
    let attempts = store.attempts(&run_id).unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].exit_code, Some(1));
    assert_eq!(attempts[1].exit_code, Some(0));
}
