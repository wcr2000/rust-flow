//! RF-113: versioned task bundles (ADR-020): a pipeline that names a
//! `bundle` runs only on a runner started with that label.
//! See specs/RF-113-worker-pool.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::{Duration, Instant};

use rustflow_core::{Clock, SystemClock, TaskState, UnixMillis};
use rustflow_scheduler::{ParamInput, Runner, RunnerConfig, create_manual_run_with_params};
use rustflow_storage::Store;

fn now() -> UnixMillis {
    SystemClock.now()
}

const VERSIONED: &str =
    "version: 1\nname: p\nbundle: v1.2.3\ntasks:\n  t:\n    command: [\"true\"]\n";

const PLAIN: &str = "version: 1\nname: p\ntasks:\n  t:\n    command: [\"true\"]\n";

fn start(store: &mut Store, pipeline: &str) -> String {
    create_manual_run_with_params(store, pipeline, None, ParamInput::None, now())
        .unwrap()
        .run_id()
        .to_owned()
}

fn runner(bundle: Option<&str>, tick: bool) -> Runner {
    Runner::new(RunnerConfig {
        parallel: 4,
        bundle: bundle.map(str::to_owned),
        tick,
        ..RunnerConfig::default()
    })
}

fn state(store: &Store, run: &str, task: &str) -> TaskState {
    store.task(run, task).unwrap().unwrap().state
}

/// Step until `done` holds or 20 seconds pass.
fn step_until(store: &mut Store, r: &mut Runner, done: impl Fn(&Store) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done(store) {
        r.step(store, now()).unwrap();
        assert!(Instant::now() < deadline, "timed out");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn a_versioned_pipeline_waits_for_a_worker_with_its_bundle() {
    let mut store = Store::open_for_tests().unwrap();
    let run = start(&mut store, VERSIONED);
    // The run's snapshot is the pipeline version, so the label a run was
    // created with stays fixed even if the file changes later.
    assert!(
        store
            .snapshot(&run)
            .unwrap()
            .unwrap()
            .contains("bundle: v1.2.3")
    );
    // A runner without a bundle and one with another label leave it ready.
    let mut no_bundle = runner(None, true);
    let mut other = runner(Some("v2"), true);
    for _ in 0..20 {
        no_bundle.step(&mut store, now()).unwrap();
        other.step(&mut store, now()).unwrap();
    }
    assert_eq!(state(&store, &run, "t"), TaskState::Ready);
    let mut mine = runner(Some("v1.2.3"), true);
    step_until(&mut store, &mut mine, |s| {
        state(s, &run, "t") == TaskState::Succeeded
    });
}

#[test]
fn an_unversioned_pipeline_runs_on_any_worker() {
    let mut store = Store::open_for_tests().unwrap();
    let run = start(&mut store, PLAIN);
    let mut versioned = runner(Some("v1.2.3"), true);
    step_until(&mut store, &mut versioned, |s| {
        state(s, &run, "t") == TaskState::Succeeded
    });
}

#[test]
fn a_one_shot_run_ignores_the_bundle() {
    let mut store = Store::open_for_tests().unwrap();
    let run = start(&mut store, VERSIONED);
    // `rustflow run` runs the pipeline in place (`only_run`, no --bundle).
    let mut one_shot = Runner::new(RunnerConfig {
        only_run: Some(run.clone()),
        bundle: None,
        tick: true,
        ..RunnerConfig::default()
    });
    step_until(&mut store, &mut one_shot, |s| {
        state(s, &run, "t") == TaskState::Succeeded
    });
}
