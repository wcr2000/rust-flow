//! RF-113: worker pools, runners without a tick, and draining.
//! See specs/RF-113-worker-pool.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::{Duration, Instant};

use rustflow_core::{Clock, RunState, SystemClock, TaskState, UnixMillis};
use rustflow_dag::load_pipeline;
use rustflow_scheduler::{ParamInput, Runner, RunnerConfig, create_manual_run_with_params, tick};
use rustflow_storage::Store;

fn now() -> UnixMillis {
    SystemClock.now()
}

const TWO_POOLS: &str = "version: 1\nname: p\ntasks:\n  light:\n    command: [\"true\"]\n  heavy:\n    pool: big\n    command: [\"true\"]\n";

fn start(store: &mut Store, pipeline: &str) -> String {
    create_manual_run_with_params(store, pipeline, None, ParamInput::None, now())
        .unwrap()
        .run_id()
        .to_owned()
}

fn runner(pools: &[&str], tick: bool) -> Runner {
    Runner::new(RunnerConfig {
        parallel: 4,
        pools: pools.iter().map(|p| (*p).to_owned()).collect(),
        tick,
        ..RunnerConfig::default()
    })
}

fn state(store: &Store, run: &str, task: &str) -> TaskState {
    store.task(run, task).unwrap().unwrap().state
}

/// Step until `done` holds or 20 seconds pass.
fn step_until(store: &mut Store, runners: &mut [&mut Runner], done: impl Fn(&Store) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done(store) {
        for r in runners.iter_mut() {
            r.step(store, now()).unwrap();
        }
        assert!(Instant::now() < deadline, "timed out");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn the_pool_field_decodes_and_defaults() {
    let spec = load_pipeline(TWO_POOLS).unwrap();
    assert_eq!(spec.tasks["light"].pool(), "default");
    assert_eq!(spec.tasks["heavy"].pool(), "big");
    for bad in ["\"\"", "'a b'", "[x]", &format!("'{}'", "a".repeat(65))] {
        let text =
            format!("version: 1\nname: p\ntasks:\n  t:\n    pool: {bad}\n    command: [x]\n");
        assert!(load_pipeline(&text).is_err(), "{bad}");
    }
}

#[test]
fn a_runner_starts_only_tasks_of_its_pools() {
    let mut store = Store::open_in_memory().unwrap();
    let run = start(&mut store, TWO_POOLS);
    let mut default_only = runner(&["default"], true);
    step_until(&mut store, &mut [&mut default_only], |s| {
        state(s, &run, "light") == TaskState::Succeeded
    });
    // Nobody serves `big` yet.
    for _ in 0..20 {
        default_only.step(&mut store, now()).unwrap();
    }
    assert_eq!(state(&store, &run, "heavy"), TaskState::Ready);
    let mut big = runner(&["big"], false);
    step_until(&mut store, &mut [&mut default_only, &mut big], |s| {
        s.run(&run).unwrap().unwrap().state == RunState::Succeeded
    });
    let heavy = store
        .attempts(&run)
        .unwrap()
        .into_iter()
        .find(|a| a.task_id == "heavy")
        .unwrap();
    assert_eq!(heavy.worker_id, big.worker_id());
}

#[test]
fn a_runner_without_a_tick_needs_a_scheduler() {
    let mut store = Store::open_in_memory().unwrap();
    let run = start(&mut store, TWO_POOLS);
    let mut worker = runner(&[], false);
    for _ in 0..10 {
        worker.step(&mut store, now()).unwrap();
    }
    // Nothing moved the run's tasks to ready.
    assert_eq!(state(&store, &run, "light"), TaskState::Pending);
    tick(&mut store, now()).unwrap();
    step_until(&mut store, &mut [&mut worker], |s| {
        state(s, &run, "light") == TaskState::Succeeded
            && state(s, &run, "heavy") == TaskState::Succeeded
    });
}

#[test]
fn a_draining_runner_starts_nothing_but_finishes_what_runs() {
    let mut store = Store::open_in_memory().unwrap();
    let slow = "version: 1\nname: s\ntasks:\n  a:\n    command: [sleep, '0.5']\n  b:\n    depends_on: [a]\n    command: [\"true\"]\n";
    let run = start(&mut store, slow);
    let mut r = runner(&[], true);
    step_until(&mut store, &mut [&mut r], |s| {
        state(s, &run, "a") == TaskState::Running
    });
    r.drain();
    assert!(r.is_draining());
    step_until(&mut store, &mut [&mut r], |s| {
        state(s, &run, "a") == TaskState::Succeeded
    });
    assert_eq!(r.active(), 0);
    for _ in 0..20 {
        r.step(&mut store, now()).unwrap();
    }
    // `b` became ready but a draining runner does not start it.
    assert_eq!(state(&store, &run, "b"), TaskState::Ready);
}
