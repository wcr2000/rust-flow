//! RF-113: a process task's `resources.memory` reaches the worker executor
//! and the attempt runs under the limit or is refused (ADR-033). See
//! specs/RF-113-worker-pool.md, "Per-task memory limit".

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::{Duration, Instant};

use rustflow_core::{Clock, SystemClock, TaskState, UnixMillis};
use rustflow_scheduler::{ParamInput, Runner, RunnerConfig, create_manual_run_with_params};
use rustflow_storage::Store;

/// A task that touches 64 MiB under a 16 MiB limit. A worker that enforces
/// the limit kills it; a worker that cannot enforce it refuses the attempt.
/// A worker that ignores the limit lets it succeed, which must not happen.
const HOG_PIPELINE: &str = r#"version: 1
name: limited
tasks:
  hog:
    resources:
      memory: 16Mi
    command: ["/bin/sh", "-c", "s=a; i=0; while [ $i -lt 26 ]; do s=$s$s; i=$((i+1)); done; echo ${#s}"]
"#;

const SMALL_PIPELINE: &str = r#"version: 1
name: small
tasks:
  tiny:
    resources:
      memory: 64Mi
    command: ["/bin/sh", "-c", "echo ok"]
"#;

fn now() -> UnixMillis {
    SystemClock.now()
}

fn state(store: &Store, run: &str, task: &str) -> TaskState {
    store.task(run, task).unwrap().unwrap().state
}

/// Run `task` of `pipeline` to a terminal state, or fail after 40 s.
fn run_to_end(pipeline: &str, task: &str) -> (Store, String) {
    let mut store = Store::open_for_tests().unwrap();
    let run = create_manual_run_with_params(&mut store, pipeline, None, ParamInput::None, now())
        .unwrap()
        .run_id()
        .to_owned();
    let mut runner = Runner::new(RunnerConfig {
        parallel: 2,
        tick: true,
        ..RunnerConfig::default()
    });
    let deadline = Instant::now() + Duration::from_secs(40);
    while !state(&store, &run, task).is_terminal() {
        runner.step(&mut store, now()).unwrap();
        assert!(Instant::now() < deadline, "timed out waiting for {task}");
        std::thread::sleep(Duration::from_millis(10));
    }
    (store, run)
}

#[test]
fn a_task_over_its_memory_limit_never_succeeds() {
    let (store, run) = run_to_end(HOG_PIPELINE, "hog");
    assert_eq!(state(&store, &run, "hog"), TaskState::Failed);
    let attempts = store.attempts(&run).unwrap();
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    let error = attempts[0].error.clone().unwrap_or_default();
    let refused = error.contains("resources.memory");
    let killed = error.contains("killed by signal 9");
    assert!(
        refused || killed,
        "expected a refusal or an OOM kill, got {error:?}"
    );
    if refused {
        assert!(
            error.contains("task hog"),
            "the refusal names the task: {error}"
        );
    }
}

#[test]
fn a_limited_task_that_stays_under_its_limit_is_refused_or_succeeds() {
    let (store, run) = run_to_end(SMALL_PIPELINE, "tiny");
    match state(&store, &run, "tiny") {
        // A host with cgroup v2 delegation ran it under the limit.
        TaskState::Succeeded => {}
        // A host without delegation refused the attempt and named the field.
        TaskState::Failed => {
            let error = store.attempts(&run).unwrap()[0]
                .error
                .clone()
                .unwrap_or_default();
            assert!(error.contains("resources.memory"), "{error}");
            assert!(error.contains("task tiny"), "{error}");
        }
        other => panic!("a 64 MiB task with a 64 MiB limit ended {other:?}"),
    }
}
