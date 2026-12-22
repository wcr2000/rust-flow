//! RF-003: a run-level timeout (ADR-027).
//! See specs/RF-003-run-persistence.md and docs/adr/ADR-027-run-timeout.md.
//!
//! `DEFAULT_LEASE` is 30 s, so every tick here that is meant to reach the
//! run timeout stays inside a live lease: a lease that expires first moves
//! the running task to `needs_review` and the timeout then cancels it.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::{RunState, TaskState, UnixMillis};
use rustflow_scheduler::{
    AttemptEnd, DEFAULT_LEASE, create_run_from_pipeline, record_result, tick,
};
use rustflow_storage::{Claim, Store, Trigger};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);

fn at(ms: i64) -> UnixMillis {
    UnixMillis(T0.0 + ms)
}

fn lease(now: UnixMillis) -> UnixMillis {
    UnixMillis(now.0 + i64::try_from(DEFAULT_LEASE.as_millis()).unwrap())
}

const TIMED: &str = r#"
version: 1
name: etl
run_timeout_seconds: 20
tasks:
  a:
    command: ["true"]
  b:
    command: ["true"]
  c:
    command: ["true"]
    depends_on: [a]
"#;

fn create(store: &mut Store, pipeline: &str, key: &str, now: UnixMillis) -> String {
    create_run_from_pipeline(store, pipeline, key, Trigger::Manual, None, now)
        .expect("create")
        .run_id()
        .to_owned()
}

fn run_state(store: &Store, id: &str) -> RunState {
    store.run(id).unwrap().unwrap().state
}

fn task_state(store: &Store, id: &str, task: &str) -> TaskState {
    store.task(id, task).unwrap().unwrap().state
}

fn claim(store: &mut Store, run: &str, task: &str, now: UnixMillis) -> Claim {
    store.claim(run, task, "w", lease(now), now).expect("claim")
}

#[test]
fn a_run_past_its_timeout_cancels_the_rest_and_ends_failed() {
    let mut store = Store::open_for_tests().unwrap();
    let run = create(&mut store, TIMED, "k", at(0));
    tick(&mut store, at(0)).unwrap();
    assert_eq!(run_state(&store, &run), RunState::Running);
    let ca = claim(&mut store, &run, "a", at(1));
    // A tick before the limit changes nothing.
    let report = tick(&mut store, at(2)).unwrap();
    assert!(report.timed_out.is_empty());
    assert_eq!(task_state(&store, &run, "a"), TaskState::Running);
    assert_eq!(task_state(&store, &run, "b"), TaskState::Ready);
    assert!(!store.run(&run).unwrap().unwrap().cancel_requested);

    // At exactly 20 s after the run started the timeout fires: the waiting
    // tasks are canceled and the running one is left to the runner.
    let report = tick(&mut store, at(20_000)).unwrap();
    assert_eq!(report.timed_out, vec![run.clone()]);
    let record = store.run(&run).unwrap().unwrap();
    assert!(record.cancel_requested);
    assert!(store.timed_out(&run).unwrap());
    assert_eq!(task_state(&store, &run, "a"), TaskState::Running);
    assert_eq!(task_state(&store, &run, "b"), TaskState::Canceled);
    assert_eq!(task_state(&store, &run, "c"), TaskState::Canceled);
    assert_eq!(run_state(&store, &run), RunState::Running);
    let events = store.events(&run).unwrap();
    assert!(
        events
            .iter()
            .any(|e| e.kind == "run_timeout"
                && e.detail.as_deref() == Some("run timeout 20s exceeded")),
        "no run_timeout event: {events:?}"
    );
    assert!(
        !events.iter().any(|e| e.kind == "cancel_requested"),
        "the timeout is not an operator cancel: {events:?}"
    );

    // The runner stops the task; the run ends `failed`, not `canceled`.
    record_result(
        &mut store,
        ca.attempt_id,
        ca.fence,
        &AttemptEnd::Canceled,
        at(20_001),
    )
    .unwrap();
    let report = tick(&mut store, at(20_002)).unwrap();
    assert!(report.timed_out.is_empty(), "fires once");
    assert_eq!(task_state(&store, &run, "a"), TaskState::Canceled);
    assert_eq!(run_state(&store, &run), RunState::Failed);
    assert_eq!(
        store
            .events(&run)
            .unwrap()
            .iter()
            .filter(|e| e.kind == "run_timeout")
            .count(),
        1
    );
}

#[test]
fn a_timeout_ends_failed_even_when_the_running_task_succeeds() {
    let mut store = Store::open_for_tests().unwrap();
    let run = create(&mut store, TIMED, "k", at(0));
    tick(&mut store, at(0)).unwrap();
    let ca = claim(&mut store, &run, "a", at(1));
    tick(&mut store, at(20_000)).unwrap();
    // `a` finishes normally after the timeout fired; b and c are canceled.
    record_result(
        &mut store,
        ca.attempt_id,
        ca.fence,
        &AttemptEnd::Exited(0),
        at(20_001),
    )
    .unwrap();
    tick(&mut store, at(20_002)).unwrap();
    assert_eq!(task_state(&store, &run, "a"), TaskState::Succeeded);
    assert_eq!(task_state(&store, &run, "b"), TaskState::Canceled);
    assert_eq!(run_state(&store, &run), RunState::Failed);
}

#[test]
fn a_queued_run_does_not_use_its_timeout_before_it_starts() {
    let p = "version: 1\nname: serial\nmax_active_runs: 1\nrun_timeout_seconds: 20\ntasks:\n  a:\n    command: [\"true\"]\n";
    let mut store = Store::open_for_tests().unwrap();
    let first = create(&mut store, p, "k1", at(0));
    let second = create(&mut store, p, "k2", at(0));
    tick(&mut store, at(0)).unwrap();
    assert_eq!(run_state(&store, &first), RunState::Running);
    assert_eq!(run_state(&store, &second), RunState::Queued);
    let c1 = claim(&mut store, &first, "a", at(1));

    // The first run reaches its limit; the queued one is not touched.
    let report = tick(&mut store, at(20_000)).unwrap();
    assert_eq!(report.timed_out, vec![first.clone()]);
    assert_eq!(run_state(&store, &second), RunState::Queued);
    assert!(!store.run(&second).unwrap().unwrap().cancel_requested);
    assert!(!store.timed_out(&second).unwrap());

    // The first run ends and the second is admitted; its clock starts at
    // that admission, not at its creation.
    record_result(
        &mut store,
        c1.attempt_id,
        c1.fence,
        &AttemptEnd::Canceled,
        at(20_001),
    )
    .unwrap();
    tick(&mut store, at(20_002)).unwrap();
    assert_eq!(run_state(&store, &first), RunState::Failed);
    assert_eq!(run_state(&store, &second), RunState::Running);
    let started = store
        .run(&second)
        .unwrap()
        .unwrap()
        .started_at
        .expect("admission records started_at");
    assert!(started.0 >= at(20_002).0, "admitted after the first ended");
    claim(&mut store, &second, "a", started);

    // One millisecond short of its own 20 s: nothing yet.
    let report = tick(&mut store, UnixMillis(started.0 + 19_999)).unwrap();
    assert!(report.timed_out.is_empty());
    assert_eq!(run_state(&store, &second), RunState::Running);
    assert!(!store.timed_out(&second).unwrap());

    // Its own 20 s after admission: the timeout fires for it, and only it.
    let report = tick(&mut store, UnixMillis(started.0 + 20_000)).unwrap();
    assert_eq!(report.timed_out, vec![second.clone()]);
    assert!(store.timed_out(&second).unwrap());
}

#[test]
fn no_run_timeout_means_no_timeout() {
    let p = "version: 1\nname: etl\ntasks:\n  a:\n    command: [\"true\"]\n  b:\n    command: [\"true\"]\n    depends_on: [a]\n";
    let mut store = Store::open_for_tests().unwrap();
    let run = create(&mut store, p, "k", at(0));
    tick(&mut store, at(0)).unwrap();
    let c = claim(&mut store, &run, "a", at(1));
    // Keep the lease alive across the long horizon: with no
    // `run_timeout_seconds` nothing bounds the run however long it goes on.
    assert!(
        store
            .heartbeat(c.attempt_id, c.fence, lease(at(10_000_000)))
            .unwrap()
    );
    let report = tick(&mut store, at(10_000_000)).unwrap();
    assert!(report.timed_out.is_empty());
    assert!(!store.run(&run).unwrap().unwrap().cancel_requested);
    assert!(!store.timed_out(&run).unwrap());
    assert_eq!(task_state(&store, &run, "a"), TaskState::Running);
    assert_eq!(run_state(&store, &run), RunState::Running);
}

#[test]
fn an_operator_cancel_past_the_limit_still_ends_canceled() {
    let mut store = Store::open_for_tests().unwrap();
    let run = create(&mut store, TIMED, "k", at(0));
    tick(&mut store, at(0)).unwrap();
    let ca = claim(&mut store, &run, "a", at(1));
    assert!(store.request_cancel(&run, at(2)).unwrap());
    let report = tick(&mut store, at(3)).unwrap();
    assert!(report.timed_out.is_empty());
    assert_eq!(task_state(&store, &run, "b"), TaskState::Canceled);
    // Past the limit, but the cancel came first: the run stays `canceled`.
    let report = tick(&mut store, at(20_000)).unwrap();
    assert!(report.timed_out.is_empty());
    assert!(!store.timed_out(&run).unwrap());
    record_result(
        &mut store,
        ca.attempt_id,
        ca.fence,
        &AttemptEnd::Canceled,
        at(20_001),
    )
    .unwrap();
    tick(&mut store, at(20_002)).unwrap();
    assert_eq!(run_state(&store, &run), RunState::Canceled);
}
