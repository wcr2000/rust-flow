//! RF-007: operator decisions on `needs_review` tasks.
//! See specs/RF-007-cli-and-api.md, section "Operator decisions".

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::{RunState, TaskState, UnixMillis};
use rustflow_scheduler::{
    AttemptEnd, Resolution, SchedulerError, create_run_from_pipeline, record_result, resolve_task,
    tick,
};
use rustflow_storage::{Store, StoreError, Trigger};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);

fn at(ms: i64) -> UnixMillis {
    UnixMillis(T0.0 + ms)
}

fn pipeline(max_attempts: u32) -> String {
    format!(
        "version: 1\nname: etl\ntasks:\n  load:\n    command: [\"true\"]\n    max_attempts: {max_attempts}\n    retry_delay_seconds: 0\n  report:\n    command: [\"true\"]\n    depends_on: [load]\n"
    )
}

/// A run whose `load` task lost its first attempt and waits for review.
fn in_review(store: &mut Store, max_attempts: u32) -> String {
    let run_id = create_run_from_pipeline(
        store,
        &pipeline(max_attempts),
        "manual:1",
        Trigger::Manual,
        None,
        at(0),
    )
    .unwrap()
    .run_id()
    .to_owned();
    tick(store, at(0)).unwrap();
    let c = store
        .claim(&run_id, "load", "w1", at(30_000), at(1))
        .unwrap();
    record_result(
        store,
        c.attempt_id,
        c.fence,
        &AttemptEnd::Unknown("runner shut down".into()),
        at(2),
    )
    .unwrap();
    tick(store, at(3)).unwrap();
    assert_eq!(
        store.task(&run_id, "load").unwrap().unwrap().state,
        TaskState::NeedsReview
    );
    assert_eq!(
        store.run(&run_id).unwrap().unwrap().state,
        RunState::NeedsReview
    );
    run_id
}

fn is_conflict(r: &Result<rustflow_storage::TaskRecord, SchedulerError>) -> bool {
    matches!(r, Err(SchedulerError::Store(StoreError::Conflict(_))))
}

#[test]
fn retry_returns_the_task_to_ready_while_attempts_remain() {
    let mut store = Store::open_for_tests().unwrap();
    let run_id = in_review(&mut store, 3);
    let t = resolve_task(&mut store, &run_id, "load", Resolution::Retry, at(10)).unwrap();
    assert_eq!((t.state, t.attempts), (TaskState::Ready, 1));
    tick(&mut store, at(11)).unwrap();
    assert_eq!(
        store.run(&run_id).unwrap().unwrap().state,
        RunState::Running
    );
    let ev = store.events(&run_id).unwrap();
    let last = ev
        .iter()
        .rev()
        .find(|e| e.task_id.as_deref() == Some("load"))
        .unwrap();
    assert_eq!(
        (last.from_state.as_deref(), last.to_state.as_deref()),
        (Some("needs_review"), Some("ready"))
    );
    assert!(last.detail.as_deref().unwrap_or("").contains("operator"));
}

#[test]
fn retry_is_refused_when_no_attempts_are_left() {
    let mut store = Store::open_for_tests().unwrap();
    let run_id = in_review(&mut store, 1);
    match resolve_task(&mut store, &run_id, "load", Resolution::Retry, at(10)) {
        Err(SchedulerError::Store(StoreError::AttemptsExhausted {
            task_id,
            max_attempts,
        })) => {
            assert_eq!((task_id.as_str(), max_attempts), ("load", 1));
        }
        other => panic!("expected AttemptsExhausted, got {other:?}"),
    }
    assert_eq!(
        store.task(&run_id, "load").unwrap().unwrap().state,
        TaskState::NeedsReview,
        "nothing changed"
    );
}

#[test]
fn mark_succeeded_lets_downstream_run() {
    let mut store = Store::open_for_tests().unwrap();
    let run_id = in_review(&mut store, 1);
    let t = resolve_task(&mut store, &run_id, "load", Resolution::Succeeded, at(10)).unwrap();
    assert_eq!(t.state, TaskState::Succeeded);
    tick(&mut store, at(11)).unwrap();
    assert_eq!(
        store.task(&run_id, "report").unwrap().unwrap().state,
        TaskState::Ready
    );
    assert_eq!(
        store.run(&run_id).unwrap().unwrap().state,
        RunState::Running
    );
}

#[test]
fn mark_failed_fails_the_run() {
    let mut store = Store::open_for_tests().unwrap();
    let run_id = in_review(&mut store, 1);
    let t = resolve_task(&mut store, &run_id, "load", Resolution::Failed, at(10)).unwrap();
    assert_eq!(t.state, TaskState::Failed);
    tick(&mut store, at(11)).unwrap();
    assert_eq!(
        store.task(&run_id, "report").unwrap().unwrap().state,
        TaskState::UpstreamFailed
    );
    assert_eq!(store.run(&run_id).unwrap().unwrap().state, RunState::Failed);
}

#[test]
fn decisions_apply_only_to_needs_review_and_only_once() {
    let mut store = Store::open_for_tests().unwrap();
    let run_id = in_review(&mut store, 3);
    // `report` is pending, not under review.
    for r in [Resolution::Retry, Resolution::Succeeded, Resolution::Failed] {
        assert!(is_conflict(&resolve_task(
            &mut store,
            &run_id,
            "report",
            r,
            at(10)
        )));
    }
    resolve_task(&mut store, &run_id, "load", Resolution::Succeeded, at(10)).unwrap();
    // A second operator's decision on the same task finds it already decided.
    assert!(is_conflict(&resolve_task(
        &mut store,
        &run_id,
        "load",
        Resolution::Failed,
        at(11)
    )));
}

#[test]
fn unknown_run_or_task_is_not_found() {
    let mut store = Store::open_for_tests().unwrap();
    let run_id = in_review(&mut store, 1);
    for (run, task) in [("nope", "load"), (run_id.as_str(), "nope")] {
        match resolve_task(&mut store, run, task, Resolution::Failed, at(10)) {
            Err(SchedulerError::Store(StoreError::NotFound(_))) => {}
            other => panic!("expected NotFound, got {other:?}"),
        }
    }
}

#[test]
fn resolution_names_round_trip() {
    for r in [Resolution::Retry, Resolution::Succeeded, Resolution::Failed] {
        assert_eq!(Resolution::parse(r.as_str()), Some(r));
    }
    assert_eq!(Resolution::parse("retry"), Some(Resolution::Retry));
    assert_eq!(
        Resolution::parse("mark-succeeded"),
        Some(Resolution::Succeeded)
    );
    assert_eq!(Resolution::parse("mark-failed"), Some(Resolution::Failed));
    assert_eq!(Resolution::parse("ready"), None);
}
