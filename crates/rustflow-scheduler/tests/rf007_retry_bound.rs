//! RF-007: the attempt bound for an operator retry is checked inside the
//! compare-and-set, not before it. See specs/RF-007-cli-and-api.md,
//! section "Operator decisions".

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::{TaskState, UnixMillis};
use rustflow_scheduler::{AttemptEnd, create_run_from_pipeline, record_result, tick};
use rustflow_storage::{Store, StoreError, TaskTransition, Trigger};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);

fn at(ms: i64) -> UnixMillis {
    UnixMillis(T0.0 + ms)
}

/// A one-attempt task that lost its attempt and now waits for review.
fn exhausted_in_review(store: &mut Store) -> String {
    let text =
        "version: 1\nname: etl\ntasks:\n  load:\n    command: [\"true\"]\n    max_attempts: 1\n";
    let run_id = create_run_from_pipeline(store, text, "manual:1", Trigger::Manual, None, at(0))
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
        &AttemptEnd::Unknown("lost".into()),
        at(2),
    )
    .unwrap();
    assert_eq!(
        store.task(&run_id, "load").unwrap().unwrap().state,
        TaskState::NeedsReview
    );
    run_id
}

fn retry<'a>(run_id: &'a str) -> TaskTransition<'a> {
    TaskTransition {
        run_id,
        task_id: "load",
        from: TaskState::NeedsReview,
        to: TaskState::Ready,
        eligible_at: None,
        reason: "operator decision: retry",
    }
}

#[test]
fn the_checked_transition_refuses_a_task_without_attempts_left() {
    let mut store = Store::open_for_tests().unwrap();
    let run_id = exhausted_in_review(&mut store);
    let r = store.transition_task_with_attempt_left(&retry(&run_id), at(10));
    assert!(
        matches!(
            r,
            Err(StoreError::AttemptsExhausted {
                max_attempts: 1,
                ..
            })
        ),
        "{r:?}"
    );
    let task = store.task(&run_id, "load").unwrap().unwrap();
    assert_eq!(task.state, TaskState::NeedsReview, "nothing changed");
}

#[test]
fn the_checked_transition_still_enforces_the_expected_state() {
    let mut store = Store::open_for_tests().unwrap();
    let run_id = exhausted_in_review(&mut store);
    let mut t = retry(&run_id);
    t.from = TaskState::Ready;
    let r = store.transition_task_with_attempt_left(&t, at(10));
    assert!(matches!(r, Err(StoreError::Conflict(_))), "{r:?}");
}
