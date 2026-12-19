//! RF-003: task and run state machines and run aggregation.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::{AttemptState, RunState, TaskState, aggregate_run};

use TaskState as T;

#[test]
fn task_state_names_round_trip() {
    for s in TaskState::ALL {
        assert_eq!(TaskState::parse(s.as_str()), Some(s), "{s:?}");
    }
    assert_eq!(TaskState::parse("bogus"), None);
    for s in RunState::ALL {
        assert_eq!(RunState::parse(s.as_str()), Some(s), "{s:?}");
    }
    for s in AttemptState::ALL {
        assert_eq!(AttemptState::parse(s.as_str()), Some(s), "{s:?}");
    }
}

#[test]
fn task_transition_table_matches_spec() {
    let allowed: &[(TaskState, &[TaskState])] = &[
        // RF-112 adds `skipped`, RF-117 adds `mapped` (spec table updated).
        (
            T::Pending,
            &[
                T::Ready,
                T::UpstreamFailed,
                T::Canceled,
                T::Skipped,
                T::Mapped,
            ],
        ),
        (
            T::Mapped,
            &[
                T::Succeeded,
                T::Failed,
                T::UpstreamFailed,
                T::Canceled,
                T::Skipped,
            ],
        ),
        (T::Ready, &[T::Running, T::Canceled]),
        (
            T::Running,
            &[
                T::Succeeded,
                T::Failed,
                T::RetryWait,
                T::Canceled,
                T::NeedsReview,
            ],
        ),
        (T::RetryWait, &[T::Ready, T::Canceled]),
        (
            T::NeedsReview,
            &[T::Ready, T::Succeeded, T::Failed, T::Canceled],
        ),
        (T::Succeeded, &[]),
        (T::Failed, &[]),
        (T::UpstreamFailed, &[]),
        (T::Canceled, &[]),
        (T::Skipped, &[]),
    ];
    for &(from, nexts) in allowed {
        for to in TaskState::ALL {
            assert_eq!(
                from.can_transition_to(to),
                nexts.contains(&to),
                "{from:?} -> {to:?}"
            );
        }
    }
}

#[test]
fn terminal_task_states_have_no_exit() {
    for s in TaskState::ALL {
        let has_exit = TaskState::ALL.iter().any(|&t| s.can_transition_to(t));
        assert_eq!(s.is_terminal(), !has_exit, "{s:?}");
    }
}

#[test]
fn run_transition_table_matches_spec() {
    use RunState as R;
    let allowed: &[(RunState, &[RunState])] = &[
        (R::Queued, &[R::Running, R::Canceled]),
        (
            R::Running,
            &[R::Succeeded, R::Failed, R::Canceled, R::NeedsReview],
        ),
        (
            R::NeedsReview,
            &[R::Running, R::Succeeded, R::Failed, R::Canceled],
        ),
        (R::Succeeded, &[]),
        (R::Failed, &[]),
        (R::Canceled, &[]),
    ];
    for &(from, nexts) in allowed {
        for to in RunState::ALL {
            assert_eq!(
                from.can_transition_to(to),
                nexts.contains(&to),
                "{from:?} -> {to:?}"
            );
        }
        assert_eq!(from.is_terminal(), nexts.is_empty());
    }
}

#[test]
fn only_running_attempts_are_open() {
    for s in AttemptState::ALL {
        assert_eq!(s.is_final(), s != AttemptState::Running);
    }
}

#[test]
fn aggregation_follows_spec_order() {
    assert_eq!(aggregate_run(&[]), RunState::Succeeded);
    assert_eq!(
        aggregate_run(&[T::Succeeded, T::Skipped]),
        RunState::Succeeded
    );
    assert_eq!(aggregate_run(&[T::Skipped]), RunState::Succeeded);
    assert_eq!(aggregate_run(&[T::Mapped, T::Failed]), RunState::Running);
    // A copy waiting for review makes the run need review (RF-117).
    assert_eq!(
        aggregate_run(&[T::Mapped, T::NeedsReview]),
        RunState::NeedsReview
    );
    assert_eq!(
        aggregate_run(&[T::Succeeded, T::Succeeded]),
        RunState::Succeeded
    );
    assert_eq!(
        aggregate_run(&[T::Succeeded, T::Running]),
        RunState::Running
    );
    assert_eq!(aggregate_run(&[T::Failed, T::RetryWait]), RunState::Running);
    assert_eq!(aggregate_run(&[T::Failed, T::Ready]), RunState::Running);
    // Work blocked behind a task that needs review: the run needs review.
    assert_eq!(
        aggregate_run(&[T::NeedsReview, T::Pending]),
        RunState::NeedsReview
    );
    assert_eq!(
        aggregate_run(&[T::NeedsReview, T::Failed]),
        RunState::NeedsReview
    );
    // Pending with nothing blocking it: the scheduler still has work to do.
    assert_eq!(
        aggregate_run(&[T::Succeeded, T::Pending]),
        RunState::Running
    );
    assert_eq!(
        aggregate_run(&[T::Succeeded, T::Failed, T::UpstreamFailed]),
        RunState::Failed
    );
    assert_eq!(
        aggregate_run(&[T::UpstreamFailed, T::Canceled]),
        RunState::Failed
    );
    assert_eq!(
        aggregate_run(&[T::Succeeded, T::Canceled]),
        RunState::Canceled
    );
}

#[test]
fn attempt_outcomes_limit_the_task_state() {
    use AttemptState as A;
    let allowed = |a: A| -> Vec<TaskState> {
        T::ALL
            .into_iter()
            .filter(|&t| a.allows_task_outcome(t))
            .collect()
    };
    assert_eq!(allowed(A::Running), []);
    assert_eq!(allowed(A::Succeeded), [T::Succeeded]);
    assert_eq!(allowed(A::Failed), [T::RetryWait, T::Failed]);
    assert_eq!(allowed(A::TimedOut), [T::RetryWait, T::Failed]);
    assert_eq!(allowed(A::Canceled), [T::Canceled]);
    assert_eq!(allowed(A::Lost), [T::RetryWait, T::Failed, T::NeedsReview]);
    // Every allowed outcome is also a legal move out of `running`.
    for a in A::ALL {
        for t in allowed(a) {
            assert!(T::Running.can_transition_to(t), "{a} -> {t}");
        }
    }
}
