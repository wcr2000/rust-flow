//! Trigger rules (RF-112): where a pending task goes, given the states of
//! its upstream tasks. Pure; see `specs/RF-112-trigger-rules.md`.

use rustflow_core::TaskState;
use rustflow_dag::TriggerRule;

/// Upstream outcome classes.
#[derive(Default)]
struct Counts {
    succeeded: usize,
    /// `failed` or `upstream_failed`.
    failed: usize,
    canceled: usize,
    skipped: usize,
    /// Not terminal yet.
    waiting: usize,
}

impl Counts {
    fn of(states: &[TaskState]) -> Self {
        let mut c = Self::default();
        for s in states {
            match s {
                TaskState::Succeeded => c.succeeded += 1,
                TaskState::Failed | TaskState::UpstreamFailed => c.failed += 1,
                TaskState::Canceled => c.canceled += 1,
                TaskState::Skipped => c.skipped += 1,
                _ => c.waiting += 1,
            }
        }
        c
    }
}

/// Where a pending task with `rule` goes when its upstream tasks are in
/// `upstream`, or `None` to keep waiting.
///
/// A rule decides before every upstream task has ended only when no later
/// outcome could change the decision, so the result never depends on the
/// order in which upstream tasks finish. A task with no upstream tasks is
/// always ready.
pub fn resolve_rule(rule: TriggerRule, upstream: &[TaskState]) -> Option<TaskState> {
    use TaskState as T;
    let c = Counts::of(upstream);
    if upstream.is_empty() {
        return Some(T::Ready);
    }
    match rule {
        TriggerRule::AllSuccess => {
            if c.failed > 0 {
                Some(T::UpstreamFailed)
            } else if c.waiting > 0 {
                None
            } else if c.canceled > 0 {
                Some(T::Canceled)
            } else if c.skipped > 0 {
                Some(T::Skipped)
            } else {
                Some(T::Ready)
            }
        }
        TriggerRule::AllDone => (c.waiting == 0).then_some(T::Ready),
        TriggerRule::NoneFailed => {
            if c.failed > 0 {
                Some(T::UpstreamFailed)
            } else if c.waiting > 0 {
                None
            } else if c.canceled > 0 {
                Some(T::Canceled)
            } else {
                Some(T::Ready)
            }
        }
        TriggerRule::OneFailed => {
            if c.failed > 0 {
                Some(T::Ready)
            } else if c.waiting > 0 {
                None
            } else if c.canceled > 0 {
                Some(T::Canceled)
            } else {
                Some(T::Skipped)
            }
        }
        TriggerRule::AllFailed => {
            if c.waiting > 0 {
                None
            } else if c.canceled > 0 {
                Some(T::Canceled)
            } else if c.failed == upstream.len() {
                Some(T::Ready)
            } else {
                Some(T::Skipped)
            }
        }
        TriggerRule::OneSuccess => {
            if c.succeeded > 0 {
                Some(T::Ready)
            } else if c.waiting > 0 {
                None
            } else if c.canceled > 0 {
                Some(T::Canceled)
            } else if c.failed > 0 {
                Some(T::UpstreamFailed)
            } else {
                Some(T::Skipped)
            }
        }
    }
}

/// The event-log reason for a decision of [`resolve_rule`].
pub(crate) fn reason(rule: TriggerRule, target: TaskState) -> String {
    let what = match target {
        TaskState::Ready => "can run",
        TaskState::UpstreamFailed => "cannot run: a dependency failed",
        TaskState::Canceled => "cannot run: a dependency was canceled",
        TaskState::Skipped => "skipped: its rule can no longer be met",
        _ => "changed",
    };
    format!("trigger rule {}: {what}", rule.as_str())
}
