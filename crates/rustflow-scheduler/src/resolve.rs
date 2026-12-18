//! Operator decisions on tasks whose outcome is unknown (`needs_review`),
//! RF-007. The attempt bound from RF-005 holds for operators too.

use rustflow_core::{TaskState, UnixMillis};
use rustflow_storage::{Store, StoreError, TaskRecord, TaskTransition};

use crate::Result;

/// What an operator decided about a `needs_review` task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Resolution {
    /// Run it again (back to `ready`), if attempts remain.
    Retry,
    /// It did succeed, as verified outside RustFlow.
    Succeeded,
    /// It did not succeed.
    Failed,
}

impl Resolution {
    /// The API path name: `retry`, `mark-succeeded` or `mark-failed`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Retry => "retry",
            Self::Succeeded => "mark-succeeded",
            Self::Failed => "mark-failed",
        }
    }

    /// The decision with this API path name.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "retry" => Some(Self::Retry),
            "mark-succeeded" => Some(Self::Succeeded),
            "mark-failed" => Some(Self::Failed),
            _ => None,
        }
    }

    fn target(self) -> TaskState {
        match self {
            Self::Retry => TaskState::Ready,
            Self::Succeeded => TaskState::Succeeded,
            Self::Failed => TaskState::Failed,
        }
    }

    fn reason(self) -> &'static str {
        match self {
            Self::Retry => "operator decision: retry",
            Self::Succeeded => "operator decision: mark succeeded",
            Self::Failed => "operator decision: mark failed",
        }
    }
}

/// Apply an operator's decision to a `needs_review` task and return the
/// task as stored afterwards.
///
/// Fails with [`StoreError::NotFound`] for an unknown run or task, with
/// [`StoreError::Conflict`] if the task is not (or no longer) in
/// `needs_review`, and with [`StoreError::AttemptsExhausted`] for a retry
/// when the task has used all its attempts. The run follows on the next tick.
pub fn resolve_task(
    store: &mut Store,
    run_id: &str,
    task_id: &str,
    resolution: Resolution,
    now: UnixMillis,
) -> Result<TaskRecord> {
    let task = store
        .task(run_id, task_id)?
        .ok_or_else(|| StoreError::NotFound(format!("task {run_id}/{task_id}")))?;
    if task.state != TaskState::NeedsReview {
        return Err(StoreError::Conflict(format!(
            "task {run_id}/{task_id} is {}, not needs_review",
            task.state
        ))
        .into());
    }
    // Attempts only change through a claim, which needs `ready`, so this
    // count cannot move before the compare-and-set below.
    if resolution == Resolution::Retry && task.attempts >= task.max_attempts {
        return Err(StoreError::AttemptsExhausted {
            task_id: task_id.to_owned(),
            max_attempts: task.max_attempts,
        }
        .into());
    }
    store.transition_task(
        &TaskTransition {
            run_id,
            task_id,
            from: TaskState::NeedsReview,
            to: resolution.target(),
            eligible_at: None,
            reason: resolution.reason(),
        },
        now,
    )?;
    store
        .task(run_id, task_id)?
        .ok_or_else(|| StoreError::NotFound(format!("task {run_id}/{task_id}")).into())
}
