//! Task, run and attempt state machines (RF-003).

use std::fmt;

macro_rules! named_enum {
    (
        $(#[$meta:meta])*
        $name:ident { $($(#[$vmeta:meta])* $variant:ident => $text:literal),+ $(,)? }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum $name {
            $($(#[$vmeta])* $variant),+
        }

        impl $name {
            /// Every value, in declaration order.
            pub const ALL: [Self; <[&str]>::len(&[$(stringify!($variant)),+])] = [$(Self::$variant),+];

            /// Stable lower-case name, as stored and shown.
            pub fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $text),+
                }
            }

            /// Parse a stable name produced by [`Self::as_str`].
            pub fn parse(s: &str) -> Option<Self> {
                match s {
                    $($text => Some(Self::$variant),)+
                    _ => None,
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }
    };
}

named_enum! {
    /// State of one task instance within a run.
    TaskState {
        /// Waiting for dependencies.
        Pending => "pending",
        /// Dependencies met; may be claimed.
        Ready => "ready",
        /// An attempt holds the task.
        Running => "running",
        /// The last attempt failed; another is due later.
        RetryWait => "retry_wait",
        /// Finished successfully.
        Succeeded => "succeeded",
        /// Finished unsuccessfully with no attempts left.
        Failed => "failed",
        /// A dependency failed, so this task will not run.
        UpstreamFailed => "upstream_failed",
        /// Canceled by request.
        Canceled => "canceled",
        /// Outcome unknown (for example, the process was lost); a person decides.
        NeedsReview => "needs_review",
        /// Not run because its trigger rule can no longer be met (RF-112).
        /// Counts as a success for the run.
        Skipped => "skipped",
        /// Expanded into mapped copies `id[n]` that do the work; ends when
        /// they all end (RF-117).
        Mapped => "mapped",
    }
}

named_enum! {
    /// State of a run.
    RunState {
        /// Created, not started.
        Queued => "queued",
        /// Work in progress.
        Running => "running",
        /// Every task succeeded.
        Succeeded => "succeeded",
        /// At least one task failed.
        Failed => "failed",
        /// Canceled by request.
        Canceled => "canceled",
        /// Waiting for a person to resolve a task with an unknown outcome.
        NeedsReview => "needs_review",
    }
}

named_enum! {
    /// State of one attempt (one process launch) of a task.
    AttemptState {
        /// Claimed and, possibly, executing.
        Running => "running",
        /// Exited with status 0.
        Succeeded => "succeeded",
        /// Exited unsuccessfully or could not start.
        Failed => "failed",
        /// Killed after exceeding its timeout.
        TimedOut => "timed_out",
        /// Stopped because of a cancel request.
        Canceled => "canceled",
        /// The executing process was lost (crash or expired lease); its effects are unknown.
        Lost => "lost",
    }
}

impl TaskState {
    /// Whether the transition table in the RF-003 spec allows `self -> next`.
    pub fn can_transition_to(self, next: Self) -> bool {
        use TaskState as T;
        matches!(
            (self, next),
            (
                T::Pending,
                T::Ready | T::UpstreamFailed | T::Canceled | T::Skipped | T::Mapped
            ) | (
                T::Mapped,
                T::Succeeded | T::Failed | T::UpstreamFailed | T::Canceled | T::Skipped
            ) | (T::Ready, T::Running | T::Canceled)
                | (
                    T::Running,
                    T::Succeeded | T::Failed | T::RetryWait | T::Canceled | T::NeedsReview
                )
                | (T::RetryWait, T::Ready | T::Canceled)
                | (
                    T::NeedsReview,
                    T::Ready | T::Succeeded | T::Failed | T::Canceled
                )
        )
    }

    /// Terminal states never change again.
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::UpstreamFailed | Self::Canceled | Self::Skipped
        )
    }
}

impl RunState {
    /// Whether the transition table in the RF-003 spec allows `self -> next`.
    pub fn can_transition_to(self, next: Self) -> bool {
        use RunState as R;
        matches!(
            (self, next),
            (R::Queued, R::Running | R::Canceled)
                | (
                    R::Running,
                    R::Succeeded | R::Failed | R::Canceled | R::NeedsReview
                )
                | (
                    R::NeedsReview,
                    R::Running | R::Succeeded | R::Failed | R::Canceled
                )
        )
    }

    /// Terminal states never change again.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Canceled)
    }
}

impl AttemptState {
    /// Every state except `running` is final.
    pub fn is_final(self) -> bool {
        self != Self::Running
    }

    /// Whether an attempt that ended in this state may move its task (from
    /// `running`) to `task`:
    ///
    /// | Attempt | Task may become |
    /// |---|---|
    /// | succeeded | succeeded |
    /// | failed, timed_out | failed, retry_wait |
    /// | canceled | canceled |
    /// | lost | retry_wait, needs_review, failed |
    /// | running | nothing (not final) |
    pub fn allows_task_outcome(self, task: TaskState) -> bool {
        use TaskState as T;
        match self {
            Self::Running => false,
            Self::Succeeded => task == T::Succeeded,
            Self::Failed | Self::TimedOut => matches!(task, T::Failed | T::RetryWait),
            Self::Canceled => task == T::Canceled,
            Self::Lost => matches!(task, T::RetryWait | T::NeedsReview | T::Failed),
        }
    }
}

/// Derive a run's state from its task states, using the order in the RF-003 spec.
pub fn aggregate_run(tasks: &[TaskState]) -> RunState {
    use TaskState as T;
    let any = |f: &dyn Fn(TaskState) -> bool| tasks.iter().any(|&t| f(t));
    if any(&|t| matches!(t, T::Ready | T::Running | T::RetryWait)) {
        RunState::Running
    } else if any(&|t| t == T::NeedsReview) {
        RunState::NeedsReview
    } else if any(&|t| matches!(t, T::Pending | T::Mapped)) {
        // A mapped task's copies carry the real state; it only waits.
        RunState::Running
    } else if any(&|t| matches!(t, T::Failed | T::UpstreamFailed)) {
        RunState::Failed
    } else if any(&|t| t == T::Canceled) {
        RunState::Canceled
    } else {
        RunState::Succeeded
    }
}
