//! Scheduling for RustFlow: retries, failure propagation and lease recovery
//! (RF-005), and cron schedules, timezones and manual runs (RF-006).
//!
//! The crate has no threads of its own. A runner calls [`tick`] regularly and
//! [`record_result`] when an attempt ends; both are safe to repeat and to run
//! next to other writers, because every change is a compare-and-set in the
//! store. [`evaluate_schedules`] creates the runs that schedules make due.
//! See `specs/RF-005-retry-and-recovery.md` and
//! `specs/RF-006-cron-and-manual-runs.md`.

mod error;
mod evaluate;
mod policy;
pub mod schedule;
mod tick;
pub mod tz;

pub use error::{Result, SchedulerError};
pub use evaluate::{
    MAX_CATCHUP_RUNS, MAX_MISSED_COUNT, MAX_TOKEN_LEN, MissedReport, ResumeOutcome, ScheduleReport,
    ScheduledRun, create_manual_run, evaluate_schedules, pause_schedule, register_schedule,
    resume_schedule,
};
pub use policy::{
    AttemptEnd, DEFAULT_LEASE, DEFAULT_RETRY_DELAY, MAX_RETRY_DELAY, TaskPolicy, decide,
    retry_delay,
};
pub use rustflow_storage::{MissedBatch, MissedReason, ScheduleRecord};
pub use schedule::schedule_run_key;
pub use tick::{RunChange, TaskChange, TickReport, create_run_from_pipeline, record_result, tick};
