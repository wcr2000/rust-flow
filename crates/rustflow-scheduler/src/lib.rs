//! Scheduling for RustFlow: retries, failure propagation and lease recovery
//! (RF-005). Schedules (RF-006) build on this crate.
//!
//! The crate has no threads of its own. A runner calls [`tick`] regularly and
//! [`record_result`] when an attempt ends; both are safe to repeat and to run
//! next to other writers, because every change is a compare-and-set in the
//! store. See `specs/RF-005-retry-and-recovery.md`.

mod error;
mod policy;
mod tick;

pub use error::{Result, SchedulerError};
pub use policy::{
    AttemptEnd, DEFAULT_LEASE, DEFAULT_RETRY_DELAY, MAX_RETRY_DELAY, TaskPolicy, decide,
    retry_delay,
};
pub use tick::{RunChange, TaskChange, TickReport, create_run_from_pipeline, record_result, tick};
