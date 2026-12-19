//! Shared types for RustFlow: state machines (RF-003), time and identifiers.
//!
//! See `specs/RF-003-run-persistence.md`.

mod id;
pub mod json;
mod state;
mod time;

pub use id::{new_run_id, random_hex};
pub use json::{Json, JsonError};
pub use state::{AttemptState, RunState, TaskState, aggregate_run};
pub use time::{Clock, ManualClock, SystemClock, UnixMillis, civil_from_days, days_from_civil};
