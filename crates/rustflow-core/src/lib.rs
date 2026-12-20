//! Shared types for RustFlow: state machines (RF-003), time and identifiers.
//!
//! See `specs/RF-003-run-persistence.md`.

mod id;
pub mod json;
mod state;
mod time;

pub use id::{new_run_id, random_hex};
pub use json::{Json, JsonError};

/// Largest output a task may report, in bytes (RF-111).
pub const MAX_OUTPUT_BYTES: usize = 65_536;
pub use state::{AttemptState, RunState, TaskState, aggregate_run};
pub use time::{
    Clock, ManualClock, ParsedTimestamp, SystemClock, UnixMillis, civil_from_days, days_from_civil,
    parse_timestamp,
};
