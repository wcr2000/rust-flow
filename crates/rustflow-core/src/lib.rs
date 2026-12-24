//! Shared types for RustFlow: state machines (RF-003), time and identifiers.
//!
//! See `specs/RF-003-run-persistence.md`.

mod id;
pub mod json;
mod state;
mod time;
mod workers;

pub use id::{new_run_id, random_hex};
pub use json::{Json, JsonError};

/// Largest output a task may report, in bytes (RF-111).
pub const MAX_OUTPUT_BYTES: usize = 65_536;

/// Longest dataset name (RF-121).
pub const MAX_DATASET_NAME_LEN: usize = 200;

/// Whether `s` is a valid dataset name (RF-121): 1 to 200 characters of
/// `[A-Za-z0-9_.:/-]`, starting with a letter, digit or `_`. The pipeline
/// schema, the store, the API and the CLI share this one definition.
pub fn is_dataset_name(s: &str) -> bool {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    s.len() <= MAX_DATASET_NAME_LEN
        && (first.is_ascii_alphanumeric() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | ':' | '/'))
}

/// Longest project name (RF-105 part 8, ADR-035).
pub const MAX_PROJECT_NAME_LEN: usize = 64;

/// The project a pipeline belongs to when the document sets no `project`
/// (RF-105 part 8, ADR-035).
pub const DEFAULT_PROJECT: &str = "default";

/// Whether `s` is a valid project name (RF-105 part 8, ADR-035): 1 to 64
/// characters of `A-Z`, `a-z`, `0-9`, `_` or `-` (the token-name rule). The
/// pipeline schema, the store, the API and the CLI share this one
/// definition.
pub fn is_project_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= MAX_PROJECT_NAME_LEN
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}
pub use state::{AttemptState, RunState, TaskState, aggregate_run};
pub use time::{
    Clock, ManualClock, ParsedTimestamp, SystemClock, UnixMillis, civil_from_days, days_from_civil,
    parse_timestamp,
};
pub use workers::{LiveWorker, UnservedRequirement, unserved_requirements, worker_serves};
