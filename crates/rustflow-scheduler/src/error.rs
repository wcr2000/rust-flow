//! Errors from scheduler operations.

use std::fmt;

use rustflow_dag::Diagnostics;
use rustflow_storage::StoreError;

/// Result alias for this crate.
pub type Result<T> = std::result::Result<T, SchedulerError>;

/// Why a scheduler operation failed.
#[derive(Debug)]
pub enum SchedulerError {
    /// The store refused or failed.
    Store(StoreError),
    /// The pipeline text is not a valid pipeline.
    Pipeline(Diagnostics),
    /// A run's stored snapshot could not be used.
    Snapshot {
        /// Run ID.
        run_id: String,
        /// What is wrong.
        message: String,
    },
}

impl fmt::Display for SchedulerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(e) => write!(f, "store: {e}"),
            Self::Pipeline(d) => write!(f, "invalid pipeline: {d}"),
            Self::Snapshot { run_id, message } => {
                write!(f, "snapshot of run {run_id}: {message}")
            }
        }
    }
}

impl std::error::Error for SchedulerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Store(e) => Some(e),
            Self::Pipeline(d) => Some(d),
            Self::Snapshot { .. } => None,
        }
    }
}

impl From<StoreError> for SchedulerError {
    fn from(e: StoreError) -> Self {
        Self::Store(e)
    }
}
