//! Errors from scheduler operations.

use std::fmt;

use rustflow_dag::Diagnostics;
use rustflow_dag::cron::CronError;
use rustflow_storage::StoreError;

use crate::tz::TzError;

/// Result alias for this crate.
pub type Result<T> = std::result::Result<T, SchedulerError>;

/// Why a scheduler operation failed.
#[derive(Debug)]
pub enum SchedulerError {
    /// The store refused or failed.
    Store(StoreError),
    /// The pipeline text is not a valid pipeline.
    Pipeline(Diagnostics),
    /// A stored cron expression could not be parsed.
    Cron(CronError),
    /// A schedule's timezone could not be loaded.
    Timezone(TzError),
    /// A manual-run token has characters or a length that are not allowed.
    InvalidToken(String),
    /// Run parameters do not match the pipeline's declarations (RF-119).
    InvalidParams(String),
    /// A pipeline's `start_date` could not be resolved (RF-102).
    InvalidStartDate(String),
    /// A backfill request was refused (RF-102).
    InvalidBackfill(String),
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
            Self::Cron(e) => write!(f, "invalid cron expression: {e}"),
            Self::Timezone(e) => write!(f, "{e}"),
            Self::InvalidToken(t) => write!(
                f,
                "invalid run token {t:?}: use 1-128 characters from A-Z a-z 0-9 . _ : -"
            ),
            Self::InvalidParams(why) => write!(f, "invalid run parameters: {why}"),
            Self::InvalidStartDate(t) => write!(f, "invalid start_date {t:?}"),
            Self::InvalidBackfill(why) => write!(f, "invalid backfill: {why}"),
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
            Self::Cron(e) => Some(e),
            Self::Timezone(e) => Some(e),
            Self::InvalidToken(_)
            | Self::InvalidParams(_)
            | Self::InvalidStartDate(_)
            | Self::InvalidBackfill(_)
            | Self::Snapshot { .. } => None,
        }
    }
}

impl From<StoreError> for SchedulerError {
    fn from(e: StoreError) -> Self {
        Self::Store(e)
    }
}
