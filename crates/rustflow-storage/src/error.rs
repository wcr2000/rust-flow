//! Typed storage errors.

use std::fmt;

/// Everything that can go wrong in [`crate::Store`].
#[derive(Debug)]
pub enum StoreError {
    /// The underlying SQLite call failed.
    Db(crate::db::DbError),
    /// The database was written by a newer RustFlow; it is left untouched.
    SchemaTooNew {
        /// Version found in the database.
        found: u32,
        /// Newest version this build supports.
        supported: u32,
    },
    /// The row the operation refers to does not exist.
    NotFound(String),
    /// The current state is not what the caller expected (compare-and-set failed),
    /// or a unique key is already used with different content.
    Conflict(String),
    /// The state machine forbids this change.
    InvalidTransition {
        /// What is being changed (task or run) and its ID.
        subject: String,
        /// Current state.
        from: String,
        /// Requested state.
        to: String,
    },
    /// A claim was refused because the task used all its attempts.
    AttemptsExhausted {
        /// Task ID.
        task_id: String,
        /// Configured maximum.
        max_attempts: u32,
    },
    /// A claim was refused because a concurrency limit is reached (RF-115).
    /// Try again later.
    LimitReached(String),
    /// A request was refused before anything was stored (RF-116): for
    /// example a variable name or value outside its limits.
    Invalid(String),
    /// A stored value could not be interpreted (for example, an unknown state name).
    Corrupt(String),
}

impl StoreError {
    /// Whether the database itself failed (locked, unreadable, I/O, schema),
    /// as opposed to one row or one request being wrong. Callers that work
    /// through many rows stop on these and skip the rest.
    pub fn is_database_failure(&self) -> bool {
        match self {
            Self::Db(e) => !matches!(e, crate::db::DbError::Conversion(_)),
            Self::SchemaTooNew { .. } => true,
            _ => false,
        }
    }
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Db(e) => write!(f, "database error: {e}"),
            Self::SchemaTooNew { found, supported } => write!(
                f,
                "database schema version {found} is newer than this build supports ({supported}); \
                 upgrade RustFlow or use a matching database"
            ),
            Self::NotFound(what) => write!(f, "not found: {what}"),
            Self::Conflict(why) => write!(f, "conflict: {why}"),
            Self::InvalidTransition { subject, from, to } => {
                write!(f, "invalid transition for {subject}: {from} -> {to}")
            }
            Self::AttemptsExhausted {
                task_id,
                max_attempts,
            } => write!(f, "task `{task_id}` has used all {max_attempts} attempt(s)"),
            Self::LimitReached(why) => write!(f, "limit reached: {why}"),
            Self::Invalid(why) => write!(f, "invalid: {why}"),
            Self::Corrupt(why) => write!(f, "corrupt stored value: {why}"),
        }
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Db(e) => Some(e),
            _ => None,
        }
    }
}

impl From<rusqlite::Error> for StoreError {
    fn from(e: rusqlite::Error) -> Self {
        Self::Db(e.into())
    }
}

impl From<crate::db::DbError> for StoreError {
    fn from(e: crate::db::DbError) -> Self {
        Self::Db(e)
    }
}
