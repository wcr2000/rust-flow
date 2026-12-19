//! Helpers for writing RustFlow tasks as native Rust programs (RF-113).
//! See `specs/RF-113-worker-pool.md`.
//!
//! A task is any executable; this crate only saves boilerplate for the
//! common case of a small Rust binary:
//!
//! ```no_run
//! use rustflow_task::{Json, TaskContext};
//!
//! fn main() -> std::process::ExitCode {
//!     rustflow_task::run(|ctx: &TaskContext| {
//!         let files = std::env::args().skip(1).count();
//!         eprintln!("run {} task {} attempt {}", ctx.run_id, ctx.task_id, ctx.attempt);
//!         Ok(Some(Json::parse(&format!("{{\"files\": {files}}}"))?))
//!     })
//! }
//! ```
//!
//! Parameters and upstream outputs reach the program as arguments or
//! environment values through the pipeline's placeholders (RF-111), for
//! example `command: [/opt/tasks/load, "${params.date}", "${output.list}"]`.

use std::error::Error;
use std::fmt;
use std::path::PathBuf;
use std::process::ExitCode;

pub use rustflow_core::Json;

pub use rustflow_core::MAX_OUTPUT_BYTES;

/// What RustFlow tells a task about the attempt it runs in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskContext {
    /// `RUSTFLOW_RUN_ID`.
    pub run_id: String,
    /// `RUSTFLOW_TASK_ID` (for a mapped copy, `task[index]`).
    pub task_id: String,
    /// `RUSTFLOW_ATTEMPT`, from 1.
    pub attempt: u32,
    /// `RUSTFLOW_MAP_INDEX` for a mapped copy (RF-117).
    pub map_index: Option<u64>,
    /// `RUSTFLOW_OUTPUT_FILE`, where the task's output goes; absent when
    /// the runner could not provide one.
    pub output_file: Option<PathBuf>,
}

/// Why [`TaskContext`] could not be built or the output not written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskError(String);

impl fmt::Display for TaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Error for TaskError {}

impl TaskContext {
    /// Read the context from the process environment.
    pub fn from_env() -> Result<Self, TaskError> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// Read the context through `lookup` (for tests and wrappers).
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, TaskError> {
        let required = |name: &str| {
            lookup(name).filter(|v| !v.is_empty()).ok_or_else(|| {
                TaskError(format!(
                    "{name} is not set; is this running under RustFlow?"
                ))
            })
        };
        let attempt = required("RUSTFLOW_ATTEMPT")?;
        let attempt = attempt
            .parse::<u32>()
            .ok()
            .filter(|n| *n >= 1)
            .ok_or_else(|| {
                TaskError(format!(
                    "RUSTFLOW_ATTEMPT is not a positive number: {attempt}"
                ))
            })?;
        let map_index = match lookup("RUSTFLOW_MAP_INDEX") {
            None => None,
            Some(v) => Some(
                v.parse::<u64>()
                    .map_err(|_| TaskError(format!("RUSTFLOW_MAP_INDEX is not a number: {v}")))?,
            ),
        };
        Ok(Self {
            run_id: required("RUSTFLOW_RUN_ID")?,
            task_id: required("RUSTFLOW_TASK_ID")?,
            attempt,
            map_index,
            output_file: lookup("RUSTFLOW_OUTPUT_FILE")
                .filter(|v| !v.is_empty())
                .map(PathBuf::from),
        })
    }

    /// Report `value` as the task's output (RF-111). It must be at most
    /// [`MAX_OUTPUT_BYTES`] as compact JSON; the last write wins.
    pub fn write_output(&self, value: &Json) -> Result<(), TaskError> {
        let text = value.to_json();
        if text.len() > MAX_OUTPUT_BYTES {
            return Err(TaskError(format!(
                "the output is {} bytes; at most {MAX_OUTPUT_BYTES} are allowed, so put bulk data in storage and pass its location",
                text.len()
            )));
        }
        let path = self.output_file.as_ref().ok_or_else(|| {
            TaskError(
                "RUSTFLOW_OUTPUT_FILE is not set, so this attempt cannot report an output"
                    .to_owned(),
            )
        })?;
        std::fs::write(path, text)
            .map_err(|e| TaskError(format!("writing {}: {e}", path.display())))
    }
}

/// Run a task body: build the [`TaskContext`], call `body`, write the
/// output it returns, and turn the result into an exit code: 0 on success,
/// 1 when the body fails or its output cannot be written, 2 when the
/// program is not running under RustFlow. Errors go to standard error.
pub fn run<F>(body: F) -> ExitCode
where
    F: FnOnce(&TaskContext) -> Result<Option<Json>, Box<dyn Error>>,
{
    let ctx = match TaskContext::from_env() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("rustflow-task: {e}");
            return ExitCode::from(2);
        }
    };
    match body(&ctx) {
        Ok(None) => ExitCode::SUCCESS,
        Ok(Some(value)) => match ctx.write_output(&value) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("rustflow-task: {e}");
                ExitCode::FAILURE
            }
        },
        Err(e) => {
            eprintln!("task failed: {e}");
            ExitCode::FAILURE
        }
    }
}
