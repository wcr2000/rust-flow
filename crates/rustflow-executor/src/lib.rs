//! Local subprocess executor (RF-004).
//!
//! Runs a task's argv directly (no shell) in its own process group, with a
//! clean environment, an optional timeout, cancellation, bounded output
//! capture and a cap on how many tasks run at once. Linux and macOS only.
//! See `specs/RF-004-local-executor.md` and
//! `docs/adr/ADR-004-local-process-execution.md`.

#[cfg(not(unix))]
compile_error!("rustflow-executor supports Linux and macOS (Unix process groups) only");

mod memory;
mod process;
mod slots;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use rustflow_core::UnixMillis;

pub use process::{exec_task, run};
pub use slots::{Executor, Sink, TaskHandle};

/// Variables copied from RustFlow's own environment into every task, if set.
/// Everything else is removed before the task's own `env` is applied.
pub const INHERITED_ENV: &[&str] = &[
    "PATH", "HOME", "LANG", "LC_ALL", "TMPDIR", "TZ", "USER", "LOGNAME",
];

/// Largest chunk of output delivered at once.
pub const CHUNK_BYTES: usize = 8192;

/// What to run and how.
#[derive(Clone, PartialEq, Eq)]
pub struct ProcessSpec {
    /// Program and arguments, executed directly.
    pub argv: Vec<String>,
    /// Resolved task variables, applied over [`INHERITED_ENV`].
    pub env: BTreeMap<String, String>,
    /// Working directory; RustFlow's own if `None`.
    pub cwd: Option<PathBuf>,
    /// Wall-time limit from spawn.
    pub timeout: Option<Duration>,
    /// Time between `SIGTERM` and `SIGKILL` when stopping.
    pub grace: Duration,
    /// Bytes kept per stream; the rest is read and dropped.
    pub max_output_bytes: usize,
    /// How long to wait for output pipes to close once the process is gone.
    pub drain_timeout: Duration,
    /// Memory limit for the attempt (RF-113, ADR-033): the bytes of a
    /// process task's `resources.memory`. `None` means no limit. When set,
    /// the attempt runs in its own cgroup v2 on Linux; a host that cannot
    /// enforce the limit refuses the attempt before the process starts.
    pub memory_bytes: Option<u64>,
    /// Task ID this process runs for, named in a memory-limit refusal
    /// (RF-113); `None` when the spec is used directly.
    pub task: Option<String>,
}

impl ProcessSpec {
    /// A spec with the defaults from the RF-004 spec: no timeout, 5 s grace,
    /// 1 MiB per stream, 2 s drain timeout.
    pub fn new(argv: Vec<String>) -> Self {
        Self {
            argv,
            env: BTreeMap::new(),
            cwd: None,
            timeout: None,
            grace: Duration::from_secs(5),
            max_output_bytes: 1024 * 1024,
            drain_timeout: Duration::from_secs(2),
            memory_bytes: None,
            task: None,
        }
    }
}

impl std::fmt::Debug for ProcessSpec {
    /// Shows variable names only, never their values.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProcessSpec")
            .field("argv", &self.argv)
            .field("env_keys", &self.env.keys().collect::<Vec<_>>())
            .field("cwd", &self.cwd)
            .field("timeout", &self.timeout)
            .field("grace", &self.grace)
            .field("max_output_bytes", &self.max_output_bytes)
            .field("drain_timeout", &self.drain_timeout)
            .field("memory_bytes", &self.memory_bytes)
            .field("task", &self.task)
            .finish()
    }
}

/// How a process ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessEnd {
    /// It exited by itself with this code.
    Exited(i32),
    /// It was killed by this signal, not sent by the executor.
    Signaled(i32),
    /// The timeout passed and the executor stopped it.
    TimedOut,
    /// The caller canceled it.
    Canceled,
    /// It could not be started.
    SpawnFailed(String),
    /// It started, but its exit status could not be read.
    WaitFailed(String),
}

/// Byte counts for one output stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StreamStats {
    /// Bytes the process wrote.
    pub seen: u64,
    /// Bytes delivered to the sink (at most `max_output_bytes`).
    pub kept: u64,
    /// Whether output was dropped at the cap.
    pub truncated: bool,
    /// Whether the stream reached end-of-file before the executor returned.
    pub complete: bool,
}

/// The result of running one process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessOutcome {
    /// How it ended.
    pub end: ProcessEnd,
    /// Wall time from spawn until the executor returned.
    pub duration: Duration,
    /// Standard output counts.
    pub stdout: StreamStats,
    /// Standard error counts.
    pub stderr: StreamStats,
}

impl ProcessOutcome {
    /// True only for exit code 0.
    pub fn success(&self) -> bool {
        self.end == ProcessEnd::Exited(0)
    }

    pub(crate) fn not_started(end: ProcessEnd) -> Self {
        Self {
            end,
            duration: Duration::ZERO,
            stdout: StreamStats::default(),
            stderr: StreamStats::default(),
        }
    }
}

/// Which output stream a chunk came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Stream {
    /// Standard output.
    Stdout,
    /// Standard error.
    Stderr,
}

impl Stream {
    /// `stdout` or `stderr`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stdout => "stdout",
            Self::Stderr => "stderr",
        }
    }
}

/// Content of an output chunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChunkData {
    /// Raw bytes, 1 to [`CHUNK_BYTES`] long.
    Bytes(Vec<u8>),
    /// The stream passed its cap here; later bytes were dropped.
    Truncated,
}

/// One piece of captured output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputChunk {
    /// Increases by one per chunk, across both streams, in delivery order.
    pub seq: u64,
    /// Source stream.
    pub stream: Stream,
    /// Byte offset of this chunk within its stream.
    pub offset: u64,
    /// When the executor read it.
    pub at: UnixMillis,
    /// The bytes, or the truncation marker.
    pub data: ChunkData,
}

/// A cancellation flag shared between the caller and a running process.
#[derive(Debug, Clone, Default)]
pub struct CancelToken(Arc<AtomicBool>);

impl CancelToken {
    /// A token that is not canceled.
    pub fn new() -> Self {
        Self::default()
    }

    /// Ask the process to stop (SIGTERM, then SIGKILL after the grace period).
    pub fn cancel(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    /// Whether [`CancelToken::cancel`] was called.
    pub fn is_canceled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}
