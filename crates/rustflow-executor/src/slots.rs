//! A cap on how many processes run at once.

use std::ffi::OsString;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};

use crate::process::run_via;
use crate::{CancelToken, OutputChunk, ProcessEnd, ProcessOutcome, ProcessSpec};

/// Output sink for a task run on its own thread.
pub type Sink = Box<dyn FnMut(OutputChunk) + Send>;

#[derive(Debug)]
struct Slots {
    max: usize,
    used: Mutex<usize>,
    freed: Condvar,
}

impl Slots {
    /// The counter is a plain integer, so a poisoned lock still holds a
    /// usable value.
    fn lock(&self) -> MutexGuard<'_, usize> {
        self.used
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Releases a slot when dropped, including if the task thread panics.
struct SlotGuard(Arc<Slots>);

impl Drop for SlotGuard {
    fn drop(&mut self) {
        let mut used = self.0.lock();
        *used = used.saturating_sub(1);
        drop(used);
        self.0.freed.notify_one();
    }
}

/// Runs processes on their own threads, at most `max` at a time.
/// Clones share the same slots.
#[derive(Debug, Clone)]
pub struct Executor {
    slots: Arc<Slots>,
    launcher: Option<Arc<[OsString]>>,
}

impl Executor {
    /// An executor with `max` slots. `0` is treated as `1`, so the executor
    /// can always make progress.
    pub fn new(max: usize) -> Self {
        Self {
            slots: Arc::new(Slots {
                max: max.max(1),
                used: Mutex::new(0),
                freed: Condvar::new(),
            }),
            launcher: None,
        }
    }

    /// Start every process through `launcher` (a program and its leading
    /// arguments; the task's argv is appended). The launcher must give the
    /// process a clean state and `exec` the task's program, keeping its PID;
    /// see [`exec_task`](crate::exec_task). An empty `launcher` means none.
    #[must_use]
    pub fn with_launcher(mut self, launcher: Vec<OsString>) -> Self {
        self.launcher = (!launcher.is_empty()).then(|| Arc::from(launcher));
        self
    }

    /// Number of slots.
    pub fn capacity(&self) -> usize {
        self.slots.max
    }

    /// Slots in use now.
    pub fn running(&self) -> usize {
        *self.slots.lock()
    }

    /// Start `spec` when a slot is free, waiting for one if needed.
    pub fn spawn(&self, spec: ProcessSpec, cancel: CancelToken, sink: Sink) -> TaskHandle {
        let mut used = self.slots.lock();
        while *used >= self.slots.max {
            used = self
                .slots
                .freed
                .wait(used)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        *used += 1;
        drop(used);
        self.start(spec, cancel, sink)
    }

    /// Start `spec` if a slot is free now; `None` if all are in use.
    pub fn try_spawn(
        &self,
        spec: ProcessSpec,
        cancel: CancelToken,
        sink: Sink,
    ) -> Option<TaskHandle> {
        let mut used = self.slots.lock();
        if *used >= self.slots.max {
            return None;
        }
        *used += 1;
        drop(used);
        Some(self.start(spec, cancel, sink))
    }

    /// Run on a new thread; the slot is already taken.
    fn start(&self, spec: ProcessSpec, cancel: CancelToken, mut sink: Sink) -> TaskHandle {
        let guard = SlotGuard(Arc::clone(&self.slots));
        let launcher = self.launcher.clone();
        let started = thread::Builder::new()
            .name("rustflow-task".to_owned())
            .spawn(move || {
                let outcome = run_via(&spec, &cancel, &mut *sink, launcher.as_deref());
                // Free the slot before the result is visible to `join`.
                drop(guard);
                outcome
            });
        match started {
            Ok(handle) => TaskHandle(Inner::Thread(handle)),
            // The closure (and with it the guard) was dropped, so the slot
            // is already free.
            Err(e) => TaskHandle(Inner::Ready(ProcessOutcome::not_started(
                ProcessEnd::SpawnFailed(format!("could not start task thread: {e}")),
            ))),
        }
    }
}

#[derive(Debug)]
enum Inner {
    Thread(JoinHandle<ProcessOutcome>),
    Ready(ProcessOutcome),
}

/// A task started by an [`Executor`].
#[derive(Debug)]
pub struct TaskHandle(Inner);

impl TaskHandle {
    /// Whether the task has finished.
    pub fn is_finished(&self) -> bool {
        match &self.0 {
            Inner::Thread(h) => h.is_finished(),
            Inner::Ready(_) => true,
        }
    }

    /// Wait for the task and return its outcome.
    pub fn join(self) -> ProcessOutcome {
        match self.0 {
            Inner::Thread(h) => h.join().unwrap_or_else(|_| {
                ProcessOutcome::not_started(ProcessEnd::WaitFailed(
                    "task thread panicked (likely in the output sink)".to_owned(),
                ))
            }),
            Inner::Ready(outcome) => outcome,
        }
    }
}
