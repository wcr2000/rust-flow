//! The loop that executes stored runs (RF-007): claims ready tasks, starts
//! them with the RF-004 executor, stores their output, renews leases, stops
//! canceled or fenced-out processes and records results.
//!
//! A [`Runner`] is driven by calling [`Runner::step`] regularly from one
//! thread; it holds no store of its own. Every store change it makes is a
//! compare-and-set, so it can share a database with other runners, the API
//! and the CLI.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::Duration;

use rustflow_core::{TaskState, UnixMillis, random_hex};
use rustflow_dag::{EnvValue, PipelineSpec, TaskSpec, load_pipeline};
use rustflow_executor::{
    CancelToken, ChunkData, Executor, OutputChunk, ProcessEnd, ProcessSpec, TaskHandle,
};
use rustflow_observability::{LineRedactor, Redactor};
use rustflow_storage::{FinishOutcome, LogStream, Store, StoreError};

use crate::{
    AttemptEnd, DEFAULT_LEASE, Result, SchedulerError, TickReport, record_result, tick_scoped,
};

/// How a [`Runner`] works.
#[derive(Debug, Clone)]
pub struct RunnerConfig {
    /// Recorded on each claim; unique per runner.
    pub worker_id: String,
    /// Most task processes running at once (at least 1).
    pub parallel: usize,
    /// Lease length; renewed when a third of it has passed.
    pub lease: Duration,
    /// Start tasks only of this run (used by `rustflow run`).
    pub only_run: Option<String>,
    /// Reads a variable of the runner's environment, for `from_env` values.
    pub env_lookup: fn(&str) -> Option<String>,
    /// Start task processes through this launcher (RF-004
    /// `Executor::with_launcher`); empty for none. The CLI uses itself, so
    /// that tasks do not inherit its blocked signals.
    pub launcher: Vec<std::ffi::OsString>,
}

fn process_env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

impl Default for RunnerConfig {
    fn default() -> Self {
        Self {
            worker_id: format!("runner-{}-{}", std::process::id(), random_hex(4)),
            parallel: 4,
            lease: DEFAULT_LEASE,
            only_run: None,
            env_lookup: process_env,
            launcher: Vec::new(),
        }
    }
}

/// An attempt the runner started.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartedAttempt {
    /// Run ID.
    pub run_id: String,
    /// Task ID.
    pub task_id: String,
    /// Attempt ID.
    pub attempt_id: i64,
    /// Attempt number (1 for the first).
    pub number: u32,
}

/// An attempt whose result the runner recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinishedAttempt {
    /// Run ID.
    pub run_id: String,
    /// Task ID.
    pub task_id: String,
    /// Attempt ID.
    pub attempt_id: i64,
    /// How it ended, as recorded.
    pub end: AttemptEnd,
    /// Whether the store accepted the result.
    pub outcome: FinishOutcome,
    /// The task's state after recording.
    pub task_state: Option<TaskState>,
}

/// What one [`Runner::step`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StepReport {
    /// Attempts started, in order.
    pub started: Vec<StartedAttempt>,
    /// Attempts finished and recorded, in order.
    pub finished: Vec<FinishedAttempt>,
    /// The scheduler tick of this step.
    pub tick: TickReport,
}

struct Active {
    run_id: String,
    task_id: String,
    attempt_id: i64,
    fence: i64,
    cancel: CancelToken,
    handle: Option<TaskHandle>,
    last_beat: UnixMillis,
    fenced_out: bool,
    /// The run was canceled (or ended) and the runner stopped the process.
    run_canceled: bool,
}

/// Output waiting to be written to the store.
struct PendingLog {
    attempt_id: i64,
    stream: LogStream,
    bytes: Vec<u8>,
    at: UnixMillis,
}

/// Redaction state of one attempt's output (RF-008): its rules and one line
/// buffer per stream.
struct Redaction {
    rules: Arc<Redactor>,
    stdout: LineRedactor,
    stderr: LineRedactor,
}

impl Redaction {
    fn new(rules: Redactor) -> Self {
        let rules = Arc::new(rules);
        Self {
            stdout: LineRedactor::new(Arc::clone(&rules)),
            stderr: LineRedactor::new(Arc::clone(&rules)),
            rules,
        }
    }

    fn stream(&mut self, stream: LogStream) -> Option<&mut LineRedactor> {
        match stream {
            LogStream::Stdout => Some(&mut self.stdout),
            LogStream::Stderr => Some(&mut self.stderr),
            LogStream::System => None,
        }
    }
}

/// A finished attempt whose result is not yet recorded.
struct PendingResult {
    run_id: String,
    task_id: String,
    attempt_id: i64,
    fence: i64,
    end: AttemptEnd,
}

/// Executes stored runs. See the module documentation.
pub struct Runner {
    config: RunnerConfig,
    executor: Executor,
    active: Vec<Active>,
    tx: Sender<(i64, OutputChunk)>,
    rx: Receiver<(i64, OutputChunk)>,
    specs: HashMap<String, std::result::Result<PipelineSpec, String>>,
    /// Kept until written, so a failing store loses no output.
    pending_logs: VecDeque<PendingLog>,
    /// Redaction state of attempts whose output may still arrive.
    redactions: HashMap<i64, Redaction>,
    /// Kept until recorded, so a failing store loses no result.
    pending_results: VecDeque<PendingResult>,
}

impl std::fmt::Debug for Runner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Runner")
            .field("config", &self.config)
            .field("active", &self.active.len())
            .finish()
    }
}

fn millis(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

impl Runner {
    /// A runner with no processes running.
    pub fn new(mut config: RunnerConfig) -> Self {
        config.parallel = config.parallel.max(1);
        let (tx, rx) = channel();
        Self {
            executor: Executor::new(config.parallel).with_launcher(config.launcher.clone()),
            config,
            active: Vec::new(),
            tx,
            rx,
            specs: HashMap::new(),
            pending_logs: VecDeque::new(),
            redactions: HashMap::new(),
            pending_results: VecDeque::new(),
        }
    }

    /// Attempts started and not yet recorded: running processes and
    /// finished attempts whose result could not be written yet.
    pub fn active(&self) -> usize {
        self.active.len() + self.pending_results.len()
    }

    /// One pass at time `now`: store output, record finished attempts,
    /// cancel or renew running ones, tick, and start ready tasks. Only a
    /// store failure is an error; the runner can be stepped again after one.
    /// Output and results that could not be written are kept and written
    /// by a later step, and running processes are supervised (canceled,
    /// renewed, fenced out) even when writing output failed.
    pub fn step(&mut self, store: &mut Store, now: UnixMillis) -> Result<StepReport> {
        let mut report = StepReport::default();
        let mut first_error = None;
        let mut keep = |r: Result<()>| {
            if let Err(e) = r {
                first_error.get_or_insert(e);
            }
        };
        keep(self.collect_finished(store, now, &mut report));
        keep(self.supervise(store, now));
        if first_error.is_none() {
            match tick_scoped(store, now, self.config.only_run.as_deref()) {
                Ok(t) => report.tick = t,
                Err(e) => first_error = Some(e),
            }
        }
        if first_error.is_none()
            && let Err(e) = self.start_ready(store, now, &mut report)
        {
            first_error = Some(e);
        }
        match first_error {
            Some(e) => Err(e),
            None => Ok(report),
        }
    }

    /// Stop every running process, wait for it, and record each attempt
    /// that this stopped as ended with an unknown outcome (RF-005 then
    /// retries it if the task is idempotent, otherwise it needs review).
    /// Returns how many processes were stopped.
    pub fn shutdown(&mut self, store: &mut Store, now: UnixMillis) -> Result<usize> {
        for a in &self.active {
            a.cancel.cancel();
        }
        let mut stopped = 0;
        let mut first_error = None;
        for mut a in std::mem::take(&mut self.active) {
            let Some(handle) = a.handle.take() else {
                continue;
            };
            let outcome = handle.join();
            let rules = self.finish_output(a.attempt_id, now);
            if let ProcessEnd::SpawnFailed(message) = &outcome.end {
                self.queue_system(a.attempt_id, message.as_bytes(), now, rules.as_deref());
            }
            // A process stopped because its run was canceled ended as
            // canceled; one stopped only by this shutdown has an unknown
            // outcome.
            let end = if outcome.end == ProcessEnd::Canceled && !a.run_canceled {
                stopped += 1;
                AttemptEnd::Unknown("the runner shut down and stopped the process".to_owned())
            } else {
                AttemptEnd::from(&outcome.end)
            };
            self.pending_results.push_back(PendingResult {
                run_id: a.run_id,
                task_id: a.task_id,
                attempt_id: a.attempt_id,
                fence: a.fence,
                end,
            });
        }
        if let Err(e) = self.record_pending(store, now, None) {
            first_error.get_or_insert(e);
        }
        match first_error {
            Some(e) => Err(e),
            None => Ok(stopped),
        }
    }

    /// Queue output received from a process, redacted line by line. Bytes
    /// of an unfinished line are held until the line ends, the stream
    /// reaches its cap or the process ends.
    fn queue_chunk(&mut self, attempt_id: i64, chunk: OutputChunk) {
        let stream = match chunk.stream {
            rustflow_executor::Stream::Stdout => LogStream::Stdout,
            rustflow_executor::Stream::Stderr => LogStream::Stderr,
        };
        let Some(redaction) = self.redactions.get_mut(&attempt_id) else {
            // Not expected: every chunk arrives before its attempt's output
            // is finished. Store it redacted by the fixed patterns, and keep
            // no state that nothing would remove.
            let (bytes, stream) = match chunk.data {
                ChunkData::Bytes(bytes) => (Redactor::default().redact(&bytes), stream),
                ChunkData::Truncated => (
                    format!(
                        "{} passed the output limit; later bytes were not kept",
                        chunk.stream.as_str()
                    )
                    .into_bytes(),
                    LogStream::System,
                ),
            };
            self.pending_logs.push_back(PendingLog {
                attempt_id,
                stream,
                bytes,
                at: chunk.at,
            });
            return;
        };
        let (ready, marker) = match chunk.data {
            ChunkData::Bytes(bytes) => (
                redaction
                    .stream(stream)
                    .map(|r| r.push(&bytes))
                    .unwrap_or_default(),
                None,
            ),
            // The stream reached its cap: release what it held, then say so.
            ChunkData::Truncated => (
                redaction
                    .stream(stream)
                    .map(LineRedactor::finish)
                    .unwrap_or_default(),
                Some(format!(
                    "{} passed the output limit; later bytes were not kept",
                    chunk.stream.as_str()
                )),
            ),
        };
        if !ready.is_empty() {
            self.pending_logs.push_back(PendingLog {
                attempt_id,
                stream,
                bytes: ready,
                at: chunk.at,
            });
        }
        if let Some(marker) = marker {
            self.pending_logs.push_back(PendingLog {
                attempt_id,
                stream: LogStream::System,
                bytes: marker.into_bytes(),
                at: chunk.at,
            });
        }
    }

    /// Queue everything received from an attempt's finished process,
    /// including the bytes its line buffers still hold, and forget its
    /// redaction state. Returns the attempt's rules, if it had any.
    fn finish_output(&mut self, attempt_id: i64, at: UnixMillis) -> Option<Arc<Redactor>> {
        while let Ok((id, chunk)) = self.rx.try_recv() {
            self.queue_chunk(id, chunk);
        }
        if let Some(mut redaction) = self.redactions.remove(&attempt_id) {
            for (stream, held) in [
                (LogStream::Stdout, redaction.stdout.finish()),
                (LogStream::Stderr, redaction.stderr.finish()),
            ] {
                if !held.is_empty() {
                    self.pending_logs.push_back(PendingLog {
                        attempt_id,
                        stream,
                        bytes: held,
                        at,
                    });
                }
            }
            return Some(redaction.rules);
        }
        None
    }

    /// Move output received from processes to the pending queue, then write
    /// the queue to the store in order. On a store failure the unwritten
    /// output stays queued for the next call.
    fn store_output(&mut self, store: &mut Store) -> Result<()> {
        while let Ok((attempt_id, chunk)) = self.rx.try_recv() {
            self.queue_chunk(attempt_id, chunk);
        }
        while let Some(log) = self.pending_logs.front() {
            match store.append_log(log.attempt_id, log.stream, &log.bytes, log.at) {
                Ok(()) => {
                    self.pending_logs.pop_front();
                }
                // A row-level error (the attempt is gone, say) would fail the
                // same way every time: report it once and drop the entry so
                // it does not hold up the rest of the queue.
                Err(e) if !e.is_database_failure() => {
                    self.pending_logs.pop_front();
                    return Err(e.into());
                }
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    /// Queue a `system` log line for `attempt_id`, after the output already
    /// received from its process. The message is redacted with the
    /// attempt's rules, or the fixed patterns if it has none.
    fn store_output_later(&mut self, attempt_id: i64, message: &[u8], at: UnixMillis) {
        while let Ok((id, chunk)) = self.rx.try_recv() {
            self.queue_chunk(id, chunk);
        }
        let rules = self
            .redactions
            .get(&attempt_id)
            .map(|r| Arc::clone(&r.rules));
        self.queue_system(attempt_id, message, at, rules.as_deref());
    }

    /// Queue a `system` log line redacted with `rules`, or the fixed
    /// patterns if there are none.
    fn queue_system(
        &mut self,
        attempt_id: i64,
        message: &[u8],
        at: UnixMillis,
        rules: Option<&Redactor>,
    ) {
        let bytes = match rules {
            Some(r) => r.redact(message),
            None => Redactor::default().redact(message),
        };
        self.pending_logs.push_back(PendingLog {
            attempt_id,
            stream: LogStream::System,
            bytes,
            at,
        });
    }

    /// Write pending output, then record pending results in order. On a
    /// store failure the rest stays pending for the next call.
    fn record_pending(
        &mut self,
        store: &mut Store,
        now: UnixMillis,
        mut report: Option<&mut StepReport>,
    ) -> Result<()> {
        // Results are recorded only once their output is stored, so a
        // finished attempt's log is complete when its outcome is visible.
        self.store_output(store)?;
        while let Some(p) = self.pending_results.front() {
            let recorded = match record_result(store, p.attempt_id, p.fence, &p.end, now) {
                Ok(recorded) => recorded,
                // As in `store_output`: a row-level error is reported once
                // and the entry dropped; a database failure keeps it queued.
                Err(SchedulerError::Store(e)) if !e.is_database_failure() => {
                    self.pending_results.pop_front();
                    return Err(e.into());
                }
                Err(e) => return Err(e),
            };
            // The result is recorded: take it off the queue before anything
            // else can fail, so it is never recorded twice.
            let Some(p) = self.pending_results.pop_front() else {
                break;
            };
            // The state is only for the report; a failed read leaves it unknown.
            let task_state = store
                .task(&p.run_id, &p.task_id)
                .ok()
                .flatten()
                .map(|t| t.state);
            if let Some(report) = report.as_deref_mut() {
                report.finished.push(FinishedAttempt {
                    run_id: p.run_id,
                    task_id: p.task_id,
                    attempt_id: p.attempt_id,
                    end: p.end,
                    outcome: recorded,
                    task_state,
                });
            }
        }
        Ok(())
    }

    fn collect_finished(
        &mut self,
        store: &mut Store,
        now: UnixMillis,
        report: &mut StepReport,
    ) -> Result<()> {
        let mut i = 0;
        while i < self.active.len() {
            let done = self.active[i]
                .handle
                .as_ref()
                .is_none_or(TaskHandle::is_finished);
            if !done {
                i += 1;
                continue;
            }
            let mut a = self.active.swap_remove(i);
            let Some(handle) = a.handle.take() else {
                continue;
            };
            // Every chunk was sent before the process thread returned.
            let outcome = handle.join();
            let rules = self.finish_output(a.attempt_id, now);
            if let ProcessEnd::SpawnFailed(message) = &outcome.end {
                // Why it did not start goes to the attempt's log too.
                self.queue_system(a.attempt_id, message.as_bytes(), now, rules.as_deref());
            }
            self.pending_results.push_back(PendingResult {
                run_id: a.run_id,
                task_id: a.task_id,
                attempt_id: a.attempt_id,
                fence: a.fence,
                end: AttemptEnd::from(&outcome.end),
            });
        }
        self.record_pending(store, now, Some(report))
    }

    /// Cancel processes of canceled runs, renew leases, and stop processes
    /// whose attempt is no longer current.
    fn supervise(&mut self, store: &mut Store, now: UnixMillis) -> Result<()> {
        let lease = millis(self.config.lease);
        let renew_after = (lease / 3).max(1);
        let mut canceled_runs: BTreeMap<String, bool> = BTreeMap::new();
        for a in &mut self.active {
            if !a.cancel.is_canceled() {
                let stop = match canceled_runs.get(&a.run_id) {
                    Some(v) => *v,
                    None => {
                        let v = store
                            .run(&a.run_id)?
                            .is_none_or(|r| r.cancel_requested || r.state.is_terminal());
                        canceled_runs.insert(a.run_id.clone(), v);
                        v
                    }
                };
                if stop {
                    a.run_canceled = true;
                    a.cancel.cancel();
                }
            }
            if !a.fenced_out && now.0.saturating_sub(a.last_beat.0) >= renew_after {
                if store.heartbeat(a.attempt_id, a.fence, now.plus_millis(lease))? {
                    a.last_beat = now;
                } else {
                    // Its result would be rejected; do not let it run on.
                    a.fenced_out = true;
                    a.cancel.cancel();
                }
            }
        }
        Ok(())
    }

    fn spec(&mut self, store: &Store, run_id: &str) -> Result<Option<&PipelineSpec>> {
        if !self.specs.contains_key(run_id) {
            let parsed = match store.snapshot(run_id)? {
                Some(text) => load_pipeline(&text).map_err(|d| d.to_string()),
                None => Err("no snapshot stored".to_owned()),
            };
            self.specs.insert(run_id.to_owned(), parsed);
        }
        Ok(self.specs.get(run_id).and_then(|r| r.as_ref().ok()))
    }

    fn start_ready(
        &mut self,
        store: &mut Store,
        now: UnixMillis,
        report: &mut StepReport,
    ) -> Result<()> {
        let open = store.open_runs()?;
        // Forget parsed snapshots of runs that are no longer open.
        let open_ids: BTreeSet<&str> = open.iter().map(|r| r.run_id.as_str()).collect();
        self.specs.retain(|id, _| open_ids.contains(id.as_str()));
        if self.active.len() >= self.config.parallel {
            return Ok(());
        }
        for run in open {
            if self
                .config
                .only_run
                .as_ref()
                .is_some_and(|only| *only != run.run_id)
                || run.cancel_requested
            {
                continue;
            }
            let ready: Vec<String> = store
                .tasks(&run.run_id)?
                .into_iter()
                .filter(|t| t.state == TaskState::Ready)
                .map(|t| t.task_id)
                .collect();
            for task_id in ready {
                if self.active.len() >= self.config.parallel {
                    return Ok(());
                }
                let Some(task) = self
                    .spec(store, &run.run_id)?
                    .and_then(|s| s.tasks.get(task_id.as_str()))
                    .cloned()
                else {
                    // A broken snapshot is reported by tick; leave the task.
                    continue;
                };
                self.start(store, &run.run_id, &task_id, &task, now, report)?;
            }
        }
        Ok(())
    }

    fn start(
        &mut self,
        store: &mut Store,
        run_id: &str,
        task_id: &str,
        task: &TaskSpec,
        now: UnixMillis,
        report: &mut StepReport,
    ) -> Result<()> {
        let lease_until = now.plus_millis(millis(self.config.lease));
        let claim = match store.claim_limited(
            run_id,
            task_id,
            &self.config.worker_id,
            lease_until,
            now,
            task.max_concurrency,
        ) {
            Ok(c) => c,
            // Another runner took it, it changed meanwhile, or its task is
            // at its concurrency limit (RF-115); a later step tries again.
            Err(
                StoreError::Conflict(_)
                | StoreError::AttemptsExhausted { .. }
                | StoreError::LimitReached(_),
            ) => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        report.started.push(StartedAttempt {
            run_id: run_id.to_owned(),
            task_id: task_id.to_owned(),
            attempt_id: claim.attempt_id,
            number: claim.number,
        });
        let spec = match self.process_spec(task) {
            Ok(spec) => spec,
            Err(message) => {
                // Queued first, so a store failure here loses neither the
                // message nor the result; a later step writes them.
                self.store_output_later(claim.attempt_id, message.as_bytes(), now);
                self.pending_results.push_back(PendingResult {
                    run_id: run_id.to_owned(),
                    task_id: task_id.to_owned(),
                    attempt_id: claim.attempt_id,
                    fence: claim.fence,
                    end: AttemptEnd::SpawnFailed(message),
                });
                return self.record_pending(store, now, Some(report));
            }
        };
        // Values taken from the runner's environment are secrets for
        // redaction; literals are not.
        let secrets = task
            .env
            .iter()
            .filter(|(_, v)| matches!(v, EnvValue::FromEnv(_)))
            .filter_map(|(name, _)| spec.env.get(name));
        self.redactions
            .insert(claim.attempt_id, Redaction::new(Redactor::new(secrets)));
        let cancel = CancelToken::new();
        let tx = self.tx.clone();
        let attempt_id = claim.attempt_id;
        let sink = Box::new(move |chunk: OutputChunk| {
            // The receiver lives as long as the runner; a send can only
            // fail while the runner is being dropped.
            let _ = tx.send((attempt_id, chunk));
        });
        // A slot is free: at most `parallel` attempts are active, and a
        // finished process frees its slot before it is collected.
        let handle = self.executor.spawn(spec, cancel.clone(), sink);
        self.active.push(Active {
            run_id: run_id.to_owned(),
            task_id: task_id.to_owned(),
            attempt_id,
            fence: claim.fence,
            cancel,
            handle: Some(handle),
            last_beat: now,
            fenced_out: false,
            run_canceled: false,
        });
        Ok(())
    }

    /// The process to start for `task`, or why it cannot be started. The
    /// message names variables, never their values.
    fn process_spec(&self, task: &TaskSpec) -> std::result::Result<ProcessSpec, String> {
        let mut spec = ProcessSpec::new(task.command.clone());
        spec.timeout = task.timeout_seconds.map(Duration::from_secs);
        for (name, value) in &task.env {
            let resolved = match value {
                EnvValue::Literal(v) => v.clone(),
                EnvValue::FromEnv(source) => (self.config.env_lookup)(source).ok_or_else(|| {
                    format!(
                        "environment variable {source} (for task variable {name}) is not set \
                         in the runner's environment; the task was not started"
                    )
                })?,
            };
            spec.env.insert(name.clone(), resolved);
        }
        Ok(spec)
    }
}

impl Drop for Runner {
    /// Processes must not outlive the runner unsupervised: stop them. Their
    /// attempts keep their leases, which expire and are recovered by a tick.
    fn drop(&mut self) {
        for a in &self.active {
            a.cancel.cancel();
        }
        for a in &mut self.active {
            if let Some(h) = a.handle.take() {
                let _ = h.join();
            }
        }
    }
}
