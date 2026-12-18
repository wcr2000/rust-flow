//! The loop that executes stored runs (RF-007): claims ready tasks, starts
//! them with the RF-004 executor, stores their output, renews leases, stops
//! canceled or fenced-out processes and records results.
//!
//! A [`Runner`] is driven by calling [`Runner::step`] regularly from one
//! thread; it holds no store of its own. Every store change it makes is a
//! compare-and-set, so it can share a database with other runners, the API
//! and the CLI.

use std::collections::{BTreeMap, HashMap};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::Duration;

use rustflow_core::{TaskState, UnixMillis, random_hex};
use rustflow_dag::{EnvValue, PipelineSpec, TaskSpec, load_pipeline};
use rustflow_executor::{
    CancelToken, ChunkData, Executor, OutputChunk, ProcessEnd, ProcessSpec, TaskHandle,
};
use rustflow_storage::{FinishOutcome, LogStream, Store, StoreError};

use crate::{AttemptEnd, DEFAULT_LEASE, Result, TickReport, record_result, tick};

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
}

/// Executes stored runs. See the module documentation.
pub struct Runner {
    config: RunnerConfig,
    executor: Executor,
    active: Vec<Active>,
    tx: Sender<(i64, OutputChunk)>,
    rx: Receiver<(i64, OutputChunk)>,
    specs: HashMap<String, std::result::Result<PipelineSpec, String>>,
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
            executor: Executor::new(config.parallel),
            config,
            active: Vec::new(),
            tx,
            rx,
            specs: HashMap::new(),
        }
    }

    /// Processes running now (started and not yet recorded).
    pub fn active(&self) -> usize {
        self.active.len()
    }

    /// One pass at time `now`: store output, record finished attempts,
    /// cancel or renew running ones, tick, and start ready tasks. Only a
    /// store failure is an error; the runner can be stepped again after one.
    pub fn step(&mut self, store: &mut Store, now: UnixMillis) -> Result<StepReport> {
        let mut report = StepReport::default();
        self.store_output(store)?;
        self.collect_finished(store, now, &mut report)?;
        self.supervise(store, now)?;
        report.tick = tick(store, now)?;
        self.start_ready(store, now, &mut report)?;
        // Drop parsed snapshots of runs that are no longer open.
        if self.active.is_empty() && self.specs.len() > 256 {
            self.specs.clear();
        }
        Ok(report)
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
            let end = if outcome.end == ProcessEnd::Canceled {
                stopped += 1;
                AttemptEnd::Unknown("the runner shut down and stopped the process".to_owned())
            } else {
                AttemptEnd::from(&outcome.end)
            };
            let result = self
                .store_output(store)
                .and_then(|()| record_result(store, a.attempt_id, a.fence, &end, now).map(|_| ()));
            if let Err(e) = result {
                first_error.get_or_insert(e);
            }
        }
        match first_error {
            Some(e) => Err(e),
            None => Ok(stopped),
        }
    }

    /// Write output received from running processes to the store.
    fn store_output(&mut self, store: &mut Store) -> Result<()> {
        while let Ok((attempt_id, chunk)) = self.rx.try_recv() {
            match chunk.data {
                ChunkData::Bytes(bytes) => {
                    let stream = match chunk.stream {
                        rustflow_executor::Stream::Stdout => LogStream::Stdout,
                        rustflow_executor::Stream::Stderr => LogStream::Stderr,
                    };
                    store.append_log(attempt_id, stream, &bytes, chunk.at)?;
                }
                ChunkData::Truncated => {
                    let note = format!(
                        "{} passed the output limit; later bytes were not kept",
                        chunk.stream.as_str()
                    );
                    store.append_log(attempt_id, LogStream::System, note.as_bytes(), chunk.at)?;
                }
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
            let outcome = handle.join();
            // Every chunk was sent before the process thread returned.
            self.store_output(store)?;
            let end = AttemptEnd::from(&outcome.end);
            let recorded = record_result(store, a.attempt_id, a.fence, &end, now)?;
            report.finished.push(FinishedAttempt {
                task_state: store.task(&a.run_id, &a.task_id)?.map(|t| t.state),
                run_id: a.run_id,
                task_id: a.task_id,
                attempt_id: a.attempt_id,
                end,
                outcome: recorded,
            });
        }
        Ok(())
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
        if self.active.len() >= self.config.parallel {
            return Ok(());
        }
        for run in store.open_runs()? {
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
        let claim = match store.claim(run_id, task_id, &self.config.worker_id, lease_until, now) {
            Ok(c) => c,
            // Another runner took it, or it changed meanwhile.
            Err(StoreError::Conflict(_) | StoreError::AttemptsExhausted { .. }) => return Ok(()),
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
                store.append_log(claim.attempt_id, LogStream::System, message.as_bytes(), now)?;
                let end = AttemptEnd::SpawnFailed(message);
                let outcome = record_result(store, claim.attempt_id, claim.fence, &end, now)?;
                report.finished.push(FinishedAttempt {
                    run_id: run_id.to_owned(),
                    task_id: task_id.to_owned(),
                    attempt_id: claim.attempt_id,
                    end,
                    outcome,
                    task_state: store.task(run_id, task_id)?.map(|t| t.state),
                });
                return Ok(());
            }
        };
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
