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

use std::path::PathBuf;

use rustflow_core::{Json, TaskState, UnixMillis, random_hex};
use rustflow_dag::template::{Lookup, Piece, parse_template, render, resolve_output};
use rustflow_dag::{
    EnvValue, HookSpec, ParamValue, PipelineSpec, SecretRef, TaskSpec, TriggerRule,
    is_hook_task_id, load_pipeline,
};
use rustflow_executor::{
    CancelToken, ChunkData, Executor, OutputChunk, ProcessEnd, ProcessSpec, TaskHandle,
};
use rustflow_observability::{LineRedactor, Redactor};
use rustflow_storage::{
    FinishOutcome, LogStream, MAX_OUTPUT_BYTES, RunRecord, Store, StoreError, base_task_id,
    copy_index,
};

use crate::secrets::SecretConfig;
use crate::tick::{OutputValue, effective_output};
use crate::{
    AttemptEnd, DEFAULT_LEASE, Result, SchedulerError, TickReport, effective_params,
    record_result_with_output, tick_scoped,
};

/// How often a runner refreshes its row in the worker registry (RF-113,
/// ADR-016). A row whose `last_seen_at` is older than three of these is
/// stale (`WORKER_STALE_AFTER_MS` in the store).
pub const WORKER_HEARTBEAT_MS: i64 = 5_000;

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
    /// Reads a variable of the runner's environment, for `from_env` values
    /// and for the `env` secret provider.
    pub env_lookup: fn(&str) -> Option<String>,
    /// Secret providers for `{secret: ...}` task variables (RF-116).
    pub secrets: SecretConfig,
    /// Start task processes through this launcher (RF-004
    /// `Executor::with_launcher`); empty for none. The CLI uses itself, so
    /// that tasks do not inherit its blocked signals.
    pub launcher: Vec<std::ffi::OsString>,
    /// Start only tasks of these worker pools (RF-113); empty for every
    /// pool.
    pub pools: Vec<String>,
    /// Bundle label the worker's task programs are deployed from (RF-113,
    /// ADR-020): a pipeline that names a `bundle` runs only on a runner
    /// started with that same label. `None` runs only pipelines without a
    /// bundle. `rustflow run` (one-shot, `only_run`) ignores it.
    pub bundle: Option<String>,
    /// Also run the scheduler tick on each step (move tasks to ready,
    /// finish runs, recover expired leases). A standing worker (RF-113)
    /// leaves that to `serve`.
    pub tick: bool,
    /// How `runtime: container` tasks start (RF-120); `None` makes them
    /// fail with a message saying no container backend is configured.
    pub container: Option<ContainerConfig>,
}

/// How a runner starts `runtime: container` tasks (RF-120): through a
/// container runner program (the CLI's `__container-run`) given the
/// backend, the engine's tool and the task's container settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContainerConfig {
    /// The container runner and its first arguments.
    pub program: Vec<String>,
    /// `docker`, `podman` or `kubernetes`.
    pub backend: String,
    /// The engine's command-line tool.
    pub cli: String,
    /// Environment for that tool (the task's own is separate).
    pub cli_env: Vec<(String, String)>,
    /// Kubernetes namespace.
    pub namespace: String,
}

/// A stable short key for a task instance (FNV-1a, 64 bits, hex), used to
/// find containers left by earlier attempts of the same task (RF-120).
pub fn container_task_key(run_id: &str, task_id: &str) -> String {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in run_id.bytes().chain(*b"/").chain(task_id.bytes()) {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{h:016x}")
}

/// Turn a task's process into its container runner process (RF-120).
fn containerize(
    config: Option<&ContainerConfig>,
    mut spec: ProcessSpec,
    task: &TaskSpec,
    container: &rustflow_dag::ContainerSpec,
    run_id: &str,
    task_id: &str,
    attempt_id: i64,
) -> std::result::Result<ProcessSpec, String> {
    let Some(cfg) = config else {
        return Err(
            "this task has `runtime: container`, but this runner has no container backend; \
             start serve or worker with --container-backend docker, podman or kubernetes"
                .to_owned(),
        );
    };
    let key = container_task_key(run_id, task_id);
    let mut argv: Vec<String> = cfg.program.clone();
    let mut opt = |k: &str, v: String| {
        argv.push(k.to_owned());
        argv.push(v);
    };
    opt("--backend", cfg.backend.clone());
    opt("--cli", cfg.cli.clone());
    for (k, v) in &cfg.cli_env {
        opt("--cli-env", format!("{k}={v}"));
    }
    opt("--name", format!("rf-{attempt_id}-{}", &key[..8]));
    opt("--task-key", key);
    opt("--attempt", attempt_id.to_string());
    opt("--image", container.image.clone());
    opt("--namespace", cfg.namespace.clone());
    if let (Some(text), Some(n)) = (&container.cpu, container.cpu_millis) {
        opt("--cpu", text.clone());
        opt("--cpu-millis", n.to_string());
    }
    if let (Some(text), Some(n)) = (&container.memory, container.memory_bytes) {
        opt("--memory", text.clone());
        opt("--memory-bytes", n.to_string());
    }
    for (k, v) in &container.node_selector {
        opt("--node-selector", format!("{k}={v}"));
    }
    for (k, v) in &container.labels {
        opt("--label", format!("{k}={v}"));
    }
    for (k, v) in &container.annotations {
        opt("--annotation", format!("{k}={v}"));
    }
    // Only the task's own variables and RustFlow's go into the container,
    // not the worker's PATH, HOME and the like.
    for k in spec.env.keys() {
        if task.env.contains_key(k) || (k.starts_with("RUSTFLOW_") && k != "RUSTFLOW_OUTPUT_FILE") {
            opt("--forward", k.clone());
        }
    }
    // A Kubernetes Secret reference names the Secret and key in the pod
    // spec instead of passing a value (RF-120, ADR-019): the worker never
    // holds the value, and only the Kubernetes backend can supply it.
    for (name, value) in &task.env {
        if let EnvValue::K8sSecret(reference) = value {
            if cfg.backend != "kubernetes" {
                return Err(format!(
                    "task variable {name} refers to Kubernetes Secret {}#{}, which the container \
                     backend `{}` cannot supply; the task was not started",
                    reference.name, reference.key, cfg.backend
                ));
            }
            opt(
                "--secret-env",
                format!("{name}={}#{}", reference.name, reference.key),
            );
        }
    }
    argv.push("--".to_owned());
    argv.append(&mut spec.argv);
    spec.argv = argv;
    Ok(spec)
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
            secrets: SecretConfig::default(),
            launcher: Vec::new(),
            pools: Vec::new(),
            bundle: None,
            tick: true,
            container: None,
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
    /// Where the task may write its output (RF-111).
    output_path: Option<PathBuf>,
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
    /// Validated output to store if the task succeeds (RF-111).
    output: Option<String>,
}

/// Values a task's placeholders take (RF-111, RF-119).
struct Values {
    params: BTreeMap<String, ParamValue>,
    run: RunRecord,
    /// The task's dependencies, to split output references (task IDs may
    /// contain dots).
    deps: Vec<String>,
    /// Outputs of the task's upstream tasks that reported one.
    outputs: BTreeMap<String, Json>,
    /// For a mapped copy: its index and list element (RF-117).
    item: Option<(u32, Json)>,
}

impl Lookup for Values {
    fn map(&self, field: &str, path: &str) -> std::result::Result<Option<String>, String> {
        let Some((index, item)) = &self.item else {
            return Err("`${map.…}` is only available in a mapped task".to_owned());
        };
        match field {
            "index" => Ok(Some(index.to_string())),
            _ => match item.at_path(path) {
                Some(v) => Ok(Some(v.to_text())),
                None => Err(format!(
                    "the mapped element has no value at `{path}`; the task was not started"
                )),
            },
        }
    }

    fn param(&self, name: &str) -> Option<String> {
        self.params.get(name).map(ParamValue::to_text)
    }

    fn run(&self, field: &str) -> Option<String> {
        let ms = |t: Option<UnixMillis>| t.map(|t| t.0.to_string());
        match field {
            "id" => Some(self.run.run_id.clone()),
            "key" => Some(self.run.run_key.clone()),
            "trigger" => Some(self.run.trigger.as_str().to_owned()),
            "logical_start" => ms(self.run.logical_start),
            "logical_end" => ms(self.run.logical_end),
            _ => None,
        }
    }

    fn output(&self, task: &str, path: &str) -> std::result::Result<Option<String>, String> {
        let deps: Vec<&str> = self.deps.iter().map(String::as_str).collect();
        let Some((task, path)) = resolve_output(task, path, &deps) else {
            return Err(format!("`{task}` is not a dependency of this task"));
        };
        let path = path.as_str();
        let Some(value) = self.outputs.get(task) else {
            // No output: the upstream task reported none, or did not succeed.
            return Ok(None);
        };
        match value.at_path(path) {
            Some(v) => Ok(Some(v.to_text())),
            None => Err(format!(
                "the output of `{task}` has no value at `{path}`; the task was not started"
            )),
        }
    }
}

fn task_id_base(task_id: &str) -> String {
    base_task_id(task_id).to_owned()
}

/// The task-like spec a hook runs with (RF-112, ADR-032): the hook's
/// command, settings and env, with no dependency, map, container or sensor.
fn hook_task(hook: &HookSpec) -> TaskSpec {
    TaskSpec {
        command: hook.command.clone(),
        depends_on: Vec::new(),
        timeout_seconds: hook.timeout_seconds,
        max_attempts: hook.max_attempts,
        retry_delay_seconds: hook.retry_delay_seconds,
        idempotent: hook.idempotent,
        env: hook.env.clone(),
        max_concurrency: None,
        trigger_rule: TriggerRule::AllSuccess,
        allow_failure: false,
        map: None,
        produces: Vec::new(),
        pool: None,
        container: None,
        memory_bytes: None,
        sensor: None,
    }
}

/// The file name of a run's hook summary (FNV-1a, 64 bits, hex).
fn summary_file(run_id: &str) -> String {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in run_id.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("run-summary-{h:016x}.json")
}

/// Whether any command element or literal env value of `task` has a
/// placeholder.
fn uses_placeholders(task: &TaskSpec) -> bool {
    let has = |t: &str| {
        parse_template(t).map_or(true, |p| p.iter().any(|x| !matches!(x, Piece::Text(_))))
    };
    task.command.iter().any(|a| has(a))
        || task.env.values().any(|v| match v {
            EnvValue::Literal(t) => has(t),
            EnvValue::FromEnv(_)
            | EnvValue::Secret(_)
            | EnvValue::Variable(_)
            | EnvValue::K8sSecret(_) => false,
        })
}

/// Redact every string (keys too) in `v` with `rules`, keeping strings as
/// strings, so redaction never breaks the JSON and secrets written with
/// escapes are found in their decoded form.
fn redact_json(v: Json, rules: &Redactor) -> Json {
    let red = |s: String| -> String {
        String::from_utf8(rules.redact(s.as_bytes()))
            .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
    };
    match v {
        Json::String(s) => Json::String(red(s)),
        Json::Array(items) => {
            Json::Array(items.into_iter().map(|i| redact_json(i, rules)).collect())
        }
        Json::Object(members) => Json::Object(
            members
                .into_iter()
                .map(|(k, v)| (red(k), redact_json(v, rules)))
                .collect(),
        ),
        other => other,
    }
}

/// Read and check the output file a task wrote: absent or empty means no
/// output; otherwise it must be at most [`MAX_OUTPUT_BYTES`] of JSON.
/// Secrets are redacted with the attempt's rules before checking.
fn read_output(
    path: &std::path::Path,
    rules: Option<&Redactor>,
) -> std::result::Result<Option<String>, String> {
    use std::io::Read as _;
    // Only a regular file is read: a FIFO, device or directory (or a
    // symlink to one) would block or fail the runner.
    match std::fs::symlink_metadata(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("the output file could not be read: {e}")),
        Ok(m) if !m.file_type().is_file() => {
            return Err("the output path is not a regular file".to_owned());
        }
        Ok(_) => {}
    }
    let file =
        std::fs::File::open(path).map_err(|e| format!("the output file could not be read: {e}"))?;
    let mut bytes = Vec::new();
    let limit = u64::try_from(MAX_OUTPUT_BYTES).unwrap_or(u64::MAX) + 1;
    file.take(limit)
        .read_to_end(&mut bytes)
        .map_err(|e| format!("the output file could not be read: {e}"))?;
    if bytes.len() > MAX_OUTPUT_BYTES {
        return Err(format!(
            "the task's output is larger than {MAX_OUTPUT_BYTES} bytes; put bulk data in storage \
             and output a reference to it"
        ));
    }
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Ok(None);
    }
    let text = String::from_utf8(bytes).map_err(|_| "the task's output is not UTF-8".to_owned())?;
    let value = Json::parse(&text).map_err(|e| format!("the task's output is not JSON: {e}"))?;
    let default_rules = Redactor::default();
    let value = redact_json(value, rules.unwrap_or(&default_rules));
    let compact = value.to_json();
    if compact.len() > MAX_OUTPUT_BYTES {
        return Err(format!(
            "the task's output is larger than {MAX_OUTPUT_BYTES} bytes"
        ));
    }
    Ok(Some(compact))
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
    /// Private directory for task output files, created on first use.
    outputs_dir: Option<PathBuf>,
    /// Tasks whose claim hit their concurrency limit in this step; their
    /// other ready copies are not tried again until the next step.
    limited: BTreeSet<String>,
    /// Parsed lists that mapped tasks map over, by run and task (RF-117).
    map_lists: HashMap<(String, String), Json>,
    /// Where each run's hook summary was written, by run (RF-112, ADR-032).
    hook_summaries: HashMap<String, PathBuf>,
    /// Draining (RF-113): no new tasks start; running ones are supervised
    /// and recorded as usual.
    draining: bool,
    /// When this runner last wrote its row in the worker registry; `None`
    /// until the first step that registered it.
    last_heartbeat: Option<UnixMillis>,
    /// Whether this runner has a row in the worker registry.
    registered: bool,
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
            outputs_dir: None,
            limited: BTreeSet::new(),
            map_lists: HashMap::new(),
            hook_summaries: HashMap::new(),
            draining: false,
            last_heartbeat: None,
            registered: false,
        }
    }

    /// Whether [`Runner::step`] also ticks (moves tasks to `ready`, finishes
    /// runs, recovers expired leases). A `serve` on standby (RF-130) runs
    /// tasks but leaves ticking to the leader.
    pub fn set_tick(&mut self, on: bool) {
        self.config.tick = on;
    }

    /// Stop starting new tasks (RF-113). Running tasks go on, are renewed,
    /// canceled and recorded by later steps; [`Runner::shutdown`] stops
    /// whatever is still running.
    pub fn drain(&mut self) {
        self.draining = true;
    }

    /// Whether [`Runner::drain`] was called.
    pub fn is_draining(&self) -> bool {
        self.draining
    }

    /// Write this runner's row in the worker registry (RF-113, ADR-016) at
    /// its first step, then at most every [`WORKER_HEARTBEAT_MS`], with the
    /// pools it serves, its bundle label (ADR-021) and its slots. A runner
    /// with `only_run` (`rustflow run`) and one that was draining from its
    /// first step (`serve --no-execute`) never registers; one that has
    /// registered keeps its row fresh while it drains, until
    /// [`Runner::shutdown`] removes it. A write that fails is tried again on
    /// the next step and never fails the step: the registry is a diagnostic
    /// view, not task state.
    fn heartbeat(&mut self, store: &mut Store, now: UnixMillis) {
        let due = match self.last_heartbeat {
            None => true,
            Some(last) => now.0.saturating_sub(last.0) >= WORKER_HEARTBEAT_MS,
        };
        if !due {
            return;
        }
        let registered = store.register_worker(
            &self.config.worker_id,
            &self.config.pools,
            self.config.bundle.as_deref(),
            self.config.parallel,
            now,
        );
        if registered.is_ok() {
            self.registered = true;
            self.last_heartbeat = Some(now);
        }
    }

    /// Write output and results that earlier steps or [`Runner::shutdown`]
    /// could not write yet (for example because the store was busy).
    /// Nothing is lost on failure; call again.
    pub fn flush(&mut self, store: &mut Store, now: UnixMillis) -> Result<()> {
        self.record_pending(store, now, None)
    }

    /// The runner's ID, recorded on its claims.
    pub fn worker_id(&self) -> &str {
        &self.config.worker_id
    }

    /// The runner's private output directory, created (mode 0700) if needed.
    fn outputs_dir(&mut self) -> std::result::Result<PathBuf, String> {
        if let Some(d) = &self.outputs_dir {
            return Ok(d.clone());
        }
        let dir = std::env::temp_dir().join(format!(
            "rustflow-outputs-{}-{}",
            std::process::id(),
            random_hex(6)
        ));
        let mut b = std::fs::DirBuilder::new();
        {
            use std::os::unix::fs::DirBuilderExt as _;
            b.mode(0o700);
        }
        b.create(&dir)
            .map_err(|e| format!("could not create the task output directory: {e}"))?;
        self.outputs_dir = Some(dir.clone());
        Ok(dir)
    }

    /// The run summary file a hook attempt gets in `RUSTFLOW_RUN_SUMMARY`
    /// (RF-112, ADR-032): written once per run into the runner's private
    /// directory, then the same path for every attempt of every hook of
    /// that run. It holds the run's identity and state and every task's ID,
    /// state and attempts; no params, environment or secrets.
    fn hook_summary(
        &mut self,
        store: &Store,
        run_id: &str,
    ) -> std::result::Result<PathBuf, String> {
        if let Some(path) = self.hook_summaries.get(run_id) {
            return Ok(path.clone());
        }
        let run = store
            .run(run_id)
            .map_err(|e| format!("could not read run {run_id} for the hook summary: {e}"))?
            .ok_or_else(|| format!("run {run_id} is gone; the hook was not started"))?;
        let rows = store
            .tasks(run_id)
            .map_err(|e| format!("could not read the tasks for the hook summary: {e}"))?;
        let tasks: Vec<Json> = rows
            .into_iter()
            .filter(|t| !is_hook_task_id(&t.task_id))
            .map(|t| {
                Json::Object(vec![
                    ("id".to_owned(), Json::String(t.task_id)),
                    (
                        "state".to_owned(),
                        Json::String(t.state.as_str().to_owned()),
                    ),
                    ("attempts".to_owned(), Json::Number(t.attempts.to_string())),
                ])
            })
            .collect();
        let ms = |t: Option<UnixMillis>| t.map_or(Json::Null, |t| Json::Number(t.0.to_string()));
        let summary = Json::Object(vec![
            ("run_id".to_owned(), Json::String(run.run_id)),
            ("key".to_owned(), Json::String(run.run_key)),
            ("pipeline".to_owned(), Json::String(run.workflow)),
            (
                "state".to_owned(),
                Json::String(run.state.as_str().to_owned()),
            ),
            (
                "trigger".to_owned(),
                Json::String(run.trigger.as_str().to_owned()),
            ),
            ("logical_start".to_owned(), ms(run.logical_start)),
            ("logical_end".to_owned(), ms(run.logical_end)),
            ("tasks".to_owned(), Json::Array(tasks)),
        ]);
        let dir = self.outputs_dir()?;
        let path = dir.join(summary_file(run_id));
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
        {
            Ok(mut file) => {
                use std::io::Write as _;
                file.write_all(summary.to_json().as_bytes())
                    .map_err(|e| format!("could not write the run summary: {e}"))?;
            }
            // A retry or another worker of the run got there first; the
            // summary is the same: the run's state and tasks no longer change.
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(format!("could not create the run summary: {e}")),
        }
        self.hook_summaries.insert(run_id.to_owned(), path.clone());
        Ok(path)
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
        if self.config.only_run.is_none() && (self.registered || !self.draining) {
            self.heartbeat(store, now);
        }
        let mut first_error = None;
        let mut keep = |r: Result<()>| {
            if let Err(e) = r {
                first_error.get_or_insert(e);
            }
        };
        keep(self.collect_finished(store, now, &mut report));
        keep(self.supervise(store, now));
        if first_error.is_none() && self.config.tick {
            match tick_scoped(store, now, self.config.only_run.as_deref()) {
                Ok(t) => report.tick = t,
                Err(e) => first_error = Some(e),
            }
        }
        if first_error.is_none()
            && !self.draining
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
            let mut end = if outcome.end == ProcessEnd::Canceled && !a.run_canceled {
                stopped += 1;
                AttemptEnd::Unknown("the runner shut down and stopped the process".to_owned())
            } else {
                AttemptEnd::from(&outcome.end)
            };
            // A process that finished before the stop keeps its output.
            let mut output = None;
            if let Some(p) = &a.output_path {
                if end == AttemptEnd::Exited(0) {
                    match read_output(p, rules.as_deref()) {
                        Ok(o) => output = o,
                        Err(message) => {
                            self.queue_system(
                                a.attempt_id,
                                message.as_bytes(),
                                now,
                                rules.as_deref(),
                            );
                            end = AttemptEnd::BadOutput(message);
                        }
                    }
                }
                let _ = std::fs::remove_file(p);
            }
            self.pending_results.push_back(PendingResult {
                run_id: a.run_id,
                task_id: a.task_id,
                attempt_id: a.attempt_id,
                fence: a.fence,
                end,
                output,
            });
        }
        if let Err(e) = self.record_pending(store, now, None) {
            first_error.get_or_insert(e);
        }
        if self.registered {
            let _ = store.remove_worker(&self.config.worker_id);
            self.registered = false;
            self.last_heartbeat = None;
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
            let recorded = match record_result_with_output(
                store,
                p.attempt_id,
                p.fence,
                &p.end,
                p.output.as_deref(),
                now,
            ) {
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
            let mut end = AttemptEnd::from(&outcome.end);
            let mut output = None;
            if let Some(path) = &a.output_path {
                if end == AttemptEnd::Exited(0) {
                    match read_output(path, rules.as_deref()) {
                        Ok(o) => output = o,
                        Err(message) => {
                            self.queue_system(
                                a.attempt_id,
                                message.as_bytes(),
                                now,
                                rules.as_deref(),
                            );
                            end = AttemptEnd::BadOutput(message);
                        }
                    }
                }
                let _ = std::fs::remove_file(path);
            }
            self.pending_results.push_back(PendingResult {
                run_id: a.run_id,
                task_id: a.task_id,
                attempt_id: a.attempt_id,
                fence: a.fence,
                end,
                output,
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
                        // A hook process legitimately runs in a run that has
                        // already ended (RF-112, ADR-032); it is stopped only
                        // when the run was canceled.
                        let v = store.run(&a.run_id)?.is_none_or(|r| {
                            r.cancel_requested
                                || (r.state.is_terminal() && !is_hook_task_id(&a.task_id))
                        });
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
        // Forget parsed snapshots and lists of runs that are no longer open.
        let open_ids: BTreeSet<&str> = open.iter().map(|r| r.run_id.as_str()).collect();
        self.specs.retain(|id, _| open_ids.contains(id.as_str()));
        self.map_lists
            .retain(|(run, _), _| open_ids.contains(run.as_str()));
        self.limited.clear();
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
            // A pipeline that names a bundle runs only on a runner started
            // with that label (RF-113, ADR-020); one without a bundle runs
            // on any runner. `rustflow run` runs the pipeline in place and
            // ignores `bundle`.
            if self.config.only_run.is_none() {
                let required = self
                    .spec(store, &run.run_id)?
                    .and_then(|s| s.bundle.clone());
                if required.is_some_and(|b| self.config.bundle.as_deref() != Some(b.as_str())) {
                    continue;
                }
            }
            let mut ready: Vec<String> = store
                .tasks(&run.run_id)?
                .into_iter()
                .filter(|t| t.state == TaskState::Ready)
                .map(|t| t.task_id)
                .collect();
            // Mapped copies in index order, not text order.
            ready.sort_by(|a, b| {
                (base_task_id(a), copy_index(a)).cmp(&(base_task_id(b), copy_index(b)))
            });
            for task_id in ready {
                if self.limited.contains(base_task_id(&task_id)) {
                    continue;
                }
                if self.active.len() >= self.config.parallel {
                    return Ok(());
                }
                let pools = self.config.pools.clone();
                let Some(task) = self
                    .spec(store, &run.run_id)?
                    .and_then(|s| s.tasks.get(base_task_id(&task_id)))
                    // Another pool's worker runs it.
                    .filter(|t| pools.is_empty() || pools.iter().any(|p| p == t.pool()))
                    .cloned()
                else {
                    // A broken snapshot is reported by tick; leave the task.
                    continue;
                };
                self.start(store, &run.run_id, &task_id, &task, now, report)?;
            }
        }
        // Hooks of runs that have ended (RF-112, ADR-032): a ready hook row
        // starts as a process from its hook's spec, like a task of its own.
        for run in store.open_hook_runs()? {
            if self
                .config
                .only_run
                .as_ref()
                .is_some_and(|only| *only != run.run_id)
            {
                continue;
            }
            if self.active.len() >= self.config.parallel {
                return Ok(());
            }
            if self.config.only_run.is_none() {
                let required = self
                    .spec(store, &run.run_id)?
                    .and_then(|s| s.bundle.clone());
                if required.is_some_and(|b| self.config.bundle.as_deref() != Some(b.as_str())) {
                    continue;
                }
            }
            let hooks: Vec<String> = store
                .tasks(&run.run_id)?
                .into_iter()
                .filter(|t| t.state == TaskState::Ready && is_hook_task_id(&t.task_id))
                .map(|t| t.task_id)
                .collect();
            for task_id in hooks {
                if self.active.len() >= self.config.parallel {
                    return Ok(());
                }
                let Some(hook) = self
                    .spec(store, &run.run_id)?
                    .and_then(|s| s.hook(&task_id).cloned())
                else {
                    continue;
                };
                let task = hook_task(&hook);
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
        // Read what the task's placeholders need before claiming: a store
        // failure here costs no attempt. Upstream outputs cannot change
        // once those tasks have succeeded.
        let values = if uses_placeholders(task) {
            Some(self.values(store, run_id, task_id, task)?)
        } else {
            None
        };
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
            Err(StoreError::LimitReached(_)) => {
                self.limited.insert(base_task_id(task_id).to_owned());
                return Ok(());
            }
            Err(StoreError::Conflict(_) | StoreError::AttemptsExhausted { .. }) => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        report.started.push(StartedAttempt {
            run_id: run_id.to_owned(),
            task_id: task_id.to_owned(),
            attempt_id: claim.attempt_id,
            number: claim.number,
        });
        // Stored variables are read in the attempt, after the claim and
        // before the process starts (RF-116); a missing one fails the
        // attempt without starting anything. A variable read here is
        // recorded as used, best effort (RF-116 part 4).
        let variables = self.variables(store, task, now)?;
        let hook = is_hook_task_id(task_id);
        // Without an output directory the task still runs, only without
        // RUSTFLOW_OUTPUT_FILE; the attempt's log says why. A hook has no
        // output file (RF-112, ADR-032).
        let output_path = if hook {
            None
        } else {
            match self.outputs_dir() {
                Ok(dir) => Some(dir.join(format!("attempt-{}.json", claim.attempt_id))),
                Err(message) => {
                    self.store_output_later(
                        claim.attempt_id,
                        format!("{message}; the task runs without RUSTFLOW_OUTPUT_FILE").as_bytes(),
                        now,
                    );
                    None
                }
            }
        };
        let prepared = values
            .as_ref()
            .map_or_else(
                || self.plain_process_spec(task, &variables),
                |v| self.process_spec(task, v, &variables),
            )
            .map(|(mut spec, secret_texts)| {
                spec.task = Some(task_id.to_owned());
                spec.memory_bytes = task.memory_bytes;
                spec.env.insert("RUSTFLOW_RUN_ID".into(), run_id.to_owned());
                spec.env
                    .insert("RUSTFLOW_TASK_ID".into(), task_id.to_owned());
                spec.env
                    .insert("RUSTFLOW_ATTEMPT".into(), claim.number.to_string());
                if let Some(i) = copy_index(task_id) {
                    spec.env.insert("RUSTFLOW_MAP_INDEX".into(), i.to_string());
                }
                if let Some(path) = &output_path {
                    spec.env
                        .insert("RUSTFLOW_OUTPUT_FILE".into(), path.display().to_string());
                }
                (spec, secret_texts)
            });
        // Every attempt of every hook of the run gets the run summary file
        // (RF-112, ADR-032); a hook without a writable summary does not start.
        let prepared = prepared.and_then(|(mut spec, secret_texts)| {
            if hook {
                let path = self.hook_summary(store, run_id)?;
                spec.env
                    .insert("RUSTFLOW_RUN_SUMMARY".into(), path.display().to_string());
            }
            Ok((spec, secret_texts))
        });
        let prepared = match &task.container {
            None => prepared,
            Some(c) => prepared.and_then(|(spec, secret_texts)| {
                containerize(
                    self.config.container.as_ref(),
                    spec,
                    task,
                    c,
                    run_id,
                    task_id,
                    claim.attempt_id,
                )
                .map(|spec| (spec, secret_texts))
            }),
        };
        let (spec, secret_texts) = match prepared {
            Ok(p) => p,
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
                    output: None,
                });
                return self.record_pending(store, now, Some(report));
            }
        };
        // Values taken from the runner's environment and resolved secrets
        // are secrets for redaction; literals are not. A secret picked with
        // `#field` also brings the whole provider text (RF-116).
        let secrets: Vec<String> = task
            .env
            .iter()
            .filter(|(_, v)| matches!(v, EnvValue::FromEnv(_) | EnvValue::Secret(_)))
            .filter_map(|(name, _)| spec.env.get(name).cloned())
            .chain(secret_texts)
            .collect();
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
            output_path,
        });
        Ok(())
    }

    /// The values `task`'s placeholders take in run `run_id`.
    fn values(
        &mut self,
        store: &Store,
        run_id: &str,
        task_id: &str,
        task: &TaskSpec,
    ) -> Result<Values> {
        let run = store
            .run(run_id)?
            .ok_or_else(|| StoreError::NotFound(format!("run {run_id}")))?;
        let spec = self.specs.get(run_id).and_then(|s| s.as_ref().ok());
        let params = match spec {
            Some(spec) => effective_params(spec, run.params.as_deref()),
            None => BTreeMap::new(),
        };
        // Every dependency's output as downstream tasks see it: a normal
        // task's stored output, or for a mapped task the list of its
        // copies' outputs in index order, null where a copy has none
        // (RF-117). Stored outputs were checked as JSON before they were
        // stored; one that no longer parses reads as none.
        let mut outputs = BTreeMap::new();
        for dep in &task.depends_on {
            match effective_output(store, run_id, dep.as_str())? {
                OutputValue::Value(value) => {
                    outputs.insert(dep.as_str().to_owned(), value);
                }
                // A mapped upstream skipped for an empty list has no
                // copies; its list is still the empty list, as before.
                OutputValue::Missing
                    if spec
                        .and_then(|s| s.tasks.get(dep.as_str()))
                        .is_some_and(|t| t.map.is_some()) =>
                {
                    outputs.insert(dep.as_str().to_owned(), Json::Array(Vec::new()));
                }
                OutputValue::Missing | OutputValue::Unreadable => {}
            }
        }
        let item = match (copy_index(task_id), &task.map) {
            (Some(i), Some(map)) => {
                let key = (run_id.to_owned(), task_id_base(task_id));
                if !self.map_lists.contains_key(&key) {
                    // Mapping over a mapped task reads the list of its
                    // copies' outputs (ADR-018), like any other upstream.
                    let list = match effective_output(store, run_id, map.over.as_str())? {
                        OutputValue::Value(value) => value.at_path(&map.path).cloned(),
                        OutputValue::Missing | OutputValue::Unreadable => None,
                    }
                    .unwrap_or(Json::Null);
                    self.map_lists.insert(key.clone(), list);
                }
                let element = match self.map_lists.get(&key) {
                    Some(Json::Array(items)) => usize::try_from(i)
                        .ok()
                        .and_then(|i| items.get(i))
                        .cloned()
                        .unwrap_or(Json::Null),
                    _ => Json::Null,
                };
                Some((i, element))
            }
            _ => None,
        };
        Ok(Values {
            params,
            run,
            deps: task
                .depends_on
                .iter()
                .map(|d| d.as_str().to_owned())
                .collect(),
            outputs,
            item,
        })
    }

    /// The process for a task without placeholders, and the texts its
    /// secret references resolved to.
    fn plain_process_spec(
        &self,
        task: &TaskSpec,
        variables: &BTreeMap<String, Option<String>>,
    ) -> std::result::Result<(ProcessSpec, Vec<String>), String> {
        struct NoValues;
        impl Lookup for NoValues {
            fn param(&self, _: &str) -> Option<String> {
                None
            }
            fn run(&self, _: &str) -> Option<String> {
                None
            }
            fn output(&self, _: &str, _: &str) -> std::result::Result<Option<String>, String> {
                Ok(None)
            }
        }
        // Rendering text without placeholders returns it unchanged.
        self.process_spec_with(task, &NoValues, variables)
    }

    /// The process to start for `task`, or why it cannot be started. The
    /// message names variables, never their values.
    fn process_spec(
        &self,
        task: &TaskSpec,
        values: &Values,
        variables: &BTreeMap<String, Option<String>>,
    ) -> std::result::Result<(ProcessSpec, Vec<String>), String> {
        self.process_spec_with(task, values, variables)
    }

    /// The values of the stored variables (RF-116 part 3) that `task`'s
    /// `{variable: NAME}` references name; `None` for a name that is not
    /// set. A store failure is an error of the step, not of the attempt.
    /// Each name that resolved to a value is recorded as used at `now`
    /// (RF-116 part 4); that write is best effort — a store that refuses it
    /// still starts the task with the value it read.
    fn variables(
        &self,
        store: &Store,
        task: &TaskSpec,
        now: UnixMillis,
    ) -> Result<BTreeMap<String, Option<String>>> {
        let mut out = BTreeMap::new();
        for value in task.env.values() {
            if let EnvValue::Variable(name) = value
                && !out.contains_key(name)
            {
                let value = store.variable(name)?.map(|v| v.value);
                if value.is_some() {
                    let _ = store.record_variable_use(name, now);
                }
                out.insert(name.clone(), value);
            }
        }
        Ok(out)
    }

    /// Resolve one `{secret: ...}` task variable (RF-116 part 2) and collect
    /// the texts to redact. Errors name the task variable and the reference,
    /// never a value.
    fn resolve_secret(
        &self,
        variable: &str,
        reference: &SecretRef,
        redact: &mut Vec<String>,
    ) -> std::result::Result<String, String> {
        let resolved = self
            .config
            .secrets
            .resolve(reference, self.config.env_lookup)
            .map_err(|why| {
                let reference = match &reference.field {
                    Some(field) => format!("{}:{}#{field}", reference.provider, reference.name),
                    None => format!("{}:{}", reference.provider, reference.name),
                };
                format!(
                    "task variable {variable} could not resolve secret {reference}: {why}; \
                     the task was not started"
                )
            })?;
        redact.extend(resolved.redact);
        Ok(resolved.value)
    }

    fn process_spec_with(
        &self,
        task: &TaskSpec,
        values: &dyn Lookup,
        variables: &BTreeMap<String, Option<String>>,
    ) -> std::result::Result<(ProcessSpec, Vec<String>), String> {
        let argv = task
            .command
            .iter()
            .map(|a| render(a, values))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let mut spec = ProcessSpec::new(argv);
        spec.timeout = task.timeout_seconds.map(Duration::from_secs);
        let mut secret_texts = Vec::new();
        for (name, value) in &task.env {
            let resolved = match value {
                EnvValue::Literal(v) => render(v, values)?,
                EnvValue::FromEnv(source) if source == "RUSTFLOW_DATABASE_URL" => {
                    return Err(format!(
                        "task variable {name} asks for RUSTFLOW_DATABASE_URL, the store's \
                         address, which is never passed to tasks; the task was not started"
                    ));
                }
                EnvValue::FromEnv(source) => (self.config.env_lookup)(source).ok_or_else(|| {
                    format!(
                        "environment variable {source} (for task variable {name}) is not set \
                         in the runner's environment; the task was not started"
                    )
                })?,
                EnvValue::Secret(reference) => {
                    self.resolve_secret(name, reference, &mut secret_texts)?
                }
                EnvValue::Variable(var) => {
                    match variables.get(var.as_str()).and_then(Option::as_ref) {
                        Some(value) => value.clone(),
                        None => {
                            return Err(format!(
                                "task variable {name} refers to variable `{var}`, which is not set; \
                             the task was not started"
                            ));
                        }
                    }
                }
                // A Kubernetes Secret is named in the pod spec, not passed
                // as a value (RF-120, ADR-019): the worker never holds it.
                // containerize adds the reference once the backend is known.
                EnvValue::K8sSecret(_) => {
                    if task.container.is_none() {
                        return Err(format!(
                            "task variable {name} refers to a Kubernetes Secret, which only \
                             `runtime: container` tasks on the Kubernetes backend can use; the \
                             task was not started"
                        ));
                    }
                    continue;
                }
            };
            spec.env.insert(name.clone(), resolved);
        }
        Ok((spec, secret_texts))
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
        if let Some(dir) = &self.outputs_dir {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}
