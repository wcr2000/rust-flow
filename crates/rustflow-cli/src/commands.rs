//! What each command does.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use nix::sys::signal::{SigSet, Signal};
use rustflow_api::{ApiState, Server, Token, check_bind, run_export_json};
use rustflow_core::{Clock, RunState, SystemClock, UnixMillis};
use rustflow_dag::{is_hook_task_id, load_pipeline, plan};
use rustflow_scheduler::{
    BackfillRequest, ContainerConfig, ParamInput, Runner, RunnerConfig, SchedulerError,
    SecretConfig, StepReport, backfill_schedule, create_manual_run_with_params,
    evaluate_datasets_in, evaluate_schedules, register_dataset_trigger, register_schedule, tick,
};
use rustflow_storage::{
    AttemptRecord, HistoryReport, PruneReport, Scope, Store, StoreError, TokenLimits,
};

use crate::args::{
    ContainerArgs, DatasetAction, Execution, TokenAction, VariableAction, resolve_state_dir,
};
use crate::log::{notice, say};

/// Exit code: the operation ran but did not succeed.
pub(crate) const FAILED: u8 = 1;
/// Exit code: usage error or refused configuration.
pub(crate) const USAGE: u8 = 2;

/// A command's failure: an exit code and a message for standard error.
pub(crate) struct Failure {
    pub(crate) code: u8,
    pub(crate) message: String,
}

pub(crate) type Outcome = Result<ExitCode, Failure>;

fn failed(message: impl Into<String>) -> Failure {
    Failure {
        code: FAILED,
        message: message.into(),
    }
}

fn config(message: impl Into<String>) -> Failure {
    Failure {
        code: USAGE,
        message: message.into(),
    }
}

/// How often `run` steps.
const RUN_STEP: Duration = Duration::from_millis(50);
/// Failed steps in a row after which `run` gives up (about 30 s).
const MAX_STEP_FAILURES: u32 = 600;
/// How often `serve` steps.
const SERVE_STEP: Duration = Duration::from_millis(200);
/// How often `serve --log-retention-days` prunes after the first time.
const PRUNE_EVERY: Duration = Duration::from_secs(3600);
/// The scheduler role's lease (RF-130): held this long without renewal,
/// renewed this often by the leader, tried this often by a standby.
const LEADER_TTL: Duration = Duration::from_secs(15);
const LEADER_RENEW: Duration = Duration::from_secs(5);
const STANDBY_POLL: Duration = Duration::from_secs(2);
/// A leader stops acting this long before its lease could run out.
const LEADER_MARGIN: Duration = Duration::from_secs(3);
/// Attempts whose output one retention batch replaces.
const LOG_BATCH: u32 = 500;
const SCHEDULER_ROLE: &str = "scheduler";
/// Milliseconds in a day.
const DAY_MS: i64 = 86_400_000;
/// The launcher for task processes: this binary with [`crate::EXEC_TASK`].
fn launcher() -> Vec<std::ffi::OsString> {
    match std::env::current_exe() {
        Ok(exe) => vec![exe.into_os_string(), crate::EXEC_TASK.into()],
        Err(e) => {
            notice!(
                "warning: cannot locate the rustflow binary ({e}); tasks start with \
                 SIGINT and SIGTERM blocked and are stopped only by SIGKILL"
            );
            Vec::new()
        }
    }
}

/// Name of the database in the state directory.
const DB_FILE: &str = "rustflow.db";
/// Name of the generated token file in the state directory.
const TOKEN_FILE: &str = "api-token";

fn now() -> UnixMillis {
    SystemClock.now()
}

fn default_parallel() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .clamp(1, 16)
}

fn plural(n: usize, word: &str) -> String {
    if n == 1 {
        format!("{n} {word}")
    } else {
        format!("{n} {word}s")
    }
}

// ---- state ----

fn state_dir(flag: Option<PathBuf>) -> PathBuf {
    let env = std::env::var("RUSTFLOW_HOME").ok();
    resolve_state_dir(flag, env.as_deref())
}

/// The PostgreSQL store's address from `$RUSTFLOW_DATABASE_URL`, if set
/// (RF-101). It is read from the environment, not a flag, so its password
/// is not visible in the process list.
fn database_url() -> Option<String> {
    std::env::var("RUSTFLOW_DATABASE_URL")
        .ok()
        .filter(|u| !u.trim().is_empty())
}

/// Open the PostgreSQL store. The message never repeats the address,
/// which may hold a password.
fn open_postgres_store(url: &str, actor: &str) -> Result<Store, Failure> {
    let mut store = Store::open_postgres(url).map_err(|e| {
        failed(format!(
            "cannot open the PostgreSQL store from RUSTFLOW_DATABASE_URL: {e}"
        ))
    })?;
    store.set_actor(actor);
    Ok(store)
}

/// Create the state directory (mode 0700) if missing and open the store:
/// PostgreSQL if `$RUSTFLOW_DATABASE_URL` is set, else the directory's
/// SQLite file.
fn open_store(flag: Option<PathBuf>, actor: &str) -> Result<(PathBuf, Store), Failure> {
    let dir = state_dir(flag);
    if !dir.exists() {
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&dir)
            .map_err(|e| {
                failed(format!(
                    "cannot create state directory {}: {e}",
                    dir.display()
                ))
            })?;
    }
    if let Some(url) = database_url() {
        return Ok((dir, open_postgres_store(&url, actor)?));
    }
    let db = dir.join(DB_FILE);
    let mut store = Store::open(&db)
        .map_err(|e| failed(format!("cannot open the store {}: {e}", db.display())))?;
    store.set_actor(actor);
    Ok((dir, store))
}

/// Open the store of an existing state directory without creating one.
fn open_existing_store(flag: Option<PathBuf>) -> Result<Store, Failure> {
    if let Some(url) = database_url() {
        return open_postgres_store(&url, "cli");
    }
    let dir = state_dir(flag);
    let db = dir.join(DB_FILE);
    if !db.exists() {
        return Err(failed(format!("no RustFlow store at {}", db.display())));
    }
    let mut store = Store::open(&db)
        .map_err(|e| failed(format!("cannot open the store {}: {e}", db.display())))?;
    store.set_actor("cli");
    Ok(store)
}

// ---- signals ----

/// Block SIGINT and SIGTERM in this thread (and so in every thread started
/// after it) and start a thread that waits for either and sets the returned
/// flag. Must be called before any other thread is started. Child processes
/// start with the default mask, so tasks still receive signals normally.
fn shutdown_on_signal() -> Result<Arc<AtomicBool>, Failure> {
    let mut set = SigSet::empty();
    set.add(Signal::SIGINT);
    set.add(Signal::SIGTERM);
    set.thread_block()
        .map_err(|e| failed(format!("cannot set up signal handling: {e}")))?;
    let flag = Arc::new(AtomicBool::new(false));
    let raised = Arc::clone(&flag);
    std::thread::Builder::new()
        .name("rustflow-signals".to_owned())
        .spawn(move || {
            // The first signal asks for an orderly stop; a second one,
            // while stopping takes too long, exits at once (128 + signal).
            loop {
                if let Ok(sig) = set.wait()
                    && raised.swap(true, Ordering::SeqCst)
                {
                    notice!("second signal: exiting without waiting for tasks");
                    std::process::exit(128 + sig as i32);
                }
            }
        })
        .map_err(|e| failed(format!("cannot start the signal thread: {e}")))?;
    Ok(flag)
}

/// Sleep for up to `total`, waking as soon as `stop` is set. A stop signal
/// should end the process at once, not after the current step interval.
fn sleep_unless_stopped(stop: &AtomicBool, total: Duration) {
    const SLICE: Duration = Duration::from_millis(10);
    let deadline = std::time::Instant::now() + total;
    while !stop.load(Ordering::SeqCst) {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        if left.is_zero() {
            break;
        }
        std::thread::sleep(SLICE.min(left));
    }
}

// ---- container tasks (RF-120) ----

/// Variables of this process that the container tools need, passed to
/// them (task processes otherwise start with a clean environment).
const CONTAINER_CLI_ENV: &[&str] = &[
    "PATH",
    "HOME",
    "USER",
    "XDG_RUNTIME_DIR",
    "DOCKER_HOST",
    "DOCKER_CONFIG",
    "DOCKER_CONTEXT",
    "DOCKER_CERT_PATH",
    "DOCKER_TLS_VERIFY",
    "CONTAINER_HOST",
    "CONTAINERS_CONF",
    "KUBECONFIG",
    "KUBERNETES_SERVICE_HOST",
    "KUBERNETES_SERVICE_PORT",
    "HTTPS_PROXY",
    "HTTP_PROXY",
    "NO_PROXY",
    "https_proxy",
    "http_proxy",
    "no_proxy",
];

/// Secret provider settings for the process that runs tasks (RF-116): read
/// from `RUSTFLOW_SECRETS_DIR` and `RUSTFLOW_SECRET_COMMAND`. A set but
/// invalid value refuses to start the process.
fn secret_config() -> Result<SecretConfig, Failure> {
    SecretConfig::from_env().map_err(|e| config(format!("{e}; refusing to start")))
}

fn container_config(args: Option<&ContainerArgs>) -> Option<ContainerConfig> {
    let args = args?;
    let exe = match std::env::current_exe() {
        Ok(e) => e,
        Err(e) => {
            notice!("warning: cannot locate the rustflow binary ({e}); container tasks will fail");
            return None;
        }
    };
    Some(ContainerConfig {
        program: vec![exe.display().to_string(), crate::CONTAINER_RUN.to_owned()],
        backend: args.backend.as_str().to_owned(),
        cli: args
            .cli
            .clone()
            .unwrap_or_else(|| args.backend.default_cli().to_owned()),
        cli_env: CONTAINER_CLI_ENV
            .iter()
            .filter_map(|k| std::env::var(k).ok().map(|v| ((*k).to_owned(), v)))
            .collect(),
        namespace: args
            .namespace
            .clone()
            .unwrap_or_else(|| "default".to_owned()),
    })
}

// ---- standing workers (RF-113) ----

/// Stop starting tasks and let running ones finish for up to `seconds`,
/// stepping the runner so their output and results are recorded.
fn drain(runner: &mut Runner, store: &mut Store, seconds: u32) {
    runner.drain();
    if seconds == 0 || runner.active() == 0 {
        return;
    }
    notice!(
        "draining: waiting up to {seconds}s for {}",
        plural(runner.active(), "running task")
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(u64::from(seconds));
    while runner.active() > 0 && std::time::Instant::now() < deadline {
        if let Err(e) = runner.step(store, now()) {
            notice!("step failed, retrying: {e}");
        }
        std::thread::sleep(SERVE_STEP);
    }
    if runner.active() == 0 {
        notice!("drained");
    }
}

/// `workers` (RF-113, ADR-016): the standing workers registered in the
/// store, one line each, with `bundle L` when the worker was started with
/// `--bundle` (ADR-021) and marked `stale` when nothing has been heard from
/// it for more than `WORKER_STALE_AFTER_MS`. Then one `warning:` line per
/// pool and bundle that ready tasks need and no live worker serves
/// (ADR-024).
pub(crate) fn workers(state_flag: Option<PathBuf>) -> Outcome {
    let store = open_existing_store(state_flag)?;
    let workers = store
        .workers()
        .map_err(|e| failed(format!("reading the store: {e}")))?;
    let t = now();
    if workers.is_empty() {
        say!("no workers registered");
    } else {
        for w in workers {
            let pools = if w.pools.is_empty() {
                "every pool".to_owned()
            } else {
                format!("pools {}", w.pools.join(","))
            };
            let bundle = match &w.bundle {
                Some(b) => format!(" bundle {b}"),
                None => String::new(),
            };
            say!(
                "{} {pools}{bundle} slots={} started={} last_seen={}{}",
                w.worker_id,
                w.slots,
                w.started_at.to_rfc3339(),
                w.last_seen_at.to_rfc3339(),
                if w.is_stale(t) { " stale" } else { "" }
            );
        }
    }
    let unserved = rustflow_scheduler::unserved_requirements(&store, t)
        .map_err(|e| failed(format!("reading the store: {e}")))?;
    for u in unserved {
        let bundle = match &u.bundle {
            Some(b) => format!(" bundle {b}"),
            None => String::new(),
        };
        say!(
            "warning: {} {} pool {}{bundle}, no live worker serves it",
            plural(u.ready_tasks, "ready task"),
            if u.ready_tasks == 1 { "needs" } else { "need" },
            u.pool
        );
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) fn worker(
    parallel: Option<usize>,
    pools: Vec<String>,
    bundle: Option<String>,
    drain_seconds: u32,
    container: Option<ContainerArgs>,
    state_flag: Option<PathBuf>,
) -> Outcome {
    crate::log::configure().map_err(config)?;
    let secrets = secret_config()?;
    let stop = shutdown_on_signal()?;
    // `serve` creates the store; a worker started at the same time waits.
    // (A PostgreSQL store is created by whichever opens it first.)
    let db = state_dir(state_flag.clone()).join(DB_FILE);
    let mut said = false;
    while database_url().is_none() && !db.exists() {
        if stop.load(Ordering::SeqCst) {
            return Ok(ExitCode::SUCCESS);
        }
        if !said {
            notice!(
                "waiting for the store at {} (start `rustflow serve`)",
                db.display()
            );
            said = true;
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    let mut store = open_existing_store(state_flag)?;
    let id = format!(
        "worker-{}-{}",
        std::process::id(),
        rustflow_core::random_hex(4)
    );
    store.set_actor(&id);
    let mut runner = Runner::new(RunnerConfig {
        worker_id: id.clone(),
        parallel: parallel.unwrap_or_else(default_parallel),
        launcher: launcher(),
        pools: pools.clone(),
        bundle: bundle.clone(),
        tick: false,
        container: container_config(container.as_ref()),
        secrets,
        ..RunnerConfig::default()
    });
    let pools = if pools.is_empty() {
        "every pool".to_owned()
    } else {
        format!("pools {}", pools.join(", "))
    };
    let bundle_text = match &bundle {
        Some(b) => format!("bundle {b}, "),
        None => String::new(),
    };
    say!("worker {id} ready ({bundle_text}{pools})");
    let _ = io::stdout().flush();
    while !stop.load(Ordering::SeqCst) {
        if let Err(e) = runner.step(&mut store, now()) {
            notice!("step failed, retrying: {e}");
        }
        std::thread::sleep(SERVE_STEP);
    }
    notice!("stopping worker {id}");
    drain(&mut runner, &mut store, drain_seconds);
    match runner.shutdown(&mut store, now()) {
        Ok(0) => {}
        Ok(n) => notice!("stopped {}", plural(n, "task")),
        Err(e) => notice!("recording stopped tasks failed, retrying: {e}"),
    }
    if flush_results(&mut runner, &mut store) {
        Ok(ExitCode::SUCCESS)
    } else {
        Err(failed(format!(
            "{} could not be recorded; their leases expire and serve recovers them",
            plural(runner.active(), "result")
        )))
    }
}

/// Keep writing results that could not be written yet, for up to ten
/// seconds (the store may be busy while other processes stop too). Returns
/// whether everything was written.
fn flush_results(runner: &mut Runner, store: &mut Store) -> bool {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while runner.active() > 0 {
        if runner.flush(store, now()).is_ok() && runner.active() == 0 {
            break;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(SERVE_STEP);
    }
    true
}

// ---- validate ----

/// Read, load and plan a pipeline file. `Err` is the message to print.
fn load_file(path: &Path) -> Result<(String, rustflow_dag::PipelineSpec), String> {
    let text =
        fs::read_to_string(path).map_err(|e| format!("{}: cannot read: {e}", path.display()))?;
    let spec = load_pipeline(&text).map_err(|d| format!("{}: {d}", path.display()))?;
    plan(&spec).map_err(|d| format!("{}: {d}", path.display()))?;
    Ok((text, spec))
}

pub(crate) fn validate(files: &[PathBuf]) -> Outcome {
    let mut all_ok = true;
    for f in files {
        match load_file(f) {
            Ok((_, spec)) => say!(
                "ok: {}: {} ({})",
                f.display(),
                spec.name,
                plural(spec.tasks.len(), "task")
            ),
            Err(msg) => {
                all_ok = false;
                notice!("{msg}");
            }
        }
    }
    Ok(if all_ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(FAILED)
    })
}

// ---- run ----

fn print_step(report: &StepReport) {
    for s in &report.started {
        say!("{} running (attempt {})", s.task_id, s.number);
    }
    for f in &report.finished {
        if let Some(state) = f.task_state {
            say!("{} {}", f.task_id, state.as_str());
        }
    }
}

pub(crate) fn run(
    file: &Path,
    params: &[(String, String)],
    key: Option<&str>,
    parallel: Option<usize>,
    container: Option<&ContainerArgs>,
    state_flag: Option<PathBuf>,
) -> Outcome {
    let secrets = secret_config()?;
    let (text, _) = load_file(file).map_err(failed)?;
    if key.is_some_and(|k| !rustflow_scheduler::valid_token(k)) {
        return Err(config("--key must be 1-128 characters of [A-Za-z0-9._:-]"));
    }
    let stop = shutdown_on_signal()?;
    let (_, mut store) = open_store(state_flag, "cli")?;
    let created =
        create_manual_run_with_params(&mut store, &text, key, ParamInput::Text(params), now())
            .map_err(|e| match e {
                SchedulerError::InvalidToken(_) => {
                    config("--key must be 1-128 characters of [A-Za-z0-9._:-]")
                }
                SchedulerError::InvalidParams(why) => config(format!("--param: {why}")),
                e => failed(format!("cannot create the run: {e}")),
            })?;
    let run_id = created.run_id().to_owned();
    say!("run {run_id}");
    let mut runner = Runner::new(RunnerConfig {
        worker_id: format!("cli-{}", std::process::id()),
        parallel: parallel.unwrap_or_else(default_parallel),
        only_run: Some(run_id.clone()),
        launcher: launcher(),
        container: container_config(container),
        secrets,
        ..RunnerConfig::default()
    });
    let mut interrupted = false;
    let mut failures = 0u32;
    let mut waiting_said: Option<String> = None;
    loop {
        if stop.load(Ordering::SeqCst) {
            interrupted = true;
            let stopped = runner
                .shutdown(&mut store, now())
                .map_err(|e| failed(format!("stopping tasks: {e}")))?;
            notice!("interrupted; stopped {}", plural(stopped, "task"));
            // A run that never started (RF-115) would otherwise wait in the
            // queue and hold up later runs of the pipeline: cancel it.
            if store
                .run(&run_id)
                .ok()
                .flatten()
                .is_some_and(|r| r.state == RunState::Queued)
            {
                store
                    .request_cancel(&run_id, now())
                    .map_err(|e| failed(format!("canceling the queued run: {e}")))?;
                notice!("run {run_id} had not started; canceled it");
            }
            tick(&mut store, now()).map_err(|e| failed(format!("recording the stop: {e}")))?;
            break;
        }
        match runner.step(&mut store, now()) {
            Ok(report) => {
                failures = 0;
                print_step(&report);
                if let Some((_, reason)) = report.tick.waiting.iter().find(|(id, _)| *id == run_id)
                {
                    let text = reason.to_string();
                    if waiting_said.as_deref() != Some(text.as_str()) {
                        notice!("run {run_id} is waiting to start: {text}");
                        waiting_said = Some(text);
                    }
                }
            }
            Err(e) => {
                failures += 1;
                notice!("step failed, retrying: {e}");
                if failures >= MAX_STEP_FAILURES {
                    let _ = runner.shutdown(&mut store, now());
                    return Err(failed(format!(
                        "giving up after {failures} failed steps in a row: {e}"
                    )));
                }
            }
        }
        // A failed read counts like a failed step, so the same limit applies
        // and running tasks are stopped before giving up.
        let state = match store.run(&run_id) {
            Ok(state) => state.map(|r| r.state),
            Err(e) => {
                failures += 1;
                notice!("reading run {run_id} failed, retrying: {e}");
                if failures >= MAX_STEP_FAILURES {
                    let _ = runner.shutdown(&mut store, now());
                    return Err(failed(format!(
                        "giving up after {failures} failed steps in a row: {e}"
                    )));
                }
                std::thread::sleep(RUN_STEP);
                continue;
            }
        };
        match state {
            Some(s) if s.is_terminal() || s == RunState::NeedsReview => {
                if runner.active() == 0 {
                    break;
                }
            }
            Some(_) => {}
            None => {
                let _ = runner.shutdown(&mut store, now());
                return Err(failed(format!("run {run_id} disappeared")));
            }
        }
        std::thread::sleep(RUN_STEP);
    }
    let run = store
        .run(&run_id)
        .map_err(|e| failed(format!("reading run {run_id}: {e}")))?
        .ok_or_else(|| failed(format!("run {run_id} disappeared")))?;
    say!("run {run_id} {}", run.state.as_str());
    Ok(if run.state == RunState::Succeeded && !interrupted {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(FAILED)
    })
}

// ---- status, cancel, logs ----

pub(crate) fn status(
    run_id: Option<&str>,
    workflow: Option<&str>,
    limit: Option<u32>,
    state_flag: Option<PathBuf>,
) -> Outcome {
    let store = open_existing_store(state_flag)?;
    let err = |e: rustflow_storage::StoreError| failed(format!("reading the store: {e}"));
    let mut out = io::stdout().lock();
    if let Some(id) = run_id {
        let run = store
            .run(id)
            .map_err(err)?
            .ok_or_else(|| failed(format!("run {id} not found")))?;
        let timed_out = store.timed_out(id).map_err(err)?;
        let _ = writeln!(
            out,
            "run {} {} {}{} key={} created={}",
            run.run_id,
            run.workflow,
            run.state.as_str(),
            if timed_out {
                " (timed out)"
            } else if run.cancel_requested {
                " (cancel requested)"
            } else {
                ""
            },
            run.run_key,
            run.created_at.to_rfc3339()
        );
        for e in store.run_dataset_events(id).map_err(err)? {
            let _ = writeln!(
                out,
                "  dataset event {} {} {}",
                e.event_id,
                e.dataset,
                e.at.to_rfc3339()
            );
        }
        // Hook rows are printed apart from the tasks (RF-112, ADR-032).
        let (hooks, tasks): (Vec<_>, Vec<_>) = store
            .tasks(id)
            .map_err(err)?
            .into_iter()
            .partition(|t| is_hook_task_id(&t.task_id));
        for t in tasks {
            let _ = writeln!(
                out,
                "  {} {} attempts {}/{}",
                t.task_id,
                t.state.as_str(),
                t.attempts,
                t.max_attempts
            );
        }
        for h in hooks {
            let _ = writeln!(
                out,
                "  hook {} {} attempts {}/{}",
                h.task_id,
                h.state.as_str(),
                h.attempts,
                h.max_attempts
            );
        }
    } else {
        let runs = store.runs(workflow, limit.unwrap_or(20)).map_err(err)?;
        for r in runs {
            let _ = writeln!(
                out,
                "{} {} {} {}",
                r.run_id,
                r.workflow,
                r.state.as_str(),
                r.created_at.to_rfc3339()
            );
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// `db status` and `db upgrade` (RF-132).
pub(crate) fn db(upgrade: bool, state_flag: Option<PathBuf>) -> Outcome {
    let latest = i64::from(rustflow_storage::LATEST_SCHEMA_VERSION);
    let url = database_url();
    let file = state_dir(state_flag.clone()).join(DB_FILE);
    let place = if url.is_some() {
        "PostgreSQL (RUSTFLOW_DATABASE_URL)".to_owned()
    } else {
        file.display().to_string()
    };
    // Read only: nothing is migrated, created or changed.
    let reader = match &url {
        Some(u) => Some(Store::open_postgres_read_only(u).map_err(|e| {
            failed(format!(
                "cannot read the PostgreSQL store from RUSTFLOW_DATABASE_URL: {e}"
            ))
        })?),
        None => Store::open_read_only(&file)
            .map_err(|e| failed(format!("cannot read the store {place}: {e}")))?,
    };
    let version = match &reader {
        Some(r) => r
            .raw_schema_version()
            .map_err(|e| failed(format!("cannot read the store {place}: {e}")))?,
        None => 0,
    };
    // Version 0: no RustFlow tables yet (no file, an empty file, or an
    // empty PostgreSQL schema).
    let before = Some(version).filter(|v| *v != 0);
    if upgrade {
        drop(reader);
        if let Some(v) = before.filter(|v| *v > latest) {
            return Err(failed(format!(
                "the store at {place} is at schema version {v}, newer than this build ({latest}); upgrade RustFlow"
            )));
        }
        let (_, store) = open_store(state_flag, "cli")?;
        let after = store
            .schema_version()
            .map_err(|e| failed(format!("reading the store: {e}")))?;
        match before {
            Some(v) if v == i64::from(after) => {
                say!("store: {place}\nschema: already at version {after}");
            }
            Some(v) => say!("store: {place}\nschema: now at version {after} (was {v})"),
            None => say!("store: {place}\nschema: now at version {after} (was empty)"),
        }
        return Ok(ExitCode::SUCCESS);
    }
    let (Some(version), Some(reader)) = (before, reader) else {
        say!(
            "store: {place} (not created yet)\nschema: none; `rustflow db upgrade` or `rustflow serve` creates it"
        );
        return Ok(ExitCode::SUCCESS);
    };
    say!("store: {place}");
    if version > latest {
        say!("schema: version {version}, newer than this build ({latest}); upgrade RustFlow");
        return Ok(ExitCode::from(1));
    }
    if version < latest {
        say!(
            "schema: version {version}, this build uses {latest}; run `rustflow db upgrade` (serve and worker also upgrade it when they start)"
        );
        return Ok(ExitCode::SUCCESS);
    }
    say!("schema: version {version} (up to date)");
    match reader.leadership(SCHEDULER_ROLE) {
        Ok(Some(l)) if l.expires_at > now() => say!(
            "scheduler: {} leads (lease until {})",
            l.holder,
            l.expires_at.to_rfc3339()
        ),
        Ok(_) => say!("scheduler: no serve holds the lease"),
        Err(e) => notice!("cannot read the scheduler lease: {e}"),
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) fn cancel(run_id: &str, state_flag: Option<PathBuf>) -> Outcome {
    let mut store = open_existing_store(state_flag)?;
    if store
        .run(run_id)
        .map_err(|e| failed(format!("reading the store: {e}")))?
        .is_none()
    {
        return Err(failed(format!("run {run_id} not found")));
    }
    let changed = store
        .request_cancel(run_id, now())
        .map_err(|e| failed(format!("cannot cancel run {run_id}: {e}")))?;
    if changed {
        say!("cancel requested for run {run_id}");
        Ok(ExitCode::SUCCESS)
    } else {
        Err(failed(format!("run {run_id} has already finished")))
    }
}

pub(crate) fn logs(
    run_id: &str,
    task: Option<&str>,
    attempt: Option<u32>,
    state_flag: Option<PathBuf>,
) -> Outcome {
    let store = open_existing_store(state_flag)?;
    let err = |e: rustflow_storage::StoreError| failed(format!("reading the store: {e}"));
    if store.run(run_id).map_err(err)?.is_none() {
        return Err(failed(format!("run {run_id} not found")));
    }
    let attempts = store.attempts(run_id).map_err(err)?;
    // The attempts to print: the latest of each task, or the one asked for.
    let mut chosen: Vec<&AttemptRecord> = Vec::new();
    if let Some(task) = task {
        if store.task(run_id, task).map_err(err)?.is_none() {
            return Err(failed(format!("task {task} not found in run {run_id}")));
        }
        let of_task = attempts.iter().filter(|a| a.task_id == task);
        match attempt {
            Some(n) => chosen.push(
                of_task
                    .clone()
                    .find(|a| a.number == n)
                    .ok_or_else(|| failed(format!("task {task} has no attempt {n}")))?,
            ),
            None => chosen.push(
                of_task
                    .max_by_key(|a| a.number)
                    .ok_or_else(|| failed(format!("task {task} has no attempts yet")))?,
            ),
        }
    } else {
        let mut latest: BTreeMap<&str, &AttemptRecord> = BTreeMap::new();
        for a in &attempts {
            let slot = latest.entry(a.task_id.as_str()).or_insert(a);
            if a.number > slot.number {
                *slot = a;
            }
        }
        chosen.extend(latest.into_values());
        chosen.sort_by_key(|a| a.attempt_id);
    }
    let mut out = io::stdout().lock();
    for a in chosen {
        let _ = writeln!(out, "== {} attempt {} ==", a.task_id, a.number);
        let mut after = None;
        loop {
            let page = store.logs(a.attempt_id, after, 1000).map_err(err)?;
            for c in &page {
                let _ = out.write_all(&c.data);
            }
            match page.last() {
                Some(last) if page.len() == 1000 => after = Some(last.seq),
                _ => break,
            }
        }
    }
    let _ = out.flush();
    Ok(ExitCode::SUCCESS)
}

// ---- retention and export (RF-008) ----

/// Remove the output of runs that ended more than `days` days before `now`.
fn prune(store: &mut Store, days: u32, now: UnixMillis) -> Result<PruneReport, StoreError> {
    store.prune_logs(cutoff(days, now), now)
}

fn prune_line(r: PruneReport) -> String {
    format!(
        "removed output of {} attempts ({} chunks)",
        r.attempts, r.chunks
    )
}

/// `variable list|set NAME VALUE|delete NAME` (RF-116 part 3): the stored
/// non-secret variables pipelines read with `{variable: NAME}` at task start.
pub(crate) fn variable(action: &VariableAction, state_flag: Option<PathBuf>) -> Outcome {
    match action {
        VariableAction::List => {
            let store = open_existing_store(state_flag)?;
            let vars = store
                .variables()
                .map_err(|e| failed(format!("reading the store: {e}")))?;
            for v in vars {
                let used = match v.last_used_at {
                    Some(at) => format!("last used {}", at.to_rfc3339()),
                    None => "never used".to_owned(),
                };
                say!(
                    "{}={} (updated {}, {})",
                    v.name,
                    v.value,
                    v.updated_at.to_rfc3339(),
                    used
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        VariableAction::Set { name, value } => {
            let (_, mut store) = open_store(state_flag, "cli")?;
            let v = store
                .set_variable(name, value, now())
                .map_err(|e| failed(format!("cannot set variable {name}: {e}")))?;
            say!(
                "variable {} set (updated {})",
                v.name,
                v.updated_at.to_rfc3339()
            );
            Ok(ExitCode::SUCCESS)
        }
        VariableAction::Delete { name } => {
            let (_, mut store) = open_store(state_flag, "cli")?;
            let removed = store
                .delete_variable(name, now())
                .map_err(|e| failed(format!("cannot delete variable {name}: {e}")))?;
            if removed {
                say!("variable {name} deleted");
                Ok(ExitCode::SUCCESS)
            } else {
                Err(failed(format!("variable {name} not found")))
            }
        }
    }
}

/// `dataset update NAME` (RF-121, ADR-017): record one dataset event with
/// no producing pipeline, run or task. The consumers are started by `serve`
/// on its next pass, never by this command.
pub(crate) fn dataset(action: &DatasetAction, state_flag: Option<PathBuf>) -> Outcome {
    match action {
        DatasetAction::Update { name } => {
            let (_, mut store) = open_store(state_flag, "cli")?;
            let event = store
                .record_external_dataset_event(name, now())
                .map_err(|e| failed(format!("cannot update dataset {name}: {e}")))?;
            say!(
                "dataset {} updated (event {})",
                event.dataset,
                event.event_id
            );
            Ok(ExitCode::SUCCESS)
        }
    }
}

/// Default number of token-management audit rows `rustflow token audit`
/// prints when `--limit` is not given.
const TOKEN_AUDIT_DEFAULT_LIMIT: u32 = 50;

/// Comma-joined scope names in the order the store returns them, already
/// sorted by name (RF-105 part 7, ADR-034).
fn scope_names(scopes: &[Scope]) -> String {
    scopes
        .iter()
        .map(|scope| scope.as_str())
        .collect::<Vec<_>>()
        .join(",")
}

/// ` scopes=A,B` for `token list`, printed only for a scoped token; an
/// unscoped token prints nothing (RF-105 part 7, ADR-034).
fn scopes_suffix(scopes: Option<&[Scope]>) -> String {
    match scopes {
        Some(list) if !list.is_empty() => format!(" scopes={}", scope_names(list)),
        _ => String::new(),
    }
}

/// Comma-joined project names in the order the store returns them, already
/// sorted by name (RF-105 part 8, ADR-035).
fn project_names(projects: &[String]) -> String {
    projects.join(",")
}

/// ` projects=A,B` for `token list`, printed only for a project-restricted
/// token after any scopes segment; an unrestricted token prints nothing
/// (RF-105 part 8, ADR-035).
fn projects_suffix(projects: Option<&[String]>) -> String {
    match projects {
        Some(list) if !list.is_empty() => format!(" projects={}", project_names(list)),
        _ => String::new(),
    }
}

/// `token list|create NAME --role ROLE [--scope NAME]... [--expires-at
/// TIMESTAMP]|rotate NAME [--expires-at TIMESTAMP]|role NAME --role ROLE|revoke
/// NAME|audit [NAME]` (RF-105 parts 1-5, part 7 scopes): named API tokens with
/// roles, optional scopes and expiry, rotation, role changes and their audit
/// trail. Only the SHA-256 hash of a value is stored, so `create` and `rotate`
/// print the value once and `list` and `audit` never show it.
pub(crate) fn token(action: &TokenAction, state_flag: Option<PathBuf>) -> Outcome {
    match action {
        TokenAction::List => {
            let store = open_existing_store(state_flag)?;
            let tokens = store
                .tokens()
                .map_err(|e| failed(format!("reading the store: {e}")))?;
            for t in tokens {
                let expires = t
                    .expires_at
                    .map_or_else(|| "no".to_owned(), |at| at.to_rfc3339());
                let scopes = scopes_suffix(t.scopes.as_deref());
                let projects = projects_suffix(t.projects.as_deref());
                match t.revoked_at {
                    Some(at) => say!(
                        "{} role={}{}{} created={} expires={} revoked={}",
                        t.name,
                        t.role.as_str(),
                        scopes,
                        projects,
                        t.created_at.to_rfc3339(),
                        expires,
                        at.to_rfc3339()
                    ),
                    None => say!(
                        "{} role={}{}{} created={} expires={} revoked=no",
                        t.name,
                        t.role.as_str(),
                        scopes,
                        projects,
                        t.created_at.to_rfc3339(),
                        expires
                    ),
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        TokenAction::Rotate { name, expires_at } => {
            let (_, mut store) = open_store(state_flag, "cli")?;
            let value =
                Token::generate().map_err(|e| failed(format!("cannot generate a token: {e}")))?;
            let Some(t) = store
                .rotate_token(name, value.expose(), *expires_at, now())
                .map_err(|e| failed(format!("cannot rotate token {name}: {e}")))?
            else {
                return Err(failed(format!("token {name} not found")));
            };
            match t.expires_at {
                Some(at) => say!(
                    "token {} rotated (role {}, expires {})",
                    t.name,
                    t.role.as_str(),
                    at.to_rfc3339()
                ),
                None => say!("token {} rotated (role {})", t.name, t.role.as_str()),
            }
            say!("{}", value.expose());
            Ok(ExitCode::SUCCESS)
        }
        TokenAction::Role { name, role } => {
            let (_, mut store) = open_store(state_flag, "cli")?;
            let Some(t) = store
                .set_token_role(name, *role, now())
                .map_err(|e| failed(format!("cannot change the role of token {name}: {e}")))?
            else {
                return Err(failed(format!("token {name} not found")));
            };
            say!("token {} role set to {}", t.name, t.role.as_str());
            Ok(ExitCode::SUCCESS)
        }
        TokenAction::Rename { name, new_name } => {
            let (_, mut store) = open_store(state_flag, "cli")?;
            let Some(t) = store
                .rename_token(name, new_name, now())
                .map_err(|e| failed(format!("cannot rename token {name}: {e}")))?
            else {
                return Err(failed(format!("token {name} not found")));
            };
            if name == new_name {
                say!("token {} unchanged", t.name);
            } else {
                say!("token {} renamed to {}", name, t.name);
            }
            Ok(ExitCode::SUCCESS)
        }
        TokenAction::Create {
            name,
            role,
            expires_at,
            scopes,
            projects,
        } => {
            let (_, mut store) = open_store(state_flag, "cli")?;
            let value =
                Token::generate().map_err(|e| failed(format!("cannot generate a token: {e}")))?;
            let limits = TokenLimits {
                scopes: scopes.as_deref(),
                projects: projects.as_deref(),
            };
            let t = store
                .create_token_with_limits(name, *role, value.expose(), *expires_at, limits, now())
                .map_err(|e| failed(format!("cannot create token {name}: {e}")))?;
            let chosen = match t.scopes.as_deref() {
                Some(list) if !list.is_empty() => format!(", scopes {}", scope_names(list)),
                _ => String::new(),
            };
            let reach = match t.projects.as_deref() {
                Some(list) if !list.is_empty() => {
                    format!(", projects {}", project_names(list))
                }
                _ => String::new(),
            };
            match t.expires_at {
                Some(at) => say!(
                    "token {} created (role {}{}{}, expires {})",
                    t.name,
                    t.role.as_str(),
                    chosen,
                    reach,
                    at.to_rfc3339()
                ),
                None => say!(
                    "token {} created (role {}{}{})",
                    t.name,
                    t.role.as_str(),
                    chosen,
                    reach
                ),
            }
            say!("{}", value.expose());
            Ok(ExitCode::SUCCESS)
        }
        TokenAction::Revoke { name } => {
            let (_, mut store) = open_store(state_flag, "cli")?;
            let revoked = store
                .revoke_token(name, now())
                .map_err(|e| failed(format!("cannot revoke token {name}: {e}")))?;
            match revoked {
                Some(t) => {
                    let at = t.revoked_at.unwrap_or(t.created_at);
                    say!("token {} revoked (revoked at {})", t.name, at.to_rfc3339());
                    Ok(ExitCode::SUCCESS)
                }
                None => Err(failed(format!("token {name} not found"))),
            }
        }
        TokenAction::Audit { name, limit } => {
            let store = open_existing_store(state_flag)?;
            let events = store
                .token_audit(name.as_deref(), limit.unwrap_or(TOKEN_AUDIT_DEFAULT_LIMIT))
                .map_err(|e| failed(format!("reading the store: {e}")))?;
            for e in events {
                let expires = e
                    .expires_at
                    .map_or_else(|| "no".to_owned(), |at| at.to_rfc3339());
                say!(
                    "{} {} {} role={} by={} expires={}",
                    e.at.to_rfc3339(),
                    e.action.as_str(),
                    e.name,
                    e.role.as_str(),
                    e.actor,
                    expires
                );
            }
            Ok(ExitCode::SUCCESS)
        }
    }
}

/// `serve` options that do not belong to [`crate::Command::Serve`].
#[derive(Debug, Clone, Default)]
pub(crate) struct ServeOptions {
    /// Retention (RF-008, RF-118).
    pub(crate) retention: Retention,
    /// How tasks are run (RF-113).
    pub(crate) execution: Execution,
}

/// `serve` retention options (RF-008, RF-118).
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Retention {
    /// `--log-retention-days`.
    pub(crate) log_days: Option<u32>,
    /// `--history-retention-days`.
    pub(crate) history_days: Option<u32>,
}

/// Runs deleted per call of [`Store::prune_history`]; each run is its own
/// short transaction, so this only bounds how long one call takes.
const HISTORY_BATCH: u32 = 200;

fn cutoff(days: u32, now: UnixMillis) -> UnixMillis {
    UnixMillis(now.0.saturating_sub(i64::from(days).saturating_mul(DAY_MS)))
}

fn add(total: &mut HistoryReport, r: HistoryReport) {
    total.runs += r.runs;
    total.task_instances += r.task_instances;
    total.hooks += r.hooks;
    total.attempts += r.attempts;
    total.events += r.events;
    total.outputs += r.outputs;
    total.log_chunks += r.log_chunks;
    total.dataset_events += r.dataset_events;
}

fn history_line(r: HistoryReport, dry_run: bool) -> String {
    format!(
        "{} {} runs, {} task instances, {} hook instances, {} attempts, {} events, {} outputs, {} output chunks, {} dataset events",
        if dry_run { "would delete" } else { "deleted" },
        r.runs,
        r.task_instances,
        r.hooks,
        r.attempts,
        r.events,
        r.outputs,
        r.log_chunks,
        r.dataset_events
    )
}

/// Delete (or, with `dry_run`, count) finished runs that ended more than
/// `days` days before `now`, in batches until none are left.
fn prune_history_all(
    store: &mut Store,
    days: u32,
    dry_run: bool,
    now: UnixMillis,
) -> Result<HistoryReport, StoreError> {
    let before = cutoff(days, now);
    if dry_run {
        let mut r = store.prune_history(before, true, u32::MAX)?;
        r.dataset_events = store.prune_dataset_events(before, true)?;
        return Ok(r);
    }
    let mut total = HistoryReport::default();
    loop {
        // Stop only on an empty batch: a batch can come back short when
        // another cleanup deleted some of its runs first.
        match store.prune_history(before, false, HISTORY_BATCH) {
            Ok(r) if r.runs == 0 => {
                total.dataset_events = store.prune_dataset_events(before, false)?;
                return Ok(total);
            }
            Ok(r) => add(&mut total, r),
            Err(e) => {
                if total.runs > 0 {
                    say!("{}", history_line(total, false));
                }
                return Err(e);
            }
        }
    }
}

pub(crate) fn prune_history(days: u32, dry_run: bool, state_flag: Option<PathBuf>) -> Outcome {
    let mut store = open_existing_store(state_flag)?;
    let report = prune_history_all(&mut store, days, dry_run, now())
        .map_err(|e| failed(format!("deleting old runs failed: {e}")))?;
    say!("{}", history_line(report, dry_run));
    Ok(ExitCode::SUCCESS)
}

pub(crate) fn prune_logs(days: u32, state_flag: Option<PathBuf>) -> Outcome {
    let mut store = open_existing_store(state_flag)?;
    let report = prune(&mut store, days, now())
        .map_err(|e| failed(format!("removing old output failed: {e}")))?;
    say!("{}", prune_line(report));
    Ok(ExitCode::SUCCESS)
}

pub(crate) fn backfill(
    workflow: &str,
    from: &str,
    to: &str,
    max_runs: Option<u32>,
    dry_run: bool,
    state_flag: Option<PathBuf>,
) -> Outcome {
    let mut store = open_existing_store(state_flag)?;
    let request = BackfillRequest {
        workflow: workflow.to_owned(),
        from: from.to_owned(),
        to: to.to_owned(),
        max_runs,
        dry_run,
    };
    let report = backfill_schedule(&mut store, &request, now())
        .map_err(|e| failed(format!("backfill of {workflow} failed: {e}")))?;
    for run in &report.created {
        match &run.run_id {
            Some(id) => say!(
                "created run {id} {} logical {}..{}",
                run.run_key,
                run.logical_start.to_rfc3339(),
                run.logical_end.to_rfc3339()
            ),
            None => say!(
                "would create run {} logical {}..{}",
                run.run_key,
                run.logical_start.to_rfc3339(),
                run.logical_end.to_rfc3339()
            ),
        }
    }
    let created = if report.dry_run {
        format!("would create {}", report.created.len())
    } else {
        format!("created {}", report.created.len())
    };
    let at_least = if report.truncated_at_least {
        " (at least)"
    } else {
        ""
    };
    say!(
        "backfill {} {}..{}: {created}, existing {}, skipped {}, truncated {}{at_least}",
        report.workflow,
        report.from.to_rfc3339(),
        report.to.to_rfc3339(),
        report.existing,
        report.skipped,
        report.truncated
    );
    Ok(ExitCode::SUCCESS)
}

/// A store name usable as one path component.
fn path_safe(s: &str) -> bool {
    !s.is_empty()
        && s != "."
        && s != ".."
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:-[]@".contains(&b))
}

fn private_dir(path: &Path) -> io::Result<()> {
    DirBuilder::new().mode(0o700).create(path)
}

fn private_file(path: &Path) -> io::Result<fs::File> {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
}

pub(crate) fn export(run_id: &str, out: &Path, state_flag: Option<PathBuf>) -> Outcome {
    let store = open_existing_store(state_flag)?;
    let err = |e: StoreError| failed(format!("reading the store: {e}"));
    let json = run_export_json(&store, run_id)
        .map_err(err)?
        .ok_or_else(|| failed(format!("run {run_id} not found")))?;
    if !path_safe(run_id) {
        return Err(failed(format!(
            "run ID {run_id} cannot be used as a directory name"
        )));
    }
    let attempts = store.attempts(run_id).map_err(err)?;
    // Every name is checked before anything is created, so a refused export
    // leaves nothing behind.
    if let Some(a) = attempts.iter().find(|a| !path_safe(&a.task_id)) {
        return Err(failed(format!(
            "task ID {} cannot be used as a directory name",
            a.task_id
        )));
    }
    if !out.exists() {
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(out)
            .map_err(|e| write_failure(out, &e))?;
    }
    let root = out.join(format!("run-{run_id}"));
    private_dir(&root).map_err(|e| {
        if e.kind() == io::ErrorKind::AlreadyExists {
            failed(format!(
                "{} already exists; an export never overwrites",
                root.display()
            ))
        } else {
            write_failure(&root, &e)
        }
    })?;
    if let Err(failure) = write_export(&store, &root, &json, &attempts) {
        // The directory is this export's own: remove the partial copy so a
        // retry can start again.
        let _ = fs::remove_dir_all(&root);
        return Err(failure);
    }
    say!("{}", root.display());
    Ok(ExitCode::SUCCESS)
}

fn write_failure(p: &Path, e: &io::Error) -> Failure {
    failed(format!("cannot write {}: {e}", p.display()))
}

/// Write `run.json` and every attempt's log under the new `root`.
fn write_export(
    store: &Store,
    root: &Path,
    json: &str,
    attempts: &[AttemptRecord],
) -> Result<(), Failure> {
    let err = |e: StoreError| failed(format!("reading the store: {e}"));
    let run_file = root.join("run.json");
    private_file(&run_file)
        .and_then(|mut f| {
            f.write_all(json.as_bytes())?;
            f.write_all(b"\n")?;
            f.sync_all()
        })
        .map_err(|e| write_failure(&run_file, &e))?;
    let logs_dir = root.join("logs");
    private_dir(&logs_dir).map_err(|e| write_failure(&logs_dir, &e))?;
    for a in attempts {
        let task_dir = logs_dir.join(&a.task_id);
        if !task_dir.exists() {
            private_dir(&task_dir).map_err(|e| write_failure(&task_dir, &e))?;
        }
        let file = task_dir.join(format!("attempt-{}.log", a.number));
        let mut f = private_file(&file).map_err(|e| write_failure(&file, &e))?;
        let mut after = None;
        loop {
            let page = store.logs(a.attempt_id, after, 1000).map_err(err)?;
            for c in &page {
                f.write_all(&c.data).map_err(|e| write_failure(&file, &e))?;
            }
            match page.last() {
                Some(last) if page.len() == 1000 => after = Some(last.seq),
                _ => break,
            }
        }
        f.sync_all().map_err(|e| write_failure(&file, &e))?;
    }
    Ok(())
}

// ---- serve ----

/// Load every `*.yaml` / `*.yml` file directly in `dir`, sorted by file
/// name. Invalid files and duplicate names are reported and skipped.
/// Symbolic links to files count as files: a Kubernetes ConfigMap mounted
/// as a directory holds one link per key (RF-140).
fn load_dir(dir: &Path) -> Result<BTreeMap<String, String>, Failure> {
    let entries = fs::read_dir(dir)
        .map_err(|e| config(format!("cannot read --pipelines {}: {e}", dir.display())))?;
    let mut files: Vec<PathBuf> = entries
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| fs::metadata(p).is_ok_and(|m| m.is_file()))
        .filter(|p| {
            p.extension()
                .and_then(|x| x.to_str())
                .is_some_and(|x| x == "yaml" || x == "yml")
        })
        .collect();
    files.sort();
    let mut loaded: BTreeMap<String, String> = BTreeMap::new();
    let mut origin: BTreeMap<String, PathBuf> = BTreeMap::new();
    for f in files {
        match load_file(&f) {
            Ok((text, spec)) => {
                if let Some(first) = origin.get(&spec.name) {
                    notice!(
                        "skipping {}: pipeline `{}` is already loaded from {}",
                        f.display(),
                        spec.name,
                        first.display()
                    );
                    continue;
                }
                notice!("loaded {}: {}", f.display(), spec.name);
                origin.insert(spec.name.clone(), f);
                loaded.insert(spec.name, text);
            }
            Err(msg) => notice!("skipping {msg}"),
        }
    }
    Ok(loaded)
}

/// Where the token came from, for the message printed at start.
/// Longest token file read; a token is far shorter.
const MAX_TOKEN_FILE_BYTES: u64 = 4096;

/// Read a token file (at most [`MAX_TOKEN_FILE_BYTES`]) and warn when
/// other users may read it. Never prints the content.
fn read_token_file(path: &Path) -> io::Result<String> {
    use std::os::unix::fs::PermissionsExt;
    let f = fs::File::open(path)?;
    let meta = f.metadata()?;
    if meta.len() > MAX_TOKEN_FILE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("larger than {MAX_TOKEN_FILE_BYTES} bytes"),
        ));
    }
    if meta.permissions().mode() & 0o077 != 0 {
        notice!(
            "warning: {} can be read by other users; chmod 600 it",
            path.display()
        );
    }
    let mut raw = String::new();
    f.take(MAX_TOKEN_FILE_BYTES).read_to_string(&mut raw)?;
    Ok(raw)
}

fn load_token(token_file: Option<&Path>, dir: &Path) -> Result<(Token, String), Failure> {
    let weak = |e: rustflow_api::TokenError, src: &str| {
        config(format!("refusing the API token from {src}: {e}"))
    };
    if let Some(path) = token_file {
        let raw = read_token_file(path)
            .map_err(|e| config(format!("cannot read --token-file {}: {e}", path.display())))?;
        let src = format!("--token-file {}", path.display());
        let token = Token::new(raw.trim()).map_err(|e| weak(e, &src))?;
        return Ok((token, src));
    }
    if let Some(value) = std::env::var_os("RUSTFLOW_API_TOKEN") {
        let src = "RUSTFLOW_API_TOKEN".to_owned();
        let value = value.into_string().map_err(|_| {
            config("refusing the API token from RUSTFLOW_API_TOKEN: it is not valid text")
        })?;
        let token = Token::new(&value).map_err(|e| weak(e, &src))?;
        return Ok((token, src));
    }
    let path = dir.join(TOKEN_FILE);
    match read_token_file(&path) {
        Ok(raw) => {
            let src = path.display().to_string();
            let token = Token::new(raw.trim()).map_err(|e| weak(e, &src))?;
            Ok((token, src))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let token = Token::generate()
                .map_err(|e| failed(format!("cannot generate an API token: {e}")))?;
            let mut f = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&path)
                .map_err(|e| failed(format!("cannot create {}: {e}", path.display())))?;
            f.write_all(format!("{}\n", token.expose()).as_bytes())
                .and_then(|()| f.sync_all())
                .map_err(|e| failed(format!("cannot write {}: {e}", path.display())))?;
            Ok((token, format!("{} (generated)", path.display())))
        }
        Err(e) => Err(config(format!("cannot read {}: {e}", path.display()))),
    }
}

pub(crate) fn serve(
    pipelines: &Path,
    bind: SocketAddr,
    allow_remote: bool,
    token_file: Option<&Path>,
    parallel: Option<usize>,
    opts: ServeOptions,
    state_flag: Option<PathBuf>,
) -> Outcome {
    let ServeOptions {
        retention:
            Retention {
                log_days: log_retention_days,
                history_days: history_retention_days,
            },
        execution,
    } = opts;
    crate::log::configure().map_err(config)?;
    check_bind(bind, allow_remote).map_err(|e| config(e.to_string()))?;
    let secrets = secret_config()?;
    let stop = shutdown_on_signal()?;
    let (dir, mut store) = open_store(state_flag, "scheduler")?;
    let (token, source) = load_token(token_file, &dir)?;
    let workflows = load_dir(pipelines)?;
    for (name, text) in &workflows {
        if let Err(e) = register_schedule(&mut store, text, now()) {
            notice!("cannot register the schedule of {name}: {e}");
        }
        if let Err(e) = register_dataset_trigger(&mut store, text, now()) {
            notice!("cannot register the dataset trigger of {name}: {e}");
        }
    }
    // A dataset trigger whose pipeline is not loaded (file removed, or it
    // failed to load) starts no runs; it is kept so its cursor survives a
    // fix of the file (RF-121).
    let loaded: std::collections::BTreeSet<String> = workflows.keys().cloned().collect();
    if let Ok(all) = store.consumers() {
        for c in all.iter().filter(|c| !loaded.contains(&c.workflow)) {
            notice!(
                "dataset trigger of {} is ignored: its pipeline is not loaded",
                c.workflow
            );
        }
    }
    let (_, api_store) = open_store(Some(dir.clone()), "api")?;
    let state = Arc::new(ApiState::new(api_store, token));
    state.set_workflows(workflows);
    let server = Server::bind(bind, allow_remote, Arc::clone(&state)).map_err(|e| {
        if e.kind() == io::ErrorKind::PermissionDenied {
            config(e.to_string())
        } else {
            failed(format!("cannot listen on {bind}: {e}"))
        }
    })?;
    let addr = server.local_addr();
    notice!("API token: {source}");
    say!("listening on {addr}");
    say!("dashboard at http://{addr}/ui/");
    let _ = io::stdout().flush();

    let stop_api = Arc::new(AtomicBool::new(false));
    let api_flag = Arc::clone(&stop_api);
    let api = std::thread::Builder::new()
        .name("rustflow-api".to_owned())
        .spawn(move || server.run(&api_flag))
        .map_err(|e| failed(format!("cannot start the API thread: {e}")))?;

    let mut lead = Lead::new();
    let mut runner = Runner::new(RunnerConfig {
        worker_id: lead.holder.clone(),
        parallel: parallel.unwrap_or_else(default_parallel),
        launcher: launcher(),
        pools: execution.pools.clone(),
        bundle: execution.bundle.clone(),
        container: container_config(execution.container.as_ref()),
        secrets,
        ..RunnerConfig::default()
    });
    if execution.no_execute {
        // Schedules, triggers, ticks and the API only; standing workers
        // start the tasks (RF-113).
        runner.drain();
        say!("not running tasks: start `rustflow worker` with the same state directory");
    }
    let mut retention_state = RetentionState::default();
    let mut dataset_errors: HashMap<String, String> = HashMap::new();
    while !stop.load(Ordering::SeqCst) {
        if lead.check(&mut store) {
            schedule_pass(
                &mut store,
                &mut lead,
                &loaded,
                &mut dataset_errors,
                Retention {
                    log_days: log_retention_days,
                    history_days: history_retention_days,
                },
                &mut retention_state,
            );
        } else {
            // Said again if it still fails after this serve leads again.
            dataset_errors.clear();
        }
        // Checked again: a long pass may have outlived the lease.
        let leading = lead.check(&mut store);
        runner.set_tick(leading);
        let t = now();
        if let Err(e) = runner.step(&mut store, t) {
            notice!("step failed, retrying: {e}");
        }
        sleep_unless_stopped(&stop, SERVE_STEP);
    }
    notice!("shutting down");
    // Hand the scheduler role over first: a standby takes it within its
    // poll interval while this process drains its tasks.
    runner.set_tick(false);
    lead.release(&mut store);
    // Stop accepting first, then stop the tasks; the accept loop notices
    // the flag within its poll interval and no client can delay it.
    stop_api.store(true, Ordering::SeqCst);
    drain(&mut runner, &mut store, execution.drain_seconds);
    match runner.shutdown(&mut store, now()) {
        Ok(n) => notice!("stopped {}", plural(n, "task")),
        Err(e) => notice!("recording stopped tasks failed, retrying: {e}"),
    }
    if !flush_results(&mut runner, &mut store) {
        notice!(
            "{} could not be recorded; their leases expire and the leading serve recovers them",
            plural(runner.active(), "result")
        );
    }
    // Let runs follow their stopped tasks now rather than at the next start
    // (harmless if another serve leads: every tick step is compare-and-set).
    if let Err(e) = tick(&mut store, now()) {
        notice!("recording the stop failed: {e}");
    }
    let _ = api.join();
    Ok(ExitCode::SUCCESS)
}

/// Retention progress kept between loop turns.
#[derive(Default)]
struct RetentionState {
    last_prune: Option<std::time::Instant>,
    /// More old output is left than one batch replaced.
    log_backlog: bool,
    // History: one batch per loop turn while a backlog remains (so a large
    // first cleanup never holds up the scheduler), then hourly.
    last_history: Option<std::time::Instant>,
    history_backlog: bool,
    history_total: HistoryReport,
}

/// This `serve`'s hold on the scheduler role (RF-130).
struct Lead {
    holder: String,
    leading: bool,
    next_try: std::time::Instant,
    /// Until when, by this host's monotonic clock, this process may act as
    /// leader: the lease's length counted from before the claim was sent,
    /// less a margin, so a slow claim or a stalled turn never acts on a
    /// lease that may have run out.
    valid_until: std::time::Instant,
    /// The other holder last reported, so a standby says it once.
    reported: Option<String>,
}

impl Lead {
    fn new() -> Self {
        let host = fs::read_to_string("/proc/sys/kernel/hostname")
            .ok()
            .map(|h| h.trim().to_owned())
            .filter(|h| !h.is_empty())
            .unwrap_or_else(|| "host".to_owned());
        Self {
            holder: format!(
                "serve-{host}-{}-{}",
                std::process::id(),
                rustflow_core::random_hex(3)
            ),
            leading: false,
            next_try: std::time::Instant::now(),
            valid_until: std::time::Instant::now(),
            reported: None,
        }
    }

    /// Take or renew the role when due; whether this process leads now. A
    /// renewal that fails ends leading: the lease may run out meanwhile.
    fn check(&mut self, store: &mut Store) -> bool {
        let now = std::time::Instant::now();
        if now < self.next_try && (!self.leading || now < self.valid_until) {
            return self.leading;
        }
        let t = rustflow_core::SystemClock.now();
        let until = UnixMillis(t.0.saturating_add(millis(LEADER_TTL)));
        let won = match store.claim_leadership(SCHEDULER_ROLE, &self.holder, t, until) {
            Ok(won) => won,
            Err(e) => {
                if self.leading {
                    notice!("cannot renew the scheduler lease, pausing scheduling: {e}");
                }
                false
            }
        };
        if won && !self.leading {
            say!("scheduling: this serve ({}) leads", self.holder);
            self.reported = None;
            let _ = io::stdout().flush();
        } else if !won {
            let other = store
                .leadership(SCHEDULER_ROLE)
                .ok()
                .flatten()
                .map(|l| l.holder)
                .filter(|h| *h != self.holder);
            if other.is_some() && other != self.reported {
                say!(
                    "standby: {} schedules; this serve takes over if it stops",
                    other.as_deref().unwrap_or("?")
                );
                let _ = io::stdout().flush();
                self.reported = other;
            }
        }
        self.leading = won;
        self.valid_until = now + LEADER_TTL.saturating_sub(LEADER_MARGIN);
        self.next_try = now + if won { LEADER_RENEW } else { STANDBY_POLL };
        won
    }

    /// Give the role up (only if this process holds it; the store checks).
    fn release(&mut self, store: &mut Store) {
        if let Err(e) = store.release_leadership(SCHEDULER_ROLE, &self.holder) {
            notice!("cannot release the scheduler lease (it runs out by itself): {e}");
        }
        self.leading = false;
    }
}

fn millis(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

/// What only the leading `serve` does each turn: retention, schedules and
/// dataset triggers. (Ticking is switched on in the runner.)
fn schedule_pass(
    store: &mut Store,
    lead: &mut Lead,
    loaded: &std::collections::BTreeSet<String>,
    dataset_errors: &mut HashMap<String, String>,
    retention: Retention,
    state: &mut RetentionState,
) {
    let Retention {
        log_days: log_retention_days,
        history_days: history_retention_days,
    } = retention;
    {
        let RetentionState {
            last_prune,
            log_backlog,
            last_history,
            history_backlog,
            history_total,
        } = state;
        let store = &mut *store;
        let t = now();
        if let Some(days) = history_retention_days
            && (*history_backlog || last_history.is_none_or(|at| at.elapsed() >= PRUNE_EVERY))
        {
            let first = last_history.is_none();
            *last_history = Some(std::time::Instant::now());
            match store.prune_history(cutoff(days, t), false, HISTORY_BATCH) {
                Ok(mut r) => {
                    *history_backlog = r.runs >= u64::from(HISTORY_BATCH);
                    if !*history_backlog {
                        match store.prune_dataset_events(cutoff(days, t), false) {
                            Ok(n) => r.dataset_events = n,
                            Err(e) => notice!("deleting old dataset events failed: {e}"),
                        }
                    }
                    add(history_total, r);
                    if !*history_backlog
                        && (first || history_total.runs > 0 || history_total.dataset_events > 0)
                    {
                        say!("{}", history_line(*history_total, false));
                        let _ = io::stdout().flush();
                    }
                    if !*history_backlog {
                        *history_total = HistoryReport::default();
                    }
                }
                Err(e) => {
                    *history_backlog = false;
                    if history_total.runs > 0 {
                        say!("{}", history_line(*history_total, false));
                        let _ = io::stdout().flush();
                    }
                    *history_total = HistoryReport::default();
                    notice!("deleting old runs failed: {e}");
                }
            }
        }
        if !lead.check(store) {
            return;
        }
        let t = now();
        if let Some(days) = log_retention_days
            && (*log_backlog || last_prune.is_none_or(|at| at.elapsed() >= PRUNE_EVERY))
        {
            let first = last_prune.is_none();
            *last_prune = Some(std::time::Instant::now());
            match store.prune_logs_batch(cutoff(days, t), t, LOG_BATCH) {
                Ok((r, more)) => {
                    *log_backlog = more;
                    if first || r.attempts > 0 {
                        say!("{}", prune_line(r));
                        let _ = io::stdout().flush();
                    }
                }
                Err(e) => {
                    *log_backlog = false;
                    notice!("removing old output failed: {e}");
                }
            }
        }
        if !lead.check(store) {
            return;
        }
        let t = now();
        if let Err(e) = evaluate_schedules(store, t) {
            notice!("schedule evaluation failed: {e}");
        }
        if !lead.check(store) {
            return;
        }
        let t = now();
        match evaluate_datasets_in(store, t, |w| loaded.contains(w)) {
            Ok(r) => {
                // Say each problem once, not on every pass.
                let now_failing: HashMap<String, String> = r.skipped.into_iter().collect();
                for (workflow, why) in &now_failing {
                    if dataset_errors.get(workflow) != Some(why) {
                        notice!("dataset trigger of {workflow} skipped: {why}");
                    }
                }
                *dataset_errors = now_failing;
            }
            Err(e) => notice!("dataset trigger evaluation failed: {e}"),
        }
    }
}
