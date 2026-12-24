//! Command-line parsing (ADR-006: a small parser of our own, no framework).

use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;

use rustflow_core::{ParsedTimestamp, UnixMillis, parse_timestamp};
use rustflow_storage::{Role, Scope};

/// Default `serve --bind` address.
pub const DEFAULT_BIND: &str = "127.0.0.1:8080";
/// Largest `--parallel`.
pub const MAX_PARALLEL: usize = 256;
/// Largest `--limit`.
pub const MAX_LIMIT: u32 = 1000;
/// Options that may be given more than once.
const REPEATABLE: &[&str] = &["--param", "--pool", "--scope", "--project"];
/// Largest `--drain-seconds` (one day).
pub const MAX_DRAIN_SECONDS: u32 = 86_400;
/// Largest `--log-retention-days`, `--history-retention-days` and
/// `--older-than-days` (about 100 years).
pub const MAX_RETENTION_DAYS: u32 = 36_500;

/// A parsed command line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// `--version` / `-V`.
    Version,
    /// `help` / `--help` / `-h`.
    Help,
    /// `validate FILE...`.
    Validate {
        /// Pipeline files.
        files: Vec<PathBuf>,
    },
    /// `run FILE`.
    Run {
        /// Pipeline file.
        file: PathBuf,
        /// `--param NAME=VALUE`, in order (RF-119).
        params: Vec<(String, String)>,
        /// `--key`: manual-run token.
        key: Option<String>,
        /// `--parallel`.
        parallel: Option<usize>,
        /// `--state-dir`.
        state_dir: Option<PathBuf>,
    },
    /// `serve --pipelines DIR`.
    Serve {
        /// `--pipelines`: directory of pipeline files.
        pipelines: PathBuf,
        /// `--bind`.
        bind: SocketAddr,
        /// `--allow-remote`.
        allow_remote: bool,
        /// `--token-file`.
        token_file: Option<PathBuf>,
        /// `--parallel`.
        parallel: Option<usize>,
        /// `--state-dir`.
        state_dir: Option<PathBuf>,
    },
    /// `status [RUN_ID]`.
    Status {
        /// One run, or the recent runs when absent.
        run_id: Option<String>,
        /// `--workflow`.
        workflow: Option<String>,
        /// `--limit`.
        limit: Option<u32>,
        /// `--state-dir`.
        state_dir: Option<PathBuf>,
    },
    /// `db status|upgrade` (RF-132).
    Db {
        /// `true` for `upgrade`, `false` for `status`.
        upgrade: bool,
        /// `--state-dir`.
        state_dir: Option<PathBuf>,
    },
    /// `cancel RUN_ID`.
    Cancel {
        /// Run to cancel.
        run_id: String,
        /// `--state-dir`.
        state_dir: Option<PathBuf>,
    },
    /// `logs RUN_ID`.
    Logs {
        /// Run whose logs to print.
        run_id: String,
        /// `--task`.
        task: Option<String>,
        /// `--attempt` (needs `--task`).
        attempt: Option<u32>,
        /// `--state-dir`.
        state_dir: Option<PathBuf>,
    },
    /// `prune-logs --older-than-days N` (RF-008).
    PruneLogs {
        /// Remove output of runs that ended more than this many days ago.
        older_than_days: u32,
        /// `--state-dir`.
        state_dir: Option<PathBuf>,
    },
    /// `prune-history --older-than-days N [--dry-run]` (RF-118).
    PruneHistory {
        /// Delete finished runs that ended more than this many days ago.
        older_than_days: u32,
        /// Report what would be deleted without deleting anything.
        dry_run: bool,
        /// `--state-dir`.
        state_dir: Option<PathBuf>,
    },
    /// `backfill WORKFLOW --from T --to T [--max-runs N] [--dry-run]` (RF-102).
    Backfill {
        /// Pipeline whose registered schedule is backfilled.
        workflow: String,
        /// First fire time of the closed range: a date or RFC 3339 timestamp.
        from: String,
        /// Last fire time of the closed range: a date or RFC 3339 timestamp.
        to: String,
        /// Most runs to create (1 to 100); 100 when absent.
        max_runs: Option<u32>,
        /// Report what would be created without writing anything.
        dry_run: bool,
        /// `--state-dir`.
        state_dir: Option<PathBuf>,
    },
    /// `worker` (RF-113): a standing worker that runs ready tasks of the
    /// runs in the state directory.
    Worker {
        /// `--parallel`.
        parallel: Option<usize>,
        /// `--pool`, repeatable; empty for every pool.
        pools: Vec<String>,
        /// `--bundle`: the bundle label this worker's task programs are
        /// deployed from (RF-113, ADR-020).
        bundle: Option<String>,
        /// `--drain-seconds`: on a stop signal, how long to let running
        /// tasks finish before stopping them.
        drain_seconds: u32,
        /// `--container-backend` and friends (RF-120).
        container: Option<ContainerArgs>,
        /// `--state-dir`.
        state_dir: Option<PathBuf>,
    },
    /// `export RUN_ID --out DIR` (RF-008).
    Export {
        /// Run to export.
        run_id: String,
        /// Directory that receives `run-RUN_ID/`.
        out: PathBuf,
        /// `--state-dir`.
        state_dir: Option<PathBuf>,
    },
    /// `variable list|set NAME VALUE|delete NAME` (RF-116).
    Variable {
        /// What to do with the stored variables.
        action: VariableAction,
        /// `--state-dir`.
        state_dir: Option<PathBuf>,
    },
    /// `token list|create NAME --role ROLE|rotate NAME|role NAME --role ROLE|revoke NAME` (RF-105).
    Token {
        /// What to do with the named API tokens.
        action: TokenAction,
        /// `--state-dir`.
        state_dir: Option<PathBuf>,
    },
    /// `workers` (RF-113, ADR-016, ADR-021): the standing workers registered
    /// in the store, live or stale, with the bundle label each one serves.
    Workers {
        /// `--state-dir`.
        state_dir: Option<PathBuf>,
    },
    /// `dataset update NAME` (RF-121, ADR-017): record that a dataset was
    /// updated from outside RustFlow.
    Dataset {
        /// What to do with datasets.
        action: DatasetAction,
        /// `--state-dir`.
        state_dir: Option<PathBuf>,
    },
}

/// What `rustflow dataset` does (RF-121, ADR-017).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatasetAction {
    /// `dataset update NAME`: record one dataset event with no producing
    /// pipeline, run or task.
    Update {
        /// Dataset name.
        name: String,
    },
}

/// What `rustflow token` does (RF-105 parts 1-5): list, create, rotate,
/// change the role, revoke or read the audit trail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenAction {
    /// `token list`: print every named token without its value or hash.
    List,
    /// `token create NAME --role ROLE [--scope NAME]... [--project NAME]...
    /// [--expires-at TIMESTAMP]`: create a token and print its value once.
    Create {
        /// Token name.
        name: String,
        /// What the token may do.
        role: Role,
        /// When the token stops authenticating; `None` means never.
        expires_at: Option<UnixMillis>,
        /// API groups the token may call; `None` keeps its role's full
        /// access (RF-105 part 7, ADR-034).
        scopes: Option<Vec<Scope>>,
        /// Projects the token may reach; `None` reaches every project
        /// (RF-105 part 8, ADR-035).
        projects: Option<Vec<String>>,
    },
    /// `token rotate NAME [--expires-at TIMESTAMP]`: replace the value and
    /// expiry of a named token and print the new value once.
    Rotate {
        /// Token name.
        name: String,
        /// When the rotated token stops authenticating; `None` means never.
        expires_at: Option<UnixMillis>,
    },
    /// `token role NAME --role ROLE`: change what a named token may do,
    /// keeping its name, value and expiry.
    Role {
        /// Token name.
        name: String,
        /// What the token may do from now on.
        role: Role,
    },
    /// `token rename NAME NEW_NAME`: change a named token's name, keeping
    /// its value, role and expiry.
    Rename {
        /// Token name now.
        name: String,
        /// Name the token has from now on.
        new_name: String,
    },
    /// `token revoke NAME`: stop a token from authenticating.
    Revoke {
        /// Token name.
        name: String,
    },
    /// `token audit [NAME] [--limit N]`: print the token-management audit
    /// trail, oldest first, without any value or hash.
    Audit {
        /// Only events for this token; `None` for every token.
        name: Option<String>,
        /// Most rows to print; `None` keeps the default of 50.
        limit: Option<u32>,
    },
}

/// What `rustflow variable` does (RF-116 part 3): list, set or delete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VariableAction {
    /// `variable list`: print every stored variable.
    List,
    /// `variable set NAME VALUE`: store or replace one variable.
    Set {
        /// Variable name.
        name: String,
        /// New value.
        value: String,
    },
    /// `variable delete NAME`: remove one variable.
    Delete {
        /// Variable name.
        name: String,
    },
}

/// A parsed command line with the options that do not belong to one
/// [`Command`] variant: `serve --log-retention-days` (RF-008) and
/// `serve --history-retention-days` (RF-118).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Invocation {
    /// The command.
    pub command: Command,
    /// `serve --log-retention-days`: prune output of runs that ended more
    /// than this many days ago, at start and then hourly.
    pub log_retention_days: Option<u32>,
    /// `serve --history-retention-days` (RF-118): delete finished runs that
    /// ended more than this many days ago, at start and then hourly.
    pub history_retention_days: Option<u32>,
    /// `serve --no-execute`, `--pool` and `--drain-seconds` (RF-113).
    pub execution: Execution,
}

/// How `serve` runs tasks (RF-113).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Execution {
    /// `--no-execute`: schedule, trigger and serve the API, but start no
    /// tasks (standing workers run them).
    pub no_execute: bool,
    /// `--pool`, repeatable: start only tasks of these pools; empty for
    /// every pool.
    pub pools: Vec<String>,
    /// `--bundle NAME`: the bundle label this process's task programs are
    /// deployed from (RF-113, ADR-020); `None` runs only pipelines without
    /// a `bundle`.
    pub bundle: Option<String>,
    /// `--drain-seconds`: on a stop signal, how long to let running tasks
    /// finish before stopping them (0 stops them at once).
    pub drain_seconds: u32,
    /// `--container-backend` and friends (RF-120).
    pub container: Option<ContainerArgs>,
}

/// Where `runtime: container` tasks run (RF-120).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContainerArgs {
    /// `--container-backend docker|podman|kubernetes`.
    pub backend: crate::Backend,
    /// `--container-cli PATH`; the backend's usual tool when absent.
    pub cli: Option<String>,
    /// `--kube-namespace NS` (Kubernetes only); `default` when absent.
    pub namespace: Option<String>,
}

/// A usage error. The message names the offending word or option.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageError(String);

impl fmt::Display for UsageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for UsageError {}

fn usage(msg: impl Into<String>) -> UsageError {
    UsageError(msg.into())
}

/// The usage text printed by `rustflow help`.
pub const HELP: &str = "\
rustflow: run and schedule pipelines

Usage:
  rustflow validate FILE...
  rustflow run FILE [--param NAME=VALUE]... [--key TOKEN] [--parallel N]
               [CONTAINER OPTIONS] [--state-dir DIR]
  rustflow serve --pipelines DIR [--bind IP:PORT] [--allow-remote]
                 [--token-file FILE] [--parallel N] [--log-retention-days N]
                 [--history-retention-days N] [--no-execute] [--pool NAME]...
                 [--drain-seconds N] [CONTAINER OPTIONS] [--state-dir DIR]
  rustflow worker [--parallel N] [--pool NAME]... [--drain-seconds N]
                  [CONTAINER OPTIONS] [--state-dir DIR]
  rustflow workers [--state-dir DIR]
  rustflow status [RUN_ID] [--workflow NAME] [--limit N] [--state-dir DIR]
  rustflow cancel RUN_ID [--state-dir DIR]
  rustflow logs RUN_ID [--task TASK [--attempt N]] [--state-dir DIR]
  rustflow prune-logs --older-than-days N [--state-dir DIR]
  rustflow prune-history --older-than-days N [--dry-run] [--state-dir DIR]
  rustflow backfill WORKFLOW --from TIMESTAMP --to TIMESTAMP [--max-runs N]
                  [--dry-run] [--state-dir DIR]
  rustflow export RUN_ID --out DIR [--state-dir DIR]
  rustflow variable list|set NAME VALUE|delete NAME [--state-dir DIR]
  rustflow dataset update NAME [--state-dir DIR]
  rustflow token list|create NAME --role admin|operator|viewer
                  [--scope NAME]... [--project NAME]...
                  [--expires-at TIMESTAMP]
                  |rotate NAME [--expires-at TIMESTAMP]
                  |role NAME --role admin|operator|viewer|rename NAME NEW_NAME
                  |revoke NAME|audit [NAME] [--limit N] [--state-dir DIR]
  rustflow db status|upgrade [--state-dir DIR]
  rustflow --version | help

Commands:
  validate  check pipeline files without touching any state
  run       create a manual run and execute it in the foreground
  serve     load pipelines, run schedules, serve the HTTP API and the
            dashboard at /ui/
  status    show recent runs, or one run and its tasks
  cancel    request cancellation of a run
  logs      print the captured output of a run's tasks
  worker    run ready tasks of the runs in the state directory, next to a
            `serve --no-execute` (default drain 60 seconds)
  workers   list the standing workers registered in the store, with their
            pools, bundle label, slots and when each was last heard (RF-113)
  prune-logs  remove stored output of runs that ended more than N days ago
  prune-history  delete finished runs that ended more than N days ago (the
            newest run of each pipeline is kept)
  backfill  create the scheduled runs of a past range of fire times, oldest
            first, at most 100 per request; --dry-run only reports the plan
  export    write a run's record and output to files under DIR
  variable  list, set or delete stored variables that pipelines read with
            {variable: NAME} when a task starts
  dataset   record that a dataset was updated from outside RustFlow, for
            pipelines with a dataset trigger (RF-121)
  token     list, create, rotate, change the role of, rename, revoke or
            audit named API tokens (the value prints once at creation or
            rotation; --scope NAME on create narrows the token to those
            API groups and --project NAME on create limits it to those
            projects)
  db        show the store's schema version, or upgrade it and exit

Container options (for tasks with `runtime: container`):
  --container-backend docker|podman|kubernetes  [--container-cli PATH]
  [--kube-namespace NS]

The state directory is --state-dir, else $RUSTFLOW_HOME, else ./.rustflow.
The store is rustflow.db in the state directory, or, with
$RUSTFLOW_DATABASE_URL=postgres://USER:PASSWORD@HOST:PORT/DB set, that
PostgreSQL database, which serve and workers on many hosts can share.
Exit codes: 0 success, 1 operation did not succeed, 2 usage or configuration error.
";

/// What one command accepts.
struct Spec {
    valued: &'static [&'static str],
    flags: &'static [&'static str],
}

/// Options and positional words of one command line.
struct Parsed {
    positionals: Vec<String>,
    values: Vec<(&'static str, String)>,
    flags: Vec<&'static str>,
}

impl Parsed {
    fn value(&self, name: &str) -> Option<&str> {
        self.values
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, v)| v.as_str())
    }
    fn flag(&self, name: &str) -> bool {
        self.flags.contains(&name)
    }
    fn path(&self, name: &str) -> Option<PathBuf> {
        self.value(name).map(PathBuf::from)
    }
}

fn split(args: &[String], spec: &Spec) -> Result<Parsed, UsageError> {
    let mut out = Parsed {
        positionals: Vec::new(),
        values: Vec::new(),
        flags: Vec::new(),
    };
    let mut i = 0;
    let mut only_positionals = false;
    while i < args.len() {
        let arg = &args[i];
        i += 1;
        if only_positionals || !arg.starts_with('-') || arg == "-" {
            out.positionals.push(arg.clone());
            continue;
        }
        if arg == "--" {
            only_positionals = true;
            continue;
        }
        let (name, inline) = match arg.split_once('=') {
            Some((n, v)) => (n, Some(v.to_owned())),
            None => (arg.as_str(), None),
        };
        if let Some(&known) = spec.valued.iter().find(|v| **v == name) {
            let value = match inline {
                Some(v) => v,
                None => {
                    let v = args
                        .get(i)
                        .ok_or_else(|| usage(format!("{known} needs a value")))?;
                    i += 1;
                    v.clone()
                }
            };
            if value.is_empty() {
                return Err(usage(format!("{known} needs a value")));
            }
            if REPEATABLE.contains(&known) {
                // Collected in order; checked by the command.
            } else if out.values.iter().any(|(n, _)| *n == known) {
                return Err(usage(format!("{known} was given more than once")));
            }
            out.values.push((known, value));
        } else if let Some(&known) = spec.flags.iter().find(|f| **f == name) {
            if inline.is_some() {
                return Err(usage(format!("{known} takes no value")));
            }
            if out.flags.contains(&known) {
                return Err(usage(format!("{known} was given more than once")));
            }
            out.flags.push(known);
        } else {
            return Err(usage(format!("unknown option `{name}`")));
        }
    }
    Ok(out)
}

fn at_most_one(p: &Parsed, what: &str) -> Result<Option<String>, UsageError> {
    match p.positionals.as_slice() {
        [] => Ok(None),
        [one] => Ok(Some(one.clone())),
        [_, extra, ..] => Err(usage(format!(
            "unexpected argument `{extra}` (only one {what} is taken)"
        ))),
    }
}

fn exactly_one(p: &Parsed, cmd: &str, what: &str) -> Result<String, UsageError> {
    at_most_one(p, what)?.ok_or_else(|| usage(format!("{cmd} needs {what}")))
}

/// `token create|rotate --expires-at TIMESTAMP`, when given: an RFC 3339
/// timestamp with an explicit offset (RF-105 part 2).
fn parse_expires_at(p: &Parsed) -> Result<Option<UnixMillis>, UsageError> {
    match p.value("--expires-at") {
        None => Ok(None),
        Some(text) => match parse_timestamp(text) {
            Some(ParsedTimestamp::Instant(at)) => Ok(Some(at)),
            _ => Err(usage(format!(
                "--expires-at must be an RFC 3339 timestamp with a Z or \
                 +HH:MM offset, not `{}`",
                text.escape_default()
            ))),
        },
    }
}

/// `token create --scope NAME` once per name (RF-105 part 7, ADR-034): every
/// name must be one of the fixed scopes and none may repeat. `None` when no
/// `--scope` was given, which keeps the token's role's full access.
fn token_scopes(p: &Parsed) -> Result<Option<Vec<Scope>>, UsageError> {
    let mut out: Vec<Scope> = Vec::new();
    for (name, v) in &p.values {
        if *name != "--scope" {
            continue;
        }
        let scope = Scope::parse(v).ok_or_else(|| {
            usage(format!(
                "--scope must be one of {}, not `{}`",
                Scope::ALL
                    .iter()
                    .map(|s| s.as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
                v.escape_default()
            ))
        })?;
        if out.contains(&scope) {
            return Err(usage(format!(
                "--scope {} was given more than once",
                scope.as_str()
            )));
        }
        out.push(scope);
    }
    if out.is_empty() {
        Ok(None)
    } else {
        Ok(Some(out))
    }
}

/// `token create --project NAME` once per name (RF-105 part 8, ADR-035):
/// every name must be a valid project name and none may repeat. `None` when
/// no `--project` was given, which lets the token reach every project.
fn token_projects(p: &Parsed) -> Result<Option<Vec<String>>, UsageError> {
    let mut out: Vec<String> = Vec::new();
    for (name, v) in &p.values {
        if *name != "--project" {
            continue;
        }
        if !rustflow_core::is_project_name(v) {
            return Err(usage(format!(
                "--project must be 1 to {} characters of A-Z, a-z, 0-9, _ or -, not `{}`",
                rustflow_core::MAX_PROJECT_NAME_LEN,
                v.escape_default()
            )));
        }
        if out.contains(v) {
            return Err(usage(format!(
                "--project {} was given more than once",
                v.escape_default()
            )));
        }
        out.push(v.clone());
    }
    if out.is_empty() {
        Ok(None)
    } else {
        Ok(Some(out))
    }
}

fn parallel(p: &Parsed) -> Result<Option<usize>, UsageError> {
    p.value("--parallel")
        .map(|v| {
            v.parse::<usize>()
                .ok()
                .filter(|n| (1..=MAX_PARALLEL).contains(n))
                .ok_or_else(|| {
                    usage(format!(
                        "--parallel must be a number from 1 to {MAX_PARALLEL}"
                    ))
                })
        })
        .transpose()
}

/// `worker --drain-seconds` when not given.
pub const DEFAULT_WORKER_DRAIN_SECONDS: u32 = 60;

fn pools(p: &Parsed) -> Result<Vec<String>, UsageError> {
    let mut out: Vec<String> = Vec::new();
    for (name, v) in &p.values {
        if *name != "--pool" {
            continue;
        }
        if !rustflow_dag::is_pool_name(v) {
            return Err(usage(format!(
                "--pool `{v}` is not a valid pool name ([A-Za-z0-9_-], 1-64 characters)"
            )));
        }
        if !out.contains(v) {
            out.push(v.clone());
        }
    }
    Ok(out)
}

fn bundle(p: &Parsed) -> Result<Option<String>, UsageError> {
    let Some(v) = p.value("--bundle") else {
        return Ok(None);
    };
    if !rustflow_dag::is_bundle_label(v) {
        return Err(usage(format!(
            "--bundle `{v}` is not a valid bundle label ([A-Za-z0-9._-], 1-{} characters)",
            rustflow_dag::MAX_BUNDLE_LABEL_LEN
        )));
    }
    Ok(Some(v.to_owned()))
}

fn container_args(p: &Parsed) -> Result<Option<ContainerArgs>, UsageError> {
    let Some(name) = p.value("--container-backend") else {
        if p.value("--container-cli").is_some() || p.value("--kube-namespace").is_some() {
            return Err(usage(
                "--container-cli and --kube-namespace need --container-backend",
            ));
        }
        return Ok(None);
    };
    let backend = crate::Backend::parse(name).ok_or_else(|| {
        usage(format!(
            "--container-backend must be docker, podman or kubernetes, not `{name}`"
        ))
    })?;
    let namespace = p.value("--kube-namespace").map(str::to_owned);
    if let Some(ns) = &namespace {
        if backend != crate::Backend::Kubernetes {
            return Err(usage(
                "--kube-namespace needs --container-backend kubernetes",
            ));
        }
        let ok = !ns.is_empty()
            && ns.len() <= 63
            && ns
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            && !ns.starts_with('-')
            && !ns.ends_with('-');
        if !ok {
            return Err(usage(format!(
                "--kube-namespace `{ns}` is not a valid namespace name"
            )));
        }
    }
    let cli = p.value("--container-cli").map(str::to_owned);
    if cli.as_deref().is_some_and(str::is_empty) {
        return Err(usage("--container-cli needs a path"));
    }
    Ok(Some(ContainerArgs {
        backend,
        cli,
        namespace,
    }))
}

fn drain_seconds(p: &Parsed) -> Result<Option<u32>, UsageError> {
    p.value("--drain-seconds")
        .map(|v| {
            v.parse::<u32>()
                .ok()
                .filter(|n| *n <= MAX_DRAIN_SECONDS)
                .ok_or_else(|| {
                    usage(format!(
                        "--drain-seconds must be a number from 0 to {MAX_DRAIN_SECONDS}"
                    ))
                })
        })
        .transpose()
}

fn days(p: &Parsed, name: &str) -> Result<Option<u32>, UsageError> {
    p.value(name)
        .map(|v| {
            v.parse::<u32>()
                .ok()
                .filter(|n| (1..=MAX_RETENTION_DAYS).contains(n))
                .ok_or_else(|| {
                    usage(format!(
                        "{name} must be a number from 1 to {MAX_RETENTION_DAYS}"
                    ))
                })
        })
        .transpose()
}

/// Parse the arguments after the program name. Options outside
/// [`Command`] are dropped; [`parse_invocation`] returns them too.
pub fn parse_args(args: &[String]) -> Result<Command, UsageError> {
    parse_invocation(args).map(|i| i.command)
}

/// Parse the arguments after the program name, with every option.
pub fn parse_invocation(args: &[String]) -> Result<Invocation, UsageError> {
    let Some((first, rest)) = args.split_first() else {
        return Err(usage("missing command; run `rustflow help` for usage"));
    };
    let mut log_retention_days = None;
    let mut history_retention_days = None;
    let mut execution = Execution::default();
    let command = match first.as_str() {
        "--version" | "-V" if rest.is_empty() => Ok(Command::Version),
        "help" | "--help" | "-h" => Ok(Command::Help),
        "validate" => {
            let p = split(
                rest,
                &Spec {
                    valued: &[],
                    flags: &[],
                },
            )?;
            if p.positionals.is_empty() {
                return Err(usage("validate needs at least one FILE"));
            }
            Ok(Command::Validate {
                files: p.positionals.iter().map(PathBuf::from).collect(),
            })
        }
        "run" => {
            let p = split(
                rest,
                &Spec {
                    valued: &[
                        "--key",
                        "--parallel",
                        "--state-dir",
                        "--param",
                        "--container-backend",
                        "--container-cli",
                        "--kube-namespace",
                    ],
                    flags: &[],
                },
            )?;
            let mut params = Vec::new();
            for (name, v) in &p.values {
                if *name != "--param" {
                    continue;
                }
                let (k, val) = v
                    .split_once('=')
                    .filter(|(k, _)| !k.is_empty())
                    .ok_or_else(|| usage(format!("--param needs NAME=VALUE, got `{v}`")))?;
                params.push((k.to_owned(), val.to_owned()));
            }
            execution.container = container_args(&p)?;
            Ok(Command::Run {
                file: exactly_one(&p, "run", "a pipeline FILE")?.into(),
                params,
                key: p.value("--key").map(str::to_owned),
                parallel: parallel(&p)?,
                state_dir: p.path("--state-dir"),
            })
        }
        "serve" => {
            let p = split(
                rest,
                &Spec {
                    valued: &[
                        "--pipelines",
                        "--bind",
                        "--token-file",
                        "--parallel",
                        "--log-retention-days",
                        "--history-retention-days",
                        "--pool",
                        "--bundle",
                        "--drain-seconds",
                        "--container-backend",
                        "--container-cli",
                        "--kube-namespace",
                        "--state-dir",
                    ],
                    flags: &["--allow-remote", "--no-execute"],
                },
            )?;
            if let Some(extra) = p.positionals.first() {
                return Err(usage(format!("unexpected argument `{extra}`")));
            }
            let pipelines = p
                .path("--pipelines")
                .ok_or_else(|| usage("serve needs --pipelines DIR"))?;
            let bind = p.value("--bind").unwrap_or(DEFAULT_BIND);
            let bind: SocketAddr = bind.parse().map_err(|_| {
                usage("--bind must be IP:PORT, for example 127.0.0.1:8080 or [::1]:8080")
            })?;
            log_retention_days = days(&p, "--log-retention-days")?;
            history_retention_days = days(&p, "--history-retention-days")?;
            execution = Execution {
                no_execute: p.flag("--no-execute"),
                pools: pools(&p)?,
                bundle: bundle(&p)?,
                drain_seconds: drain_seconds(&p)?.unwrap_or(0),
                container: container_args(&p)?,
            };
            if execution.no_execute
                && (!execution.pools.is_empty()
                    || execution.bundle.is_some()
                    || p.value("--parallel").is_some()
                    || p.value("--drain-seconds").is_some()
                    || execution.container.is_some())
            {
                return Err(usage(
                    "--no-execute cannot be used with --pool, --bundle, --parallel, --drain-seconds or container options",
                ));
            }
            Ok(Command::Serve {
                pipelines,
                bind,
                allow_remote: p.flag("--allow-remote"),
                token_file: p.path("--token-file"),
                parallel: parallel(&p)?,
                state_dir: p.path("--state-dir"),
            })
        }
        "status" => {
            let p = split(
                rest,
                &Spec {
                    valued: &["--workflow", "--limit", "--state-dir"],
                    flags: &[],
                },
            )?;
            let limit = p
                .value("--limit")
                .map(|v| {
                    v.parse::<u32>()
                        .ok()
                        .filter(|n| (1..=MAX_LIMIT).contains(n))
                        .ok_or_else(|| {
                            usage(format!("--limit must be a number from 1 to {MAX_LIMIT}"))
                        })
                })
                .transpose()?;
            Ok(Command::Status {
                run_id: at_most_one(&p, "RUN_ID")?,
                workflow: p.value("--workflow").map(str::to_owned),
                limit,
                state_dir: p.path("--state-dir"),
            })
        }
        "db" => {
            let p = split(
                rest,
                &Spec {
                    valued: &["--state-dir"],
                    flags: &[],
                },
            )?;
            let upgrade = match exactly_one(&p, "db", "status or upgrade")?.as_str() {
                "status" => false,
                "upgrade" => true,
                other => {
                    return Err(usage(format!(
                        "db needs status or upgrade, not `{}`",
                        other.escape_default()
                    )));
                }
            };
            Ok(Command::Db {
                upgrade,
                state_dir: p.path("--state-dir"),
            })
        }
        "cancel" => {
            let p = split(
                rest,
                &Spec {
                    valued: &["--state-dir"],
                    flags: &[],
                },
            )?;
            Ok(Command::Cancel {
                run_id: exactly_one(&p, "cancel", "a RUN_ID")?,
                state_dir: p.path("--state-dir"),
            })
        }
        "logs" => {
            let p = split(
                rest,
                &Spec {
                    valued: &["--task", "--attempt", "--state-dir"],
                    flags: &[],
                },
            )?;
            let run_id = exactly_one(&p, "logs", "a RUN_ID")?;
            let attempt = p
                .value("--attempt")
                .map(|v| {
                    v.parse::<u32>()
                        .ok()
                        .filter(|n| *n >= 1)
                        .ok_or_else(|| usage("--attempt must be a number from 1"))
                })
                .transpose()?;
            let task = p.value("--task").map(str::to_owned);
            if attempt.is_some() && task.is_none() {
                return Err(usage("--attempt needs --task"));
            }
            Ok(Command::Logs {
                run_id,
                task,
                attempt,
                state_dir: p.path("--state-dir"),
            })
        }
        "prune-logs" => {
            let p = split(
                rest,
                &Spec {
                    valued: &["--older-than-days", "--state-dir"],
                    flags: &[],
                },
            )?;
            if let Some(extra) = p.positionals.first() {
                return Err(usage(format!("unexpected argument `{extra}`")));
            }
            let older_than_days = days(&p, "--older-than-days")?
                .ok_or_else(|| usage("prune-logs needs --older-than-days N"))?;
            Ok(Command::PruneLogs {
                older_than_days,
                state_dir: p.path("--state-dir"),
            })
        }
        "worker" => {
            let p = split(
                rest,
                &Spec {
                    valued: &[
                        "--parallel",
                        "--pool",
                        "--bundle",
                        "--drain-seconds",
                        "--container-backend",
                        "--container-cli",
                        "--kube-namespace",
                        "--state-dir",
                    ],
                    flags: &[],
                },
            )?;
            if let Some(extra) = p.positionals.first() {
                return Err(usage(format!("unexpected argument `{extra}`")));
            }
            Ok(Command::Worker {
                parallel: parallel(&p)?,
                pools: pools(&p)?,
                bundle: bundle(&p)?,
                drain_seconds: drain_seconds(&p)?.unwrap_or(DEFAULT_WORKER_DRAIN_SECONDS),
                container: container_args(&p)?,
                state_dir: p.path("--state-dir"),
            })
        }
        "workers" => {
            let p = split(
                rest,
                &Spec {
                    valued: &["--state-dir"],
                    flags: &[],
                },
            )?;
            if let Some(extra) = p.positionals.first() {
                return Err(usage(format!("unexpected argument `{extra}`")));
            }
            Ok(Command::Workers {
                state_dir: p.path("--state-dir"),
            })
        }
        "prune-history" => {
            let p = split(
                rest,
                &Spec {
                    valued: &["--older-than-days", "--state-dir"],
                    flags: &["--dry-run"],
                },
            )?;
            if let Some(extra) = p.positionals.first() {
                return Err(usage(format!("unexpected argument `{extra}`")));
            }
            let older_than_days = days(&p, "--older-than-days")?
                .ok_or_else(|| usage("prune-history needs --older-than-days N"))?;
            Ok(Command::PruneHistory {
                older_than_days,
                dry_run: p.flag("--dry-run"),
                state_dir: p.path("--state-dir"),
            })
        }
        "backfill" => {
            let p = split(
                rest,
                &Spec {
                    valued: &["--from", "--to", "--max-runs", "--state-dir"],
                    flags: &["--dry-run"],
                },
            )?;
            let workflow = exactly_one(&p, "backfill", "a WORKFLOW")?;
            let from = p
                .value("--from")
                .ok_or_else(|| usage("backfill needs --from TIMESTAMP"))?
                .to_owned();
            let to = p
                .value("--to")
                .ok_or_else(|| usage("backfill needs --to TIMESTAMP"))?
                .to_owned();
            let max_runs = p
                .value("--max-runs")
                .map(|v| {
                    v.parse::<u32>()
                        .ok()
                        .filter(|n| (1..=rustflow_scheduler::MAX_BACKFILL_RUNS).contains(n))
                        .ok_or_else(|| {
                            usage(format!(
                                "--max-runs must be a number from 1 to {}",
                                rustflow_scheduler::MAX_BACKFILL_RUNS
                            ))
                        })
                })
                .transpose()?;
            Ok(Command::Backfill {
                workflow,
                from,
                to,
                max_runs,
                dry_run: p.flag("--dry-run"),
                state_dir: p.path("--state-dir"),
            })
        }
        "variable" => {
            let p = split(
                rest,
                &Spec {
                    valued: &["--state-dir"],
                    flags: &[],
                },
            )?;
            let words: Vec<&str> = p.positionals.iter().map(String::as_str).collect();
            let action = match words.as_slice() {
                ["list"] => VariableAction::List,
                ["set", name, value] => VariableAction::Set {
                    name: (*name).to_owned(),
                    value: (*value).to_owned(),
                },
                ["delete", name] => VariableAction::Delete {
                    name: (*name).to_owned(),
                },
                ["set", ..] => return Err(usage("variable set needs NAME VALUE")),
                ["delete", ..] => return Err(usage("variable delete needs NAME")),
                ["list", ..] => return Err(usage("variable list takes no other arguments")),
                [other, ..] => {
                    return Err(usage(format!(
                        "variable needs list, set NAME VALUE or delete NAME, not `{}`",
                        other.escape_default()
                    )));
                }
                _ => return Err(usage("variable needs list, set NAME VALUE or delete NAME")),
            };
            Ok(Command::Variable {
                action,
                state_dir: p.path("--state-dir"),
            })
        }
        "dataset" => {
            let p = split(
                rest,
                &Spec {
                    valued: &["--state-dir"],
                    flags: &[],
                },
            )?;
            let words: Vec<&str> = p.positionals.iter().map(String::as_str).collect();
            let action = match words.as_slice() {
                ["update", name] => DatasetAction::Update {
                    name: (*name).to_owned(),
                },
                ["update", ..] => return Err(usage("dataset update needs NAME")),
                [other, ..] => {
                    return Err(usage(format!(
                        "dataset needs update NAME, not `{}`",
                        other.escape_default()
                    )));
                }
                _ => return Err(usage("dataset needs update NAME")),
            };
            Ok(Command::Dataset {
                action,
                state_dir: p.path("--state-dir"),
            })
        }
        "token" => {
            let p = split(
                rest,
                &Spec {
                    valued: &[
                        "--role",
                        "--expires-at",
                        "--state-dir",
                        "--limit",
                        "--scope",
                        "--project",
                    ],
                    flags: &[],
                },
            )?;
            let words: Vec<&str> = p.positionals.iter().map(String::as_str).collect();
            let limit = match p.value("--limit") {
                None => None,
                Some(text) => Some(
                    text.parse::<u32>()
                        .ok()
                        .filter(|n| (1..=1000).contains(n))
                        .ok_or_else(|| usage("--limit must be an integer from 1 to 1000"))?,
                ),
            };
            let expires_at = parse_expires_at(&p)?;
            let scopes = token_scopes(&p)?;
            let projects = token_projects(&p)?;
            let action = match words.as_slice() {
                ["list"] => TokenAction::List,
                ["create", name] => {
                    let role = p
                        .value("--role")
                        .ok_or_else(|| usage("token create needs --role admin|operator|viewer"))?;
                    let role = Role::parse(role).ok_or_else(|| {
                        usage(format!(
                            "--role must be admin, operator or viewer, not `{}`",
                            role.escape_default()
                        ))
                    })?;
                    TokenAction::Create {
                        name: (*name).to_owned(),
                        role,
                        expires_at,
                        scopes,
                        projects,
                    }
                }
                ["rotate", name] => TokenAction::Rotate {
                    name: (*name).to_owned(),
                    expires_at,
                },
                ["role", name] => {
                    let role = p
                        .value("--role")
                        .ok_or_else(|| usage("token role needs --role admin|operator|viewer"))?;
                    let role = Role::parse(role).ok_or_else(|| {
                        usage(format!(
                            "--role must be admin, operator or viewer, not `{}`",
                            role.escape_default()
                        ))
                    })?;
                    TokenAction::Role {
                        name: (*name).to_owned(),
                        role,
                    }
                }
                ["rename", name, new_name] => TokenAction::Rename {
                    name: (*name).to_owned(),
                    new_name: (*new_name).to_owned(),
                },
                ["revoke", name] => TokenAction::Revoke {
                    name: (*name).to_owned(),
                },
                ["audit"] => TokenAction::Audit { name: None, limit },
                ["audit", name] => TokenAction::Audit {
                    name: Some((*name).to_owned()),
                    limit,
                },
                ["create", ..] => return Err(usage("token create needs NAME")),
                ["rotate", ..] => return Err(usage("token rotate needs NAME")),
                ["role", ..] => return Err(usage("token role needs NAME")),
                ["rename", ..] => return Err(usage("token rename needs NAME and NEW_NAME")),
                ["revoke", ..] => return Err(usage("token revoke needs NAME")),
                ["list", ..] => return Err(usage("token list takes no other arguments")),
                ["audit", ..] => return Err(usage("token audit takes at most one NAME")),
                [other, ..] => {
                    return Err(usage(format!(
                        "token needs list, create NAME --role ROLE, rotate NAME, role NAME \
                         --role ROLE, rename NAME NEW_NAME, revoke NAME or audit [NAME], not `{}`",
                        other.escape_default()
                    )));
                }
                _ => {
                    return Err(usage(
                        "token needs list, create NAME --role ROLE, rotate NAME, role NAME \
                         --role ROLE, rename NAME NEW_NAME, revoke NAME or audit [NAME]",
                    ));
                }
            };
            if limit.is_some() && !matches!(action, TokenAction::Audit { .. }) {
                return Err(usage("--limit is only valid for token audit"));
            }
            if expires_at.is_some()
                && !matches!(
                    action,
                    TokenAction::Create { .. } | TokenAction::Rotate { .. }
                )
            {
                return Err(usage(
                    "--expires-at is only valid for token create and token rotate",
                ));
            }
            if p.values.iter().any(|(n, _)| *n == "--scope")
                && !matches!(action, TokenAction::Create { .. })
            {
                return Err(usage("--scope is only valid for token create"));
            }
            if p.values.iter().any(|(n, _)| *n == "--project")
                && !matches!(action, TokenAction::Create { .. })
            {
                return Err(usage("--project is only valid for token create"));
            }
            Ok(Command::Token {
                action,
                state_dir: p.path("--state-dir"),
            })
        }
        "export" => {
            let p = split(
                rest,
                &Spec {
                    valued: &["--out", "--state-dir"],
                    flags: &[],
                },
            )?;
            let run_id = exactly_one(&p, "export", "a RUN_ID")?;
            let out = p
                .path("--out")
                .ok_or_else(|| usage("export needs --out DIR"))?;
            Ok(Command::Export {
                run_id,
                out,
                state_dir: p.path("--state-dir"),
            })
        }
        other => Err(usage(format!(
            "unknown command `{other}`; run `rustflow help` for usage"
        ))),
    }?;
    Ok(Invocation {
        command,
        log_retention_days,
        history_retention_days,
        execution,
    })
}

/// The state directory: `--state-dir`, else a non-empty `$RUSTFLOW_HOME`,
/// else `./.rustflow`.
pub fn resolve_state_dir(flag: Option<PathBuf>, env: Option<&str>) -> PathBuf {
    match (flag, env) {
        (Some(p), _) => p,
        (None, Some(e)) if !e.is_empty() => PathBuf::from(e),
        _ => PathBuf::from(".rustflow"),
    }
}
