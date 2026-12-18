//! Command-line parsing (ADR-006: a small parser of our own, no framework).

use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;

/// Default `serve --bind` address.
pub const DEFAULT_BIND: &str = "127.0.0.1:8080";
/// Largest `--parallel`.
pub const MAX_PARALLEL: usize = 256;
/// Largest `--limit`.
pub const MAX_LIMIT: u32 = 1000;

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
  rustflow run FILE [--key TOKEN] [--parallel N] [--state-dir DIR]
  rustflow serve --pipelines DIR [--bind IP:PORT] [--allow-remote]
                 [--token-file FILE] [--parallel N] [--state-dir DIR]
  rustflow status [RUN_ID] [--workflow NAME] [--limit N] [--state-dir DIR]
  rustflow cancel RUN_ID [--state-dir DIR]
  rustflow logs RUN_ID [--task TASK [--attempt N]] [--state-dir DIR]
  rustflow --version | help

Commands:
  validate  check pipeline files without touching any state
  run       create a manual run and execute it in the foreground
  serve     load pipelines, run schedules and serve the HTTP API
  status    show recent runs, or one run and its tasks
  cancel    request cancellation of a run
  logs      print the captured output of a run's tasks

The state directory is --state-dir, else $RUSTFLOW_HOME, else ./.rustflow.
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
            if out.values.iter().any(|(n, _)| *n == known) {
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

/// Parse the arguments after the program name.
pub fn parse_args(args: &[String]) -> Result<Command, UsageError> {
    let Some((first, rest)) = args.split_first() else {
        return Err(usage("missing command; run `rustflow help` for usage"));
    };
    match first.as_str() {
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
                    valued: &["--key", "--parallel", "--state-dir"],
                    flags: &[],
                },
            )?;
            Ok(Command::Run {
                file: exactly_one(&p, "run", "a pipeline FILE")?.into(),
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
                        "--state-dir",
                    ],
                    flags: &["--allow-remote"],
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
        other => Err(usage(format!(
            "unknown command `{other}`; run `rustflow help` for usage"
        ))),
    }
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
