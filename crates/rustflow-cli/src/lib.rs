//! The `rustflow` command-line interface (RF-007).
//!
//! `validate`, `run`, `serve`, `status`, `cancel` and `logs`. See
//! `specs/RF-007-cli-and-api.md`. RF-008 adds `prune-logs`, `export` and
//! `serve --log-retention-days` (`specs/RF-008-logs-and-dashboard.md`).

mod args;
mod commands;
mod container;
mod log;

use std::process::ExitCode;

pub use container::{Backend, CONTAINER_RUN, container_run};

pub use args::{
    Command, ContainerArgs, DEFAULT_BIND, DEFAULT_WORKER_DRAIN_SECONDS, DatasetAction, Execution,
    HELP, Invocation, MAX_DRAIN_SECONDS, MAX_LIMIT, MAX_PARALLEL, MAX_RETENTION_DAYS, TokenAction,
    UsageError, VariableAction, parse_args, parse_invocation, resolve_state_dir,
};

/// Hidden first argument that makes `rustflow` the task launcher: `rustflow
/// __exec-task PROGRAM [ARGS...]` clears the signal mask and `exec`s
/// `PROGRAM`, so task processes do not inherit the `SIGINT`/`SIGTERM` block
/// that `run` and `serve` use to wait for signals.
pub const EXEC_TASK: &str = "__exec-task";

/// The task launcher (see [`EXEC_TASK`]); `args` is `PROGRAM [ARGS...]`.
/// Returns only if the program could not be started, with exit code 127.
pub fn exec_task(args: &[String]) -> ExitCode {
    let Some((program, rest)) = args.split_first() else {
        eprintln!("rustflow: {EXEC_TASK} needs a program");
        return ExitCode::from(127);
    };
    let e = rustflow_executor::exec_task(program, rest);
    eprintln!("{program}: {e}");
    ExitCode::from(127)
}

/// Run the command line `args` (without the program name) and return the
/// process exit code. Messages go to standard error, results to standard
/// output.
pub fn run(args: &[String]) -> ExitCode {
    let Invocation {
        command,
        log_retention_days,
        history_retention_days,
        execution,
    } = match parse_invocation(args) {
        Ok(i) => i,
        Err(e) => {
            eprintln!("rustflow: {e}");
            return ExitCode::from(commands::USAGE);
        }
    };
    let outcome = match command {
        Command::Version => {
            println!("rustflow {}", env!("CARGO_PKG_VERSION"));
            Ok(ExitCode::SUCCESS)
        }
        Command::Help => {
            print!("{HELP}");
            Ok(ExitCode::SUCCESS)
        }
        Command::Validate { files } => commands::validate(&files),
        Command::Run {
            file,
            params,
            key,
            parallel,
            state_dir,
        } => commands::run(
            &file,
            &params,
            key.as_deref(),
            parallel,
            execution.container.as_ref(),
            state_dir,
        ),
        Command::Serve {
            pipelines,
            bind,
            allow_remote,
            token_file,
            parallel,
            state_dir,
        } => commands::serve(
            &pipelines,
            bind,
            allow_remote,
            token_file.as_deref(),
            parallel,
            commands::ServeOptions {
                retention: commands::Retention {
                    log_days: log_retention_days,
                    history_days: history_retention_days,
                },
                execution,
            },
            state_dir,
        ),
        Command::Status {
            run_id,
            workflow,
            limit,
            state_dir,
        } => commands::status(run_id.as_deref(), workflow.as_deref(), limit, state_dir),
        Command::Cancel { run_id, state_dir } => commands::cancel(&run_id, state_dir),
        Command::Db { upgrade, state_dir } => commands::db(upgrade, state_dir),
        Command::Logs {
            run_id,
            task,
            attempt,
            state_dir,
        } => commands::logs(&run_id, task.as_deref(), attempt, state_dir),
        Command::PruneLogs {
            older_than_days,
            state_dir,
        } => commands::prune_logs(older_than_days, state_dir),
        Command::Worker {
            parallel,
            pools,
            bundle,
            drain_seconds,
            container,
            state_dir,
        } => commands::worker(parallel, pools, bundle, drain_seconds, container, state_dir),
        Command::PruneHistory {
            older_than_days,
            dry_run,
            state_dir,
        } => commands::prune_history(older_than_days, dry_run, state_dir),
        Command::Backfill {
            workflow,
            from,
            to,
            max_runs,
            dry_run,
            state_dir,
        } => commands::backfill(&workflow, &from, &to, max_runs, dry_run, state_dir),
        Command::Export {
            run_id,
            out,
            state_dir,
        } => commands::export(&run_id, &out, state_dir),
        Command::Variable { action, state_dir } => commands::variable(&action, state_dir),
        Command::Token { action, state_dir } => commands::token(&action, state_dir),
        Command::Workers { state_dir } => commands::workers(state_dir),
        Command::Dataset { action, state_dir } => commands::dataset(&action, state_dir),
    };
    match outcome {
        Ok(code) => code,
        Err(f) => {
            // A JSON line too when serve or worker chose JSON logs.
            log::line(true, &format!("rustflow: {}", f.message));
            ExitCode::from(f.code)
        }
    }
}
