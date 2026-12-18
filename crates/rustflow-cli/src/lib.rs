//! The `rustflow` command-line interface (RF-007).
//!
//! `validate`, `run`, `serve`, `status`, `cancel` and `logs`. See
//! `specs/RF-007-cli-and-api.md`.

mod args;
mod commands;

use std::process::ExitCode;

pub use args::{
    Command, DEFAULT_BIND, HELP, MAX_LIMIT, MAX_PARALLEL, UsageError, parse_args, resolve_state_dir,
};

/// Run the command line `args` (without the program name) and return the
/// process exit code. Messages go to standard error, results to standard
/// output.
pub fn run(args: &[String]) -> ExitCode {
    let command = match parse_args(args) {
        Ok(c) => c,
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
            key,
            parallel,
            state_dir,
        } => commands::run(&file, key.as_deref(), parallel, state_dir),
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
            state_dir,
        ),
        Command::Status {
            run_id,
            workflow,
            limit,
            state_dir,
        } => commands::status(run_id.as_deref(), workflow.as_deref(), limit, state_dir),
        Command::Cancel { run_id, state_dir } => commands::cancel(&run_id, state_dir),
        Command::Logs {
            run_id,
            task,
            attempt,
            state_dir,
        } => commands::logs(&run_id, task.as_deref(), attempt, state_dir),
    };
    match outcome {
        Ok(code) => code,
        Err(f) => {
            eprintln!("rustflow: {}", f.message);
            ExitCode::from(f.code)
        }
    }
}
