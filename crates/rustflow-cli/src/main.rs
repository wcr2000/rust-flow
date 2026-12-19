//! `rustflow` command-line entry point. See the `rustflow_cli` library.

use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some(rustflow_cli::EXEC_TASK) {
        return rustflow_cli::exec_task(&args[1..]);
    }
    if args.first().map(String::as_str) == Some(rustflow_cli::CONTAINER_RUN) {
        return rustflow_cli::container_run(&args[1..]);
    }
    rustflow_cli::run(&args)
}
