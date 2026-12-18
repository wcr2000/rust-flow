//! `rustflow` command-line entry point. See the `rustflow_cli` library.

use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    rustflow_cli::run(&args)
}
