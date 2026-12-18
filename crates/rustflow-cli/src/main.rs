//! `rustflow` command-line entry point.
//!
//! Status: placeholder. Commands are tracked under RF-007 in the roadmap.

use std::process::ExitCode;

fn main() -> ExitCode {
    let version = env!("CARGO_PKG_VERSION");
    match std::env::args().nth(1).as_deref() {
        Some("--version") | Some("-V") => {
            println!("rustflow {version}");
            ExitCode::SUCCESS
        }
        _ => {
            eprintln!(
                "rustflow {version} (pre-alpha): no commands are implemented yet; see RF-007"
            );
            ExitCode::from(2)
        }
    }
}
