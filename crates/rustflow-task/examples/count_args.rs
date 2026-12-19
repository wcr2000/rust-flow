//! A native task: counts its arguments and reports the count as output.
//!
//! ```yaml
//! tasks:
//!   count:
//!     command: [/opt/tasks/count_args, a, b, c]
//! ```

use std::process::ExitCode;

use rustflow_task::{Json, TaskContext};

fn main() -> ExitCode {
    rustflow_task::run(|ctx: &TaskContext| {
        let n = std::env::args().skip(1).count();
        println!(
            "{} attempt {} counted {n} arguments",
            ctx.task_id, ctx.attempt
        );
        Ok(Some(Json::parse(&format!("{{\"count\": {n}}}"))?))
    })
}
