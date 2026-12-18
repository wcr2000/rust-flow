//! RF-007 review follow-ups for the launcher (specs/RF-004-local-executor.md,
//! section "Launcher"): a launcher that cannot start is named in the error,
//! and relative `PATH` entries are taken relative to the task's `cwd`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::ffi::OsString;

use rustflow_executor::{CancelToken, Executor, OutputChunk, ProcessEnd, ProcessSpec};

fn run_through(launcher: Vec<OsString>, spec: ProcessSpec) -> ProcessEnd {
    let exec = Executor::new(1).with_launcher(launcher);
    exec.spawn(spec, CancelToken::new(), Box::new(|_: OutputChunk| {}))
        .join()
        .end
}

fn spec(argv: &[&str]) -> ProcessSpec {
    ProcessSpec::new(argv.iter().map(|s| (*s).to_owned()).collect())
}

#[test]
fn a_launcher_that_cannot_start_is_named_in_the_spawn_failure() {
    let launcher = vec![OsString::from("/nonexistent/rustflow-launcher")];
    match run_through(launcher, spec(&["true"])) {
        ProcessEnd::SpawnFailed(message) => {
            assert!(message.starts_with("true: "), "{message}");
            assert!(
                message.contains("task launcher /nonexistent/rustflow-launcher"),
                "{message}"
            );
        }
        other => panic!("expected a spawn failure, got {other:?}"),
    }
}

#[test]
fn a_relative_path_entry_is_resolved_in_the_working_directory() {
    let dir = std::env::temp_dir().join(format!("rustflow-launcher-rel-{}", std::process::id()));
    std::fs::create_dir_all(dir.join("bin")).unwrap();
    std::fs::copy("/bin/true", dir.join("bin").join("true-rel")).unwrap();
    let mut s = spec(&["true-rel"]);
    s.cwd = Some(dir.clone());
    s.env.insert("PATH".into(), "/nonexistent:bin".into());
    let shell: Vec<OsString> = ["/bin/sh", "-c", "exec \"$@\"", "launcher"]
        .iter()
        .map(OsString::from)
        .collect();
    let end = run_through(shell, s);
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(end, ProcessEnd::Exited(0));
}
