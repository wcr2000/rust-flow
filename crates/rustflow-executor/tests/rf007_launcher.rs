//! RF-007 addition to the RF-004 executor: starting processes through a
//! launcher that `exec`s the task's program. See
//! specs/RF-004-local-executor.md, section "Launcher".

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::ffi::OsString;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rustflow_executor::{
    CancelToken, ChunkData, Executor, OutputChunk, ProcessEnd, ProcessOutcome, ProcessSpec, Stream,
};

/// A launcher written in shell: it replaces itself with the task's program.
fn shell_launcher() -> Vec<OsString> {
    ["/bin/sh", "-c", "exec \"$@\"", "launcher"]
        .iter()
        .map(OsString::from)
        .collect()
}

fn run_through(launcher: Vec<OsString>, spec: ProcessSpec) -> (ProcessOutcome, String) {
    let exec = Executor::new(1).with_launcher(launcher);
    let out = Arc::new(Mutex::new(Vec::new()));
    let sink_out = Arc::clone(&out);
    let handle = exec.spawn(
        spec,
        CancelToken::new(),
        Box::new(move |c: OutputChunk| {
            if let (Stream::Stdout, ChunkData::Bytes(b)) = (c.stream, c.data) {
                sink_out.lock().unwrap().extend(b);
            }
        }),
    );
    let outcome = handle.join();
    let text = String::from_utf8(out.lock().unwrap().clone()).unwrap();
    (outcome, text)
}

fn spec(argv: &[&str]) -> ProcessSpec {
    ProcessSpec::new(argv.iter().map(|s| (*s).to_owned()).collect())
}

#[test]
fn a_launched_program_gets_its_own_argv_and_env_and_the_same_process() {
    let mut s = spec(&["sh", "-c", "echo \"$0|$1|$X|$$\"; ps -o pid= -p $$", "a b"]);
    s.argv.push("second".into());
    s.env.insert("X".into(), "value".into());
    let (outcome, text) = run_through(shell_launcher(), s);
    assert_eq!(outcome.end, ProcessEnd::Exited(0), "{text}");
    let mut lines = text.lines();
    let first: Vec<&str> = lines.next().unwrap().split('|').collect();
    assert_eq!(&first[..3], &["a b", "second", "value"], "{text}");
    let pid_from_ps = lines.next().unwrap().trim();
    assert_eq!(first[3], pid_from_ps, "exec kept the process");
}

#[test]
fn missing_or_non_executable_programs_are_still_spawn_failures() {
    for argv in [
        &["/nonexistent/rustflow-test-program"][..],
        &["rustflow-test-program-not-on-path"],
        &["/etc/hostname"],
        &["/"],
    ] {
        let (outcome, _) = run_through(shell_launcher(), spec(argv));
        assert!(
            matches!(&outcome.end, ProcessEnd::SpawnFailed(m) if m.starts_with(argv[0])),
            "{argv:?}: {outcome:?}"
        );
    }
}

#[test]
fn a_relative_program_is_found_from_the_working_directory_or_path() {
    let mut s = spec(&["./true-copy"]);
    let dir = std::env::temp_dir().join(format!("rustflow-launcher-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::copy("/bin/true", dir.join("true-copy")).unwrap();
    s.cwd = Some(dir.clone());
    assert_eq!(
        run_through(shell_launcher(), s).0.end,
        ProcessEnd::Exited(0)
    );

    let mut s = spec(&["true-copy"]);
    s.env
        .insert("PATH".into(), format!("/nonexistent:{}", dir.display()));
    assert_eq!(
        run_through(shell_launcher(), s).0.end,
        ProcessEnd::Exited(0)
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_launched_process_is_stopped_and_timed_out_like_a_direct_one() {
    let mut s = spec(&["sleep", "30"]);
    s.timeout = Some(Duration::from_millis(300));
    let started = Instant::now();
    let (outcome, _) = run_through(shell_launcher(), s);
    assert_eq!(outcome.end, ProcessEnd::TimedOut);
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "SIGTERM reached the program ({:?})",
        started.elapsed()
    );
}
