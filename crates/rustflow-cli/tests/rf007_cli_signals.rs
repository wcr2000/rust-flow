//! RF-007: tasks started by the `rustflow` binary do not inherit the blocked
//! `SIGINT`/`SIGTERM` that `run` and `serve` use to wait for signals, so
//! stopping a task sends a `SIGTERM` the task actually receives.
//! See specs/RF-007-cli-and-api.md, section Stopping.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;
use std::process::{Command, Output};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_rustflow");

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "rustflow-{tag}-{}-{}",
            std::process::id(),
            rustflow_core::random_hex(4)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn write(&self, name: &str, text: &str) -> String {
        let p = self.0.join(name);
        std::fs::write(&p, text).unwrap();
        p.display().to_string()
    }
    fn state(&self) -> String {
        self.0.join("state").display().to_string()
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn rustflow(args: &[&str]) -> Output {
    Command::new(BIN)
        .args(args)
        .env_remove("RUSTFLOW_HOME")
        .env_remove("RUSTFLOW_LOG_FORMAT")
        .output()
        .unwrap()
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

fn run_id(out: &Output) -> String {
    text(&out.stdout)
        .lines()
        .next()
        .and_then(|l| l.strip_prefix("run "))
        .expect("run line")
        .to_owned()
}

#[cfg(target_os = "linux")]
#[test]
fn a_task_starts_with_no_blocked_or_ignored_signals() {
    let t = TempDir::new("mask");
    let file = t.write(
        "mask.yaml",
        "version: 1\nname: mask\ntasks:\n  m:\n    command: [grep, -E, '^Sig(Blk|Ign)', /proc/self/status]\n",
    );
    let state = t.state();
    let out = rustflow(&["run", &file, "--state-dir", &state]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out.stderr));
    let logs = rustflow(&["logs", &run_id(&out), "--state-dir", &state]);
    let logs = text(&logs.stdout);
    assert!(logs.contains("SigBlk:\t0000000000000000"), "{logs}");
    assert!(logs.contains("SigIgn:\t0000000000000000"), "{logs}");
}

#[test]
fn a_timed_out_task_is_stopped_by_sigterm_without_waiting_for_the_grace_period() {
    // The task writes a marker from its own TERM trap and exits on it. The
    // marker is the proof that the stop was a SIGTERM: a stop that skipped to
    // the SIGKILL after the 5 s grace period would never let the trap run.
    // The wall clock is only a hang guard, because the binary's start time
    // under parallel test load is not bounded (B10).
    let t = TempDir::new("term");
    let marker = t.0.join("term.seen");
    let script = format!(
        "trap 'echo term > {}; exit 0' TERM; sleep 30 & wait $!",
        marker.display()
    );
    let file = t.write(
        "slow.yaml",
        &format!(
            "version: 1\nname: slow\ntasks:\n  s:\n    command: [sh, -c, \"{script}\"]\n    timeout_seconds: 1\n"
        ),
    );
    let state = t.state();
    let started = Instant::now();
    let out = rustflow(&["run", &file, "--state-dir", &state]);
    let took = started.elapsed();
    assert_eq!(out.status.code(), Some(1), "{}", text(&out.stdout));
    assert!(
        text(&out.stdout).contains("s failed"),
        "{}",
        text(&out.stdout)
    );
    assert_eq!(
        std::fs::read_to_string(&marker).unwrap_or_default().trim(),
        "term",
        "the task's TERM trap must run before the SIGKILL grace period"
    );
    assert!(took < Duration::from_secs(60), "took {took:?}");
}

#[test]
fn a_missing_program_is_still_reported_as_not_started() {
    let t = TempDir::new("missing");
    let file = t.write(
        "missing.yaml",
        "version: 1\nname: missing\ntasks:\n  m:\n    command: [rustflow-no-such-program]\n",
    );
    let state = t.state();
    let out = rustflow(&["run", &file, "--state-dir", &state]);
    assert_eq!(out.status.code(), Some(1));
    let logs = text(&rustflow(&["logs", &run_id(&out), "--state-dir", &state]).stdout);
    assert!(
        logs.contains("rustflow-no-such-program: No such file or directory"),
        "{logs}"
    );
}
