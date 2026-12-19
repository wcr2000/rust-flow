//! RF-115: `rustflow run` with `max_active_runs`: a run that has to wait
//! says so, and one interrupted before it started is canceled so it does
//! not hold up later runs. See specs/RF-115-concurrency-and-defaults.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Child, ChildStderr, ChildStdout, Command, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_rustflow");

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!("rustflow-{tag}-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn cmd(args: &[&str]) -> Command {
    let mut c = Command::new(BIN);
    c.args(args)
        .env_remove("RUSTFLOW_HOME")
        .env_remove("RUSTFLOW_LOG_FORMAT")
        .env_remove("RUSTFLOW_API_TOKEN");
    c
}

fn read_lines<R: std::io::Read + Send + 'static>(r: R) -> Receiver<String> {
    let (tx, rx) = channel();
    std::thread::spawn(move || {
        for line in BufReader::new(r).lines() {
            let Ok(l) = line else { break };
            if tx.send(l).is_err() {
                break;
            }
        }
    });
    rx
}

fn out(child: &mut Child) -> Receiver<String> {
    let s: ChildStdout = child.stdout.take().unwrap();
    read_lines(s)
}

fn err(child: &mut Child) -> Receiver<String> {
    let s: ChildStderr = child.stderr.take().unwrap();
    read_lines(s)
}

fn wait_line(rx: &Receiver<String>, pred: impl Fn(&str) -> bool, what: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match rx.recv_timeout(left) {
            Ok(l) if pred(&l) => return l,
            Ok(_) => {}
            Err(e) => panic!("no line for {what}: {e}"),
        }
    }
}

fn wait_exit(child: &mut Child) -> i32 {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(st) = child.try_wait().unwrap() {
            return st.code().unwrap_or(-1);
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            panic!("child did not exit");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn term(child: &Child) {
    let st = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(st.success());
}

const SERIAL: &str = "version: 1\nname: serial\nmax_active_runs: 1\ntasks:\n  wait:\n    command: [sleep, '30']\n    idempotent: true\n";

#[test]
fn a_second_run_says_it_waits_and_is_canceled_when_interrupted() {
    let d = TempDir::new("rf115-cli");
    let p = d.path("serial.yaml");
    std::fs::write(&p, SERIAL).unwrap();
    let state = d.path("state").display().to_string();
    let file = p.to_str().unwrap();

    let mut first = cmd(&["run", file, "--state-dir", &state])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let first_out = out(&mut first);
    wait_line(&first_out, |l| l.contains("running"), "first task started");

    let mut second = cmd(&["run", file, "--state-dir", &state])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let second_out = out(&mut second);
    let second_err = err(&mut second);
    let second_id = wait_line(&second_out, |l| l.starts_with("run "), "second run id")
        .trim_start_matches("run ")
        .to_owned();
    let said = wait_line(
        &second_err,
        |l| l.contains("waiting to start"),
        "waiting message",
    );
    assert!(said.contains("max_active_runs 1"), "{said}");

    term(&second);
    assert_eq!(wait_exit(&mut second), 1);
    let s = cmd(&["status", &second_id, "--state-dir", &state])
        .output()
        .unwrap();
    let status = String::from_utf8_lossy(&s.stdout);
    assert!(status.contains("canceled"), "{status}");

    term(&first);
    assert_eq!(wait_exit(&mut first), 1);
}
