//! RF-118 end to end with the real binary: `prune-history` and
//! `serve --history-retention-days`. See specs/RF-118-history-retention.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::sync::mpsc::channel;
use std::time::{Duration, Instant};

use rustflow_cli::{Command as Parsed, parse_invocation};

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
    fn state(&self) -> String {
        self.path("state").display().to_string()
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

fn rustflow(args: &[&str]) -> Output {
    cmd(args).output().unwrap()
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

fn args(a: &[&str]) -> Vec<String> {
    a.iter().map(|s| (*s).to_owned()).collect()
}

const PIPELINE: &str = "version: 1\nname: small\ntasks:\n  a:\n    command: [sh, -c, 'echo hi']\n";

/// Run the pipeline in the foreground; returns the run ID.
fn run_once(d: &TempDir) -> String {
    let p = d.path("dags/small.yaml");
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(&p, PIPELINE).unwrap();
    let o = rustflow(&["run", p.to_str().unwrap(), "--state-dir", &d.state()]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    text(&o.stdout)
        .lines()
        .next()
        .unwrap()
        .trim_start_matches("run ")
        .to_owned()
}

/// Move the run's end time `days` into the past, directly in the database.
fn age_run(d: &TempDir, run_id: &str, days: i64) {
    let conn = rusqlite::Connection::open(d.path("state/rustflow.db")).unwrap();
    let n = conn
        .execute(
            "UPDATE run SET ended_at = ended_at - ?2 WHERE run_id = ?1",
            rusqlite::params![run_id, days * 86_400_000],
        )
        .unwrap();
    assert_eq!(n, 1);
}

fn status_of(d: &TempDir, run_id: &str) -> Output {
    rustflow(&["status", run_id, "--state-dir", &d.state()])
}

#[test]
fn prune_history_parses_its_options() {
    let inv = parse_invocation(&args(&[
        "prune-history",
        "--older-than-days",
        "90",
        "--dry-run",
    ]))
    .unwrap();
    assert_eq!(
        inv.command,
        Parsed::PruneHistory {
            older_than_days: 90,
            dry_run: true,
            state_dir: None,
        }
    );
    assert!(parse_invocation(&args(&["prune-history"])).is_err());
    assert!(parse_invocation(&args(&["prune-history", "--older-than-days", "0"])).is_err());
    assert!(parse_invocation(&args(&["prune-history", "--older-than-days", "7", "x"])).is_err());
    let serve = parse_invocation(&args(&[
        "serve",
        "--pipelines",
        "d",
        "--history-retention-days",
        "30",
    ]))
    .unwrap();
    assert_eq!(serve.history_retention_days, Some(30));
    assert!(
        parse_invocation(&args(&[
            "serve",
            "--pipelines",
            "d",
            "--history-retention-days",
            "36501",
        ]))
        .is_err()
    );
}

#[test]
fn prune_history_deletes_old_runs_and_keeps_the_newest() {
    let d = TempDir::new("rf118-prune");
    let old1 = run_once(&d);
    let old2 = run_once(&d);
    let newest = run_once(&d);
    age_run(&d, &old1, 10);
    age_run(&d, &old2, 10);
    age_run(&d, &newest, 10);

    let dry = rustflow(&[
        "prune-history",
        "--older-than-days",
        "7",
        "--dry-run",
        "--state-dir",
        &d.state(),
    ]);
    assert_eq!(dry.status.code(), Some(0), "{}", text(&dry.stderr));
    let msg = text(&dry.stdout);
    assert!(
        msg.starts_with("would delete 2 runs, 2 task instances, 0 hook instances, 2 attempts, "),
        "{msg}"
    );
    assert_eq!(status_of(&d, &old1).status.code(), Some(0));

    let o = rustflow(&[
        "prune-history",
        "--older-than-days",
        "7",
        "--state-dir",
        &d.state(),
    ]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    let real = text(&o.stdout);
    assert_eq!(
        real.trim_start_matches("deleted "),
        msg.trim_start_matches("would delete ")
    );
    assert_eq!(status_of(&d, &old1).status.code(), Some(1));
    assert_eq!(status_of(&d, &old2).status.code(), Some(1));
    assert_eq!(status_of(&d, &newest).status.code(), Some(0));

    let again = rustflow(&[
        "prune-history",
        "--older-than-days",
        "7",
        "--state-dir",
        &d.state(),
    ]);
    assert_eq!(
        text(&again.stdout),
        "deleted 0 runs, 0 task instances, 0 hook instances, 0 attempts, 0 events, 0 outputs, 0 output chunks, 0 dataset events\n"
    );
}

#[test]
fn serve_deletes_old_history_at_start() {
    let d = TempDir::new("rf118-serve");
    let old = run_once(&d);
    let _newest = run_once(&d);
    age_run(&d, &old, 40);
    let mut child = cmd(&[
        "serve",
        "--pipelines",
        d.path("dags").to_str().unwrap(),
        "--bind",
        "127.0.0.1:0",
        "--state-dir",
        &d.state(),
        "--history-retention-days",
        "30",
    ])
    .stdout(Stdio::piped())
    .stderr(Stdio::null())
    .spawn()
    .unwrap();
    let out = child.stdout.take().unwrap();
    let (tx, rx) = channel();
    std::thread::spawn(move || {
        for line in BufReader::new(out).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    let deadline = Instant::now() + Duration::from_secs(20);
    let line = loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match rx.recv_timeout(left) {
            Ok(l) if l.starts_with("deleted ") => break l,
            Ok(_) => {}
            Err(e) => panic!("no history line: {e}"),
        }
    };
    assert!(
        line.starts_with("deleted 1 runs, 1 task instances, 0 hook instances, "),
        "{line}"
    );
    let st = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(st.success());
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert_eq!(status.code(), Some(0));
            break;
        }
        assert!(Instant::now() < deadline, "serve did not stop");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(status_of(&d, &old).status.code(), Some(1));
}

#[test]
fn help_lists_prune_history() {
    let h = text(&rustflow(&["help"]).stdout);
    for c in ["prune-history", "--history-retention-days", "--dry-run"] {
        assert!(h.contains(c), "help lacks {c}: {h}");
    }
}
