//! RF-112 part 2, slice 3: hook rows apart from task rows in
//! `rustflow status`, `rustflow export` and `prune-history`.
//! See specs/RF-112-trigger-rules.md, docs/adr/ADR-032-pipeline-hooks.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;
use std::process::{Command, Output};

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

fn rustflow(args: &[&str]) -> Output {
    Command::new(BIN)
        .args(args)
        .env_remove("RUSTFLOW_HOME")
        .env_remove("RUSTFLOW_LOG_FORMAT")
        .env_remove("RUSTFLOW_API_TOKEN")
        .output()
        .unwrap()
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

const HOOKED: &str = "version: 1\nname: hooked\ntasks:\n  export:\n    command: [sh, -c, 'echo hi']\non_success:\n  command: [sh, -c, 'echo ok']\non_finish:\n  command: [sh, -c, 'echo done']\n";

/// Run the hooked pipeline in the foreground; returns the run ID.
fn run_once(d: &TempDir) -> String {
    let p = d.path("dags/hooked.yaml");
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(&p, HOOKED).unwrap();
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

#[test]
fn status_prints_hooks_after_the_tasks() {
    let d = TempDir::new("rf112-status");
    let id = run_once(&d);
    let o = rustflow(&["status", &id, "--state-dir", &d.state()]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    let out = text(&o.stdout);
    let lines: Vec<&str> = out.lines().skip(1).collect();
    assert_eq!(
        lines,
        vec![
            "  export succeeded attempts 1/1",
            "  hook @on_finish succeeded attempts 1/1",
            "  hook @on_success succeeded attempts 1/1",
        ],
        "{out}"
    );
}

#[test]
fn export_keeps_hook_rows_apart_and_writes_their_logs() {
    let d = TempDir::new("rf112-export");
    let id = run_once(&d);
    let out = d.path("out");
    let o = rustflow(&[
        "export",
        &id,
        "--out",
        out.to_str().unwrap(),
        "--state-dir",
        &d.state(),
    ]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    let root = out.join(format!("run-{id}"));
    let json = std::fs::read_to_string(root.join("run.json")).unwrap();
    let tasks_start = json.find("\"tasks\":[").unwrap();
    let hooks_start = json.find("\"hooks\":[").unwrap();
    assert!(tasks_start < hooks_start, "{json}");
    let tasks = &json[tasks_start..hooks_start];
    let hooks = &json[hooks_start..];
    assert!(!tasks.contains("@on_"), "{tasks}");
    assert!(hooks.contains("\"task_id\":\"@on_success\""), "{hooks}");
    assert!(hooks.contains("\"task_id\":\"@on_finish\""), "{hooks}");
    let log = std::fs::read_to_string(root.join("logs/@on_success/attempt-1.log")).unwrap();
    assert!(log.contains("ok"), "{log}");
}

#[test]
fn prune_history_counts_hook_instances_apart_from_task_instances() {
    let d = TempDir::new("rf112-prune");
    let old = run_once(&d);
    let newest = run_once(&d);
    age_run(&d, &old, 7);
    age_run(&d, &newest, 7);
    let o = rustflow(&[
        "prune-history",
        "--older-than-days",
        "7",
        "--dry-run",
        "--state-dir",
        &d.state(),
    ]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    let msg = text(&o.stdout);
    let conn = rusqlite::Connection::open(d.path("state/rustflow.db")).unwrap();
    let mut stmt = conn
        .prepare("SELECT run_id, task_id, state FROM task_instance ORDER BY run_id, task_id")
        .unwrap();
    let rows: Vec<(String, String, String)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert!(
        msg.starts_with("would delete 1 runs, 1 task instances, 2 hook instances, 3 attempts, "),
        "{msg}\nold={old} newest={newest}\nrows={rows:?}"
    );
}
