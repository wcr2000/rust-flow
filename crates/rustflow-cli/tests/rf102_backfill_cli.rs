//! RF-102 part 2 end to end with the real binary: `backfill`.
//! See specs/RF-102-backfill-and-intervals.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;
use std::process::{Command, Output};

use rustflow_cli::{Command as Parsed, parse_invocation};
use rustflow_core::{UnixMillis, days_from_civil};
use rustflow_scheduler::register_schedule;
use rustflow_storage::Store;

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
        .env_remove("RUSTFLOW_DATABASE_URL")
        .output()
        .unwrap()
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

fn args(a: &[&str]) -> Vec<String> {
    a.iter().map(|s| (*s).to_owned()).collect()
}

const PIPELINE: &str = "version: 1\nname: etl\nschedule: \"0 0 * * *\"\ntimezone: UTC\ntasks:\n  a:\n    command: [sh, -c, 'true']\n";

fn utc(y: i64, mo: u32, d: u32) -> UnixMillis {
    UnixMillis(days_from_civil(y, mo, d).unwrap() * 86_400_000)
}

/// A state directory whose store has the `etl` schedule, registered on
/// 2021-01-01 (its cursor).
fn state_with_schedule(d: &TempDir) {
    std::fs::create_dir_all(d.path("state")).unwrap();
    let mut store = Store::open(d.path("state/rustflow.db")).unwrap();
    store.set_actor("test");
    register_schedule(&mut store, PIPELINE, utc(2021, 1, 1)).unwrap();
}

#[test]
fn backfill_parses_its_options() {
    let inv = parse_invocation(&args(&[
        "backfill",
        "etl",
        "--from",
        "2020-01-01",
        "--to",
        "2020-01-03",
        "--max-runs",
        "5",
        "--dry-run",
        "--state-dir",
        "here",
    ]))
    .unwrap();
    assert_eq!(
        inv.command,
        Parsed::Backfill {
            workflow: "etl".into(),
            from: "2020-01-01".into(),
            to: "2020-01-03".into(),
            max_runs: Some(5),
            dry_run: true,
            state_dir: Some(PathBuf::from("here")),
        }
    );
    let inv = parse_invocation(&args(&[
        "backfill",
        "etl",
        "--from",
        "2020-01-01",
        "--to",
        "2020-01-03",
    ]))
    .unwrap();
    assert_eq!(
        inv.command,
        Parsed::Backfill {
            workflow: "etl".into(),
            from: "2020-01-01".into(),
            to: "2020-01-03".into(),
            max_runs: None,
            dry_run: false,
            state_dir: None,
        }
    );
    for bad in [
        vec!["backfill"],
        vec!["backfill", "etl", "--to", "2020-01-03"],
        vec!["backfill", "etl", "--from", "2020-01-01"],
        vec!["backfill", "--from", "2020-01-01", "--to", "2020-01-03"],
        vec![
            "backfill",
            "etl",
            "extra",
            "--from",
            "2020-01-01",
            "--to",
            "2020-01-03",
        ],
        vec![
            "backfill",
            "etl",
            "--from",
            "2020-01-01",
            "--to",
            "2020-01-03",
            "--max-runs",
            "0",
        ],
        vec![
            "backfill",
            "etl",
            "--from",
            "2020-01-01",
            "--to",
            "2020-01-03",
            "--max-runs",
            "101",
        ],
        vec![
            "backfill",
            "etl",
            "--from",
            "2020-01-01",
            "--to",
            "2020-01-03",
            "--max-runs",
            "x",
        ],
        vec![
            "backfill",
            "etl",
            "--from",
            "2020-01-01",
            "--to",
            "2020-01-03",
            "--dry-run",
            "--dry-run",
        ],
        vec![
            "backfill",
            "etl",
            "--from",
            "2020-01-01",
            "--to",
            "2020-01-03",
            "--bogus",
        ],
    ] {
        assert!(parse_invocation(&args(&bad)).is_err(), "{bad:?}");
    }
}

#[test]
fn backfill_creates_runs_reports_them_and_a_dry_run_writes_nothing() {
    let d = TempDir::new("backfill");
    state_with_schedule(&d);

    let o = rustflow(&[
        "backfill",
        "etl",
        "--from",
        "2020-01-01",
        "--to",
        "2020-01-03",
        "--state-dir",
        &d.state(),
    ]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    let out = text(&o.stdout);
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines.len(), 4, "{out}");
    assert!(lines[0].starts_with("created run "), "{out}");
    assert!(
        lines[0].ends_with(
            "schedule:2020-01-01T00:00:00.000Z logical 2019-12-31T00:00:00.000Z..2020-01-01T00:00:00.000Z"
        ),
        "{out}"
    );
    assert!(
        lines[2].ends_with(
            "schedule:2020-01-03T00:00:00.000Z logical 2020-01-02T00:00:00.000Z..2020-01-03T00:00:00.000Z"
        ),
        "{out}"
    );
    assert_eq!(
        lines[3],
        "backfill etl 2020-01-01T00:00:00.000Z..2020-01-03T00:00:00.000Z: created 3, existing 0, skipped 0, truncated 0"
    );

    // The same request again creates nothing.
    let o = rustflow(&[
        "backfill",
        "etl",
        "--from",
        "2020-01-01",
        "--to",
        "2020-01-03",
        "--state-dir",
        &d.state(),
    ]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    assert_eq!(
        text(&o.stdout).trim_end(),
        "backfill etl 2020-01-01T00:00:00.000Z..2020-01-03T00:00:00.000Z: created 0, existing 3, skipped 0, truncated 0"
    );

    // A dry run with a limit shows the plan, the truncation and writes nothing.
    let o = rustflow(&[
        "backfill",
        "etl",
        "--from",
        "2020-01-04",
        "--to",
        "2020-01-05",
        "--max-runs",
        "1",
        "--dry-run",
        "--state-dir",
        &d.state(),
    ]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    let out = text(&o.stdout);
    assert_eq!(out.lines().count(), 2, "{out}");
    assert_eq!(
        out.lines().next().unwrap(),
        "would create run schedule:2020-01-04T00:00:00.000Z logical 2020-01-03T00:00:00.000Z..2020-01-04T00:00:00.000Z"
    );
    assert!(
        out.trim_end()
            .ends_with(": would create 1, existing 0, skipped 0, truncated 1"),
        "{out}"
    );

    // Without --dry-run the same range creates both runs.
    let o = rustflow(&[
        "backfill",
        "etl",
        "--from",
        "2020-01-04",
        "--to",
        "2020-01-05",
        "--state-dir",
        &d.state(),
    ]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    assert!(
        text(&o.stdout)
            .trim_end()
            .ends_with(": created 2, existing 0, skipped 0, truncated 0"),
        "{}",
        text(&o.stdout)
    );

    let store = Store::open(d.path("state/rustflow.db")).unwrap();
    assert_eq!(store.runs(Some("etl"), 100).unwrap().len(), 5);
    assert_eq!(
        store.schedule("etl").unwrap().unwrap().cursor,
        utc(2021, 1, 1),
        "the registration cursor is later than every backfilled fire time, so it stays"
    );
}

#[test]
fn backfill_failures_exit_one_and_usage_errors_exit_two() {
    let d = TempDir::new("backfill-fail");
    state_with_schedule(&d);

    let o = rustflow(&[
        "backfill",
        "etl",
        "--from",
        "2020-01-05",
        "--to",
        "2020-01-01",
        "--state-dir",
        &d.state(),
    ]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    assert!(
        text(&o.stderr).contains("invalid backfill"),
        "{}",
        text(&o.stderr)
    );

    let o = rustflow(&[
        "backfill",
        "missing",
        "--from",
        "2020-01-01",
        "--to",
        "2020-01-02",
        "--state-dir",
        &d.state(),
    ]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    assert!(
        text(&o.stderr).contains("not found: schedule `missing`"),
        "{}",
        text(&o.stderr)
    );

    let o = rustflow(&[
        "backfill",
        "etl",
        "--from",
        "2020-01-01",
        "--state-dir",
        &d.state(),
    ]);
    assert_eq!(o.status.code(), Some(2), "{}", text(&o.stderr));
    assert!(text(&o.stderr).contains("--to"), "{}", text(&o.stderr));

    let empty = TempDir::new("backfill-empty");
    let o = rustflow(&[
        "backfill",
        "etl",
        "--from",
        "2020-01-01",
        "--to",
        "2020-01-02",
        "--state-dir",
        &empty.state(),
    ]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    assert!(
        text(&o.stderr).contains("no RustFlow store"),
        "{}",
        text(&o.stderr)
    );
}
