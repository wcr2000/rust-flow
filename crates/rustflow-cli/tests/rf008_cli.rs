//! RF-008 end to end with the real binary: redacted logs, export, pruning
//! and the dashboard from `serve`.
//! See specs/RF-008-logs-and-dashboard.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_rustflow");
const SECRET: &str = "rf8-cli-secret-0123";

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
    fn write(&self, name: &str, text: &str) -> PathBuf {
        let p = self.path(name);
        if let Some(parent) = p.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&p, text).unwrap();
        p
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
        .env_remove("RUSTFLOW_API_TOKEN")
        .env("RF8_SECRET", SECRET);
    c
}

fn rustflow(args: &[&str]) -> Output {
    cmd(args).output().unwrap()
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

const SECRETIVE: &str = "version: 1\nname: secretive\ntasks:\n  leak:\n    command: [sh, -c, 'echo \"using $KEY\"; echo \"password=hunter2\" >&2']\n    env:\n      KEY: {from_env: RF8_SECRET}\n  after:\n    command: [sh, -c, 'echo after']\n    depends_on: [leak]\n";

/// Run the pipeline in the foreground; returns the run ID.
fn run_once(d: &TempDir) -> String {
    let p = d.write("secretive.yaml", SECRETIVE);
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
fn stored_logs_are_redacted() {
    let d = TempDir::new("rf8-redact");
    let run_id = run_once(&d);
    let o = rustflow(&["logs", &run_id, "--state-dir", &d.state()]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    let out = text(&o.stdout);
    assert!(out.contains("using [REDACTED]\n"), "{out}");
    assert!(out.contains("password=[REDACTED]\n"), "{out}");
    assert!(!out.contains(SECRET), "{out}");
    assert!(!out.contains("hunter2"), "{out}");
    // Nothing in the database file holds the secret either.
    let db = std::fs::read(d.path("state/rustflow.db")).unwrap();
    assert!(
        !db.windows(SECRET.len()).any(|w| w == SECRET.as_bytes()),
        "secret found in the database file"
    );
}

#[test]
fn export_writes_one_run_to_private_files_and_never_overwrites() {
    let d = TempDir::new("rf8-export");
    let run_id = run_once(&d);
    let out = d.path("exports");
    let o = rustflow(&[
        "export",
        &run_id,
        "--out",
        out.to_str().unwrap(),
        "--state-dir",
        &d.state(),
    ]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    let root = out.join(format!("run-{run_id}"));
    assert_eq!(text(&o.stdout), format!("{}\n", root.display()));

    let json = std::fs::read_to_string(root.join("run.json")).unwrap();
    assert!(
        json.starts_with(&format!("{{\"run_id\":\"{run_id}\"")),
        "{json}"
    );
    for needle in [
        "\"workflow\":\"secretive\"",
        "\"state\":\"succeeded\"",
        "\"tasks\":[",
        "\"attempt_history\":[",
        "\"graph\":[{\"task_id\":\"after\",\"depends_on\":[\"leak\"]},{\"task_id\":\"leak\",\"depends_on\":[]}]",
    ] {
        assert!(json.contains(needle), "run.json lacks {needle}: {json}");
    }
    let leak = std::fs::read_to_string(root.join("logs/leak/attempt-1.log")).unwrap();
    assert!(leak.contains("using [REDACTED]\n"), "{leak}");
    assert!(leak.contains("password=[REDACTED]\n"), "{leak}");
    assert!(!leak.contains(SECRET));
    assert_eq!(
        std::fs::read_to_string(root.join("logs/after/attempt-1.log")).unwrap(),
        "after\n"
    );

    let mode = |p: PathBuf| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(out.clone()), 0o700);
    assert_eq!(mode(root.clone()), 0o700);
    assert_eq!(mode(root.join("logs")), 0o700);
    assert_eq!(mode(root.join("logs/leak")), 0o700);
    assert_eq!(mode(root.join("run.json")), 0o600);
    assert_eq!(mode(root.join("logs/leak/attempt-1.log")), 0o600);

    // A second export of the same run refuses to overwrite.
    let again = rustflow(&[
        "export",
        &run_id,
        "--out",
        out.to_str().unwrap(),
        "--state-dir",
        &d.state(),
    ]);
    assert_eq!(again.status.code(), Some(1));
    assert!(
        text(&again.stderr).contains("already exists"),
        "{}",
        text(&again.stderr)
    );
    let missing = rustflow(&[
        "export",
        "no-such-run",
        "--out",
        out.to_str().unwrap(),
        "--state-dir",
        &d.state(),
    ]);
    assert_eq!(missing.status.code(), Some(1));
    assert!(!out.join("run-no-such-run").exists());
}

#[test]
fn prune_logs_removes_output_of_old_runs_and_leaves_a_marker() {
    let d = TempDir::new("rf8-prune");
    let old = run_once(&d);
    let fresh = run_once(&d);
    age_run(&d, &old, 10);

    let o = rustflow(&[
        "prune-logs",
        "--older-than-days",
        "7",
        "--state-dir",
        &d.state(),
    ]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    let msg = text(&o.stdout);
    assert!(msg.starts_with("removed output of 2 attempts ("), "{msg}");
    assert!(msg.trim_end().ends_with(" chunks)"), "{msg}");

    let logs = text(&rustflow(&["logs", &old, "--state-dir", &d.state()]).stdout);
    assert!(
        logs.contains("output removed by log retention at "),
        "{logs}"
    );
    assert!(!logs.contains("using"), "{logs}");
    let logs = text(&rustflow(&["logs", &fresh, "--state-dir", &d.state()]).stdout);
    assert!(logs.contains("using [REDACTED]"), "{logs}");

    let o = rustflow(&[
        "prune-logs",
        "--older-than-days",
        "7",
        "--state-dir",
        &d.state(),
    ]);
    assert_eq!(text(&o.stdout), "removed output of 0 attempts (0 chunks)\n");
}

fn lines(child: &mut Child) -> Receiver<String> {
    let out = child.stdout.take().unwrap();
    let (tx, rx) = channel();
    std::thread::spawn(move || {
        for line in BufReader::new(out).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    rx
}

fn wait_line(rx: &Receiver<String>, prefix: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match rx.recv_timeout(left) {
            Ok(l) if l.starts_with(prefix) => return l,
            Ok(_) => {}
            Err(e) => panic!("no line starting {prefix:?}: {e}"),
        }
    }
}

fn get(addr: SocketAddr, path: &str) -> (u16, String) {
    let mut c = TcpStream::connect(addr).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    write!(c, "GET {path} HTTP/1.1\r\nHost: test\r\n\r\n").unwrap();
    let mut out = String::new();
    c.read_to_string(&mut out).unwrap();
    (out[9..12].parse().unwrap(), out)
}

#[test]
fn serve_prunes_at_start_and_serves_the_dashboard() {
    let d = TempDir::new("rf8-serve");
    let old = run_once(&d);
    age_run(&d, &old, 40);
    d.write("dags/secretive.yaml", SECRETIVE);
    let mut child = cmd(&[
        "serve",
        "--pipelines",
        d.path("dags").to_str().unwrap(),
        "--bind",
        "127.0.0.1:0",
        "--state-dir",
        &d.state(),
        "--log-retention-days",
        "30",
    ])
    .stdout(Stdio::piped())
    .stderr(Stdio::null())
    .spawn()
    .unwrap();
    let rx = lines(&mut child);
    let addr: SocketAddr = wait_line(&rx, "listening on ")
        .trim_start_matches("listening on ")
        .parse()
        .unwrap();
    assert_eq!(
        wait_line(&rx, "dashboard at "),
        format!("dashboard at http://{addr}/ui/")
    );
    let pruned = wait_line(&rx, "removed output of ");
    assert!(
        pruned.starts_with("removed output of 2 attempts"),
        "{pruned}"
    );

    let (code, page) = get(addr, "/ui/");
    assert_eq!(code, 200);
    assert!(page.contains("<title>RustFlow</title>"));
    assert_eq!(get(addr, "/ui/app.mjs").0, 200);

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
}

#[test]
fn help_lists_the_new_commands() {
    let h = text(&rustflow(&["help"]).stdout);
    for c in ["prune-logs", "export", "--log-retention-days"] {
        assert!(h.contains(c), "help lacks {c}: {h}");
    }
}
