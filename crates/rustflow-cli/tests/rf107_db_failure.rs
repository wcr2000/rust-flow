//! RF-107 database failure trial against PostgreSQL: the server ends a
//! running worker's connection in the middle of a run. The task keeps
//! running, the loop reconnects, one result per task is committed and the
//! run finishes. See specs/RF-107-ha-failover.md.
//!
//! Runs only when `RUSTFLOW_TEST_POSTGRES_URL` names a database the test may
//! create schemas in (CI starts a PostgreSQL service); otherwise it returns
//! early. SQLite cannot have a connection dropped from outside the process.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_rustflow");
const TOKEN: &str = "0123456789abcdef0123456789abcdef-rf107";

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
    fn state(&self, host: &str) -> String {
        self.path(host).display().to_string()
    }
    fn write(&self, name: &str, text: &str) {
        let p = self.path(name);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, text).unwrap();
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A new, empty schema in the test database. Every process gets its own
/// store address tagged `application_name = <tag>` in that schema, so the
/// trial can end the connections of the one process it watches.
struct TestDb {
    base: String,
    sep: char,
    schema: String,
}

impl TestDb {
    fn fresh() -> Option<Self> {
        let url = std::env::var("RUSTFLOW_TEST_POSTGRES_URL").ok()?;
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let schema = format!("rf107_{}_{n}", std::process::id());
        let mut c =
            rustflow_pg::Client::connect(&rustflow_pg::Config::parse(&url).unwrap()).unwrap();
        c.batch(&format!("CREATE SCHEMA {schema}")).unwrap();
        let sep = if url.contains('?') { '&' } else { '?' };
        Some(Self {
            base: url,
            sep,
            schema,
        })
    }

    /// A store address in the test schema for a process called `tag`.
    fn url(&self, tag: &str) -> String {
        format!(
            "{}{}application_name={tag}&options=-c%20search_path%3D{}",
            self.base, self.sep, self.schema
        )
    }

    /// Ends every server connection of the process called `tag`; returns
    /// how many connections were ended.
    fn terminate(&self, tag: &str) -> usize {
        let mut admin =
            rustflow_pg::Client::connect(&rustflow_pg::Config::parse(&self.base).unwrap()).unwrap();
        let ended = admin
            .run(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
                 WHERE application_name = $1 AND pid <> pg_backend_pid()",
                &[rustflow_pg::Value::Text(tag.to_owned())],
            )
            .unwrap();
        ended.rows.len()
    }
}

fn cmd(db: &str, a: &[&str]) -> Command {
    let mut c = Command::new(BIN);
    c.args(a)
        .env_remove("RUSTFLOW_HOME")
        .env_remove("RUSTFLOW_LOG_FORMAT")
        .env("RUSTFLOW_DATABASE_URL", db)
        .env("RUSTFLOW_API_TOKEN", TOKEN);
    c
}

fn rustflow(db: &str, a: &[&str]) -> Output {
    cmd(db, a).output().unwrap()
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

fn spawn(db: &str, a: &[&str]) -> (Child, Receiver<String>) {
    let mut child = cmd(db, a)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let (tx, rx) = channel();
    for stream in [
        Box::new(child.stdout.take().unwrap()) as Box<dyn Read + Send>,
        Box::new(child.stderr.take().unwrap()),
    ] {
        let tx = tx.clone();
        std::thread::spawn(move || {
            for line in BufReader::new(stream).lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
    }
    (child, rx)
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

fn stop(child: &mut Child) -> i32 {
    let st = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(st.success());
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status.code().unwrap_or(-1);
        }
        assert!(Instant::now() < deadline, "did not stop");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn post(addr: SocketAddr, path: &str) -> String {
    let mut c = TcpStream::connect(addr).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    write!(
        c,
        "POST {path} HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer {TOKEN}\r\nContent-Length: 0\r\n\r\n"
    )
    .unwrap();
    let mut out = String::new();
    c.read_to_string(&mut out).unwrap();
    out
}

fn run_id_of(response: &str) -> String {
    let key = "\"run_id\":\"";
    let start = response.find(key).unwrap() + key.len();
    let end = response[start..].find('"').unwrap() + start;
    response[start..end].to_owned()
}

fn status(db: &str, d: &TempDir, run_id: &str) -> String {
    let o = rustflow(db, &["status", run_id, "--state-dir", &d.state("cli")]);
    text(&o.stdout)
}

fn wait_status(db: &str, d: &TempDir, run_id: &str, want: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let s = status(db, d, run_id);
        if s.lines().next().is_some_and(|l| l.contains(want)) {
            return s;
        }
        assert!(Instant::now() < deadline, "run is not {want}: {s}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn a_worker_reconnects_after_the_server_ends_its_connection_and_the_run_finishes() {
    let Some(t) = TestDb::fresh() else {
        eprintln!("skipped: RUSTFLOW_TEST_POSTGRES_URL is not set");
        return;
    };
    let d = TempDir::new("rf107-term");
    d.write(
        "dags/p.yaml",
        "version: 1\nname: p\ntasks:\n  slow:\n    command: [sh, -c, 'sleep 3; echo done']\n",
    );
    let (mut serve, srx) = spawn(
        &t.url("rf107_trial_serve"),
        &[
            "serve",
            "--pipelines",
            d.path("dags").to_str().unwrap(),
            "--bind",
            "127.0.0.1:0",
            "--no-execute",
            "--state-dir",
            &d.state("serve"),
        ],
    );
    let addr: SocketAddr = wait_line(&srx, "listening on ")
        .trim_start_matches("listening on ")
        .parse()
        .unwrap();
    std::mem::forget(srx);
    let run = run_id_of(&post(addr, "/api/v1/workflows/p/runs"));

    let cli = t.url("rf107_trial_cli");
    let (mut worker, wrx) = spawn(
        &t.url("rf107_trial_worker"),
        &["worker", "--state-dir", &d.state("worker")],
    );
    wait_line(&wrx, "worker ");

    // Wait until the task is running, then end the worker's connection.
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let s = status(&cli, &d, &run);
        if s.contains(" slow running ") {
            break;
        }
        assert!(Instant::now() < deadline, "the task never started: {s}");
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        t.terminate("rf107_trial_worker") >= 1,
        "the worker had a connection to end"
    );

    // The loop logs the failed step and keeps going; the task still runs.
    let failed = wait_line(&wrx, "step failed, retrying: ");
    assert!(failed.contains("database error"), "{failed}");
    assert!(worker.try_wait().unwrap().is_none(), "the worker exited");

    // The run finishes with one result for its task.
    let s = wait_status(&cli, &d, &run, " succeeded ");
    let task_lines: Vec<&str> = s
        .lines()
        .filter(|l| l.trim_start().starts_with("slow "))
        .collect();
    assert_eq!(task_lines, vec!["  slow succeeded attempts 1/1"], "{s}");
    let o = rustflow(&cli, &["logs", &run, "--state-dir", &d.state("cli")]);
    let logs = text(&o.stdout);
    assert!(logs.contains("== slow attempt 1 =="), "{logs}");
    assert_eq!(logs.matches("done").count(), 1, "{logs}");

    assert_eq!(stop(&mut worker), 0);
    assert_eq!(stop(&mut serve), 0);
}
