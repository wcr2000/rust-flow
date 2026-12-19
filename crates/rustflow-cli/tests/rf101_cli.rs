//! RF-101 end to end with the real binary: the store in PostgreSQL
//! (`RUSTFLOW_DATABASE_URL`), shared by `serve` and a worker that have
//! separate state directories, as on two hosts. See
//! specs/RF-101-postgres-store.md.
//!
//! The PostgreSQL tests run only when `RUSTFLOW_TEST_POSTGRES_URL` names a
//! database they may create schemas in; each test uses a new schema.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_rustflow");
const TOKEN: &str = "0123456789abcdef0123456789abcdef-rf101";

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

/// A new, empty schema in the test database, as a store address; `None`
/// when no test database is configured.
fn fresh_database() -> Option<String> {
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_URL").ok()?;
    let n = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let schema = format!("rf_cli_{}_{n}", std::process::id());
    let mut c = rustflow_pg::Client::connect(&rustflow_pg::Config::parse(&url).unwrap()).unwrap();
    c.batch(&format!("CREATE SCHEMA {schema}")).unwrap();
    let sep = if url.contains('?') { '&' } else { '?' };
    Some(format!("{url}{sep}options=-c%20search_path%3D{schema}"))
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

#[test]
fn a_run_lives_in_postgres_not_in_the_state_directory() {
    let Some(db) = fresh_database() else {
        eprintln!("skipped: RUSTFLOW_TEST_POSTGRES_URL is not set");
        return;
    };
    let d = TempDir::new("rf101-run");
    d.write(
        "p.yaml",
        "version: 1\nname: p\ntasks:\n  hello:\n    command: [sh, -c, 'echo from-postgres']\n",
    );
    let o = rustflow(
        &db,
        &[
            "run",
            d.path("p.yaml").to_str().unwrap(),
            "--state-dir",
            &d.state("a"),
        ],
    );
    assert!(o.status.success(), "{}", text(&o.stderr));
    let run = text(&o.stdout)
        .lines()
        .next()
        .unwrap()
        .trim_start_matches("run ")
        .to_owned();
    assert!(
        !d.path("a/rustflow.db").exists(),
        "no SQLite file next to a PostgreSQL store"
    );

    // Another "host" with its own state directory sees the same run.
    let o = rustflow(&db, &["status", &run, "--state-dir", &d.state("b")]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    assert!(text(&o.stdout).contains("succeeded"), "{}", text(&o.stdout));
    let o = rustflow(&db, &["logs", &run, "--state-dir", &d.state("b")]);
    assert!(
        text(&o.stdout).contains("from-postgres"),
        "{}",
        text(&o.stdout)
    );
}

#[test]
fn serve_and_a_worker_on_another_host_share_the_store() {
    let Some(db) = fresh_database() else {
        eprintln!("skipped: RUSTFLOW_TEST_POSTGRES_URL is not set");
        return;
    };
    let d = TempDir::new("rf101-hosts");
    d.write(
        "dags/p.yaml",
        "version: 1\nname: p\ntasks:\n  first:\n    command: [\"true\"]\n  second:\n    depends_on: [first]\n    command: [sh, -c, 'echo second']\n",
    );
    let (mut serve, rx) = spawn(
        &db,
        &[
            "serve",
            "--pipelines",
            d.path("dags").to_str().unwrap(),
            "--bind",
            "127.0.0.1:0",
            "--no-execute",
            "--state-dir",
            &d.state("scheduler-host"),
        ],
    );
    let addr: SocketAddr = wait_line(&rx, "listening on ")
        .trim_start_matches("listening on ")
        .parse()
        .unwrap();
    std::mem::forget(rx);
    let run = run_id_of(&post(addr, "/api/v1/workflows/p/runs"));

    let (mut worker, wrx) = spawn(&db, &["worker", "--state-dir", &d.state("worker-host")]);
    wait_line(&wrx, "worker ");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let o = rustflow(&db, &["status", &run, "--state-dir", &d.state("cli-host")]);
        let s = text(&o.stdout);
        if s.lines().next().is_some_and(|l| l.contains(" succeeded ")) {
            assert!(s.contains("  second succeeded "), "{s}");
            break;
        }
        assert!(Instant::now() < deadline, "run did not finish: {s}");
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(stop(&mut worker), 0);
    assert_eq!(stop(&mut serve), 0);
    assert!(!d.path("scheduler-host/rustflow.db").exists());
    assert!(!d.path("worker-host/rustflow.db").exists());
}

#[test]
fn an_unreachable_database_fails_without_showing_the_password() {
    let d = TempDir::new("rf101-down");
    // Port 1 on the loopback address: nothing listens there.
    let db = "postgres://rustflow:s3cret-pw@127.0.0.1:1/rustflow?connect_timeout=2";
    let o = rustflow(db, &["status", "--state-dir", &d.state("a")]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    let err = text(&o.stderr);
    assert!(err.contains("RUSTFLOW_DATABASE_URL"), "{err}");
    assert!(!err.contains("s3cret-pw"), "{err}");

    let o = rustflow(
        "postgres://u:s3cret-pw@db/x?sslmode=verify-full",
        &["status", "--state-dir", &d.state("a")],
    );
    assert_eq!(o.status.code(), Some(1));
    let err = text(&o.stderr);
    assert!(err.contains("sslmode"), "{err}");
    assert!(!err.contains("s3cret-pw"), "{err}");
}

#[test]
fn db_status_and_upgrade_work_on_postgres() {
    let Some(db) = fresh_database() else {
        eprintln!("skipped: RUSTFLOW_TEST_POSTGRES_URL is not set");
        return;
    };
    let d = TempDir::new("rf101-db");
    let o = rustflow(&db, &["db", "status", "--state-dir", &d.state("a")]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    assert!(
        text(&o.stdout).contains("PostgreSQL (RUSTFLOW_DATABASE_URL) (not created yet)"),
        "{}",
        text(&o.stdout)
    );
    let o = rustflow(&db, &["db", "upgrade", "--state-dir", &d.state("a")]);
    assert!(
        text(&o.stdout).contains("schema: created at version"),
        "{}",
        text(&o.stdout)
    );
    let o = rustflow(&db, &["db", "status", "--state-dir", &d.state("a")]);
    assert!(
        text(&o.stdout).contains("(up to date)"),
        "{}",
        text(&o.stdout)
    );
}
