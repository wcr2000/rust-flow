//! RF-107 database failure trials against PostgreSQL: the server ends a
//! running worker's connection in the middle of a run (the task keeps
//! running, the loop reconnects, one result per task is committed and the
//! run finishes), a `serve` behind a closed TCP relay pauses scheduling,
//! answers 503 and, when the database returns, makes one run for the
//! interval it missed, and a leader whose connection is lost longer than
//! the lease stands by when it reconnects while another `serve` schedules.
//! See specs/RF-107-ha-failover.md.
//!
//! Runs only when `RUSTFLOW_TEST_POSTGRES_URL` names a database the test may
//! create schemas in (CI starts a PostgreSQL service); otherwise it returns
//! early. SQLite cannot have a connection dropped from outside the process.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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

    /// A store address for `tag` whose connections pass through `proxy`.
    fn url_via(&self, proxy: SocketAddr, tag: &str) -> String {
        format!(
            "{}{}application_name={tag}&options=-c%20search_path%3D{}",
            through(&self.base, proxy),
            self.sep,
            self.schema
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

/// A local TCP relay in front of the test database that the trial closes:
/// while it is down a new connection is closed at once, so the process
/// behind it sees an unreachable database while every other test keeps its
/// own direct connections.
struct Proxy {
    addr: SocketAddr,
    down: Arc<AtomicBool>,
}

impl Proxy {
    /// Relays to the PostgreSQL server `pg` (`host:port`).
    fn to(pg: &str) -> Self {
        let pg = pg.to_owned();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let down = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&down);
        std::thread::spawn(move || {
            for client in listener.incoming().map_while(Result::ok) {
                if flag.load(Ordering::SeqCst) {
                    continue;
                }
                let Ok(server) = TcpStream::connect(pg.as_str()) else {
                    continue;
                };
                pipe(client.try_clone().unwrap(), server.try_clone().unwrap());
                pipe(server, client);
            }
        });
        Self { addr, down }
    }

    fn down(&self) {
        self.down.store(true, Ordering::SeqCst);
    }

    fn up(&self) {
        self.down.store(false, Ordering::SeqCst);
    }
}

/// Copies one direction of a relayed connection until a side closes it.
fn pipe(mut from: TcpStream, mut to: TcpStream) {
    std::thread::spawn(move || {
        let _ = std::io::copy(&mut from, &mut to);
        let _ = to.shutdown(std::net::Shutdown::Both);
        let _ = from.shutdown(std::net::Shutdown::Both);
    });
}

/// `base` with its host and port replaced by `proxy`.
fn through(base: &str, proxy: SocketAddr) -> String {
    let (scheme, rest) = base.split_once("://").unwrap();
    let (user, host_path) = rest.split_once('@').unwrap();
    let path = host_path.split_once('/').map(|(_, p)| p).unwrap_or("");
    format!("{scheme}://{user}@{proxy}/{path}")
}

/// The `host:port` of a PostgreSQL URL.
fn host_port(base: &str) -> String {
    let rest = base.split_once("://").map(|(_, r)| r).unwrap_or(base);
    let host = rest.rsplit_once('@').map(|(_, h)| h).unwrap_or(rest);
    host.split('/').next().unwrap().to_owned()
}

/// Sleeps until the wall clock is `offset_ms` past a minute boundary, the
/// next one unless this minute's is still ahead.
fn sleep_at_minute_offset(offset_ms: u128) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let minute = now / 60_000;
    let at = if now % 60_000 < offset_ms {
        minute * 60_000 + offset_ms
    } else {
        (minute + 1) * 60_000 + offset_ms
    };
    std::thread::sleep(Duration::from_millis(at.saturating_sub(now) as u64));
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
    wait_line_within(rx, prefix, Duration::from_secs(20))
}

fn wait_line_within(rx: &Receiver<String>, prefix: &str, timeout: Duration) -> String {
    let deadline = Instant::now() + timeout;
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

fn get(addr: SocketAddr, path: &str) -> String {
    let mut c = TcpStream::connect(addr).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    write!(
        c,
        "GET {path} HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer {TOKEN}\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut out = String::new();
    c.read_to_string(&mut out).unwrap();
    out
}

/// Every `run_key` in a runs response, in order.
fn run_keys(response: &str) -> Vec<String> {
    let key = "\"run_key\":\"";
    let mut rest = response;
    let mut keys = Vec::new();
    while let Some(i) = rest.find(key) {
        let tail = &rest[i + key.len()..];
        let end = tail.find('"').unwrap();
        keys.push(tail[..end].to_owned());
        rest = &tail[end..];
    }
    keys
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

#[test]
fn a_serve_pauses_while_the_database_is_unreachable_and_schedules_the_missed_interval_once() {
    let Some(t) = TestDb::fresh() else {
        eprintln!("skipped: RUSTFLOW_TEST_POSTGRES_URL is not set");
        return;
    };
    let d = TempDir::new("rf107-outage");
    d.write(
        "dags/p.yaml",
        "version: 1\nname: p\nschedule: \"* * * * *\"\ntimezone: UTC\ntasks:\n  a:\n    command: [\"true\"]\n",
    );
    let proxy = Proxy::to(&host_port(&t.base));
    let (mut serve, srx) = spawn(
        &t.url_via(proxy.addr, "rf107_trial_outage"),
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
    assert!(wait_line(&srx, "scheduling: ").ends_with(" leads"));
    let ready = get(addr, "/api/v1/health/ready");
    assert!(ready.starts_with("HTTP/1.1 200"), "{ready}");

    // Close the relay five seconds before a schedule fire time.
    sleep_at_minute_offset(55_000);
    let before = run_keys(&get(addr, "/api/v1/runs?workflow=p"));
    let down = Instant::now();
    proxy.down();
    assert!(
        t.terminate("rf107_trial_outage") >= 1,
        "the serve had a connection to end"
    );

    // The lease renewal fails and scheduling stops; the process keeps going.
    let lost = wait_line(
        &srx,
        "cannot renew the scheduler lease, pausing scheduling: ",
    );
    assert!(lost.contains("database"), "{lost}");
    assert!(serve.try_wait().unwrap().is_none(), "the serve exited");
    let health = get(addr, "/api/v1/health/ready");
    assert!(health.starts_with("HTTP/1.1 503"), "{health}");
    assert!(health.contains("the store is not available"), "{health}");
    let refused = post(addr, "/api/v1/workflows/p/runs");
    assert!(refused.starts_with("HTTP/1.1 503"), "{refused}");
    assert!(refused.contains("unavailable"), "{refused}");
    assert!(serve.try_wait().unwrap().is_none(), "the serve exited");

    // The database returns after the fire time passed.
    let hold = Duration::from_secs(10).saturating_sub(down.elapsed());
    std::thread::sleep(hold);
    proxy.up();
    assert!(wait_line(&srx, "scheduling: ").ends_with(" leads"));

    // The interval missed during the outage became exactly one run.
    let deadline = Instant::now() + Duration::from_secs(30);
    let after = loop {
        let keys = run_keys(&get(addr, "/api/v1/runs?workflow=p"));
        if keys.len() > before.len() {
            break keys;
        }
        assert!(Instant::now() < deadline, "no run for the missed interval");
        std::thread::sleep(Duration::from_millis(200));
    };
    let mut unique = after.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(
        unique.len(),
        after.len(),
        "two runs for one interval: {after:?}"
    );
    assert_eq!(
        after.len(),
        before.len() + 1,
        "one run for the missed interval: {before:?} then {after:?}"
    );
    assert!(
        after.iter().all(|k| k.starts_with("schedule:")),
        "{after:?}"
    );

    assert_eq!(stop(&mut serve), 0);
}

#[test]
fn an_old_leader_stands_by_after_its_connection_loss_and_another_serve_takes_over() {
    let Some(t) = TestDb::fresh() else {
        eprintln!("skipped: RUSTFLOW_TEST_POSTGRES_URL is not set");
        return;
    };
    let d = TempDir::new("rf107-takeover");
    d.write(
        "dags/p.yaml",
        "version: 1\nname: p\nschedule: \"* * * * *\"\ntimezone: UTC\ntasks:\n  a:\n    command: [\"true\"]\n",
    );
    let leader_proxy = Proxy::to(&host_port(&t.base));
    let standby_proxy = Proxy::to(&host_port(&t.base));
    let (mut old, olrx) = spawn(
        &t.url_via(leader_proxy.addr, "rf107_trial_old_leader"),
        &[
            "serve",
            "--pipelines",
            d.path("dags").to_str().unwrap(),
            "--bind",
            "127.0.0.1:0",
            "--no-execute",
            "--state-dir",
            &d.state("old"),
        ],
    );
    let old_addr: SocketAddr = wait_line(&olrx, "listening on ")
        .trim_start_matches("listening on ")
        .parse()
        .unwrap();
    let first = wait_line(&olrx, "scheduling: ");
    assert!(first.ends_with(" leads"), "{first}");
    let (mut other, orx) = spawn(
        &t.url_via(standby_proxy.addr, "rf107_trial_new_leader"),
        &[
            "serve",
            "--pipelines",
            d.path("dags").to_str().unwrap(),
            "--bind",
            "127.0.0.1:0",
            "--no-execute",
            "--state-dir",
            &d.state("other"),
        ],
    );
    let other_addr: SocketAddr = wait_line(&orx, "listening on ")
        .trim_start_matches("listening on ")
        .parse()
        .unwrap();
    assert!(
        wait_line(&orx, "standby: ").contains("serve-"),
        "the second serve did not start as a standby"
    );

    // Lose the leader's database connection: its renewals fail at once.
    let before = run_keys(&get(other_addr, "/api/v1/runs?workflow=p"));
    leader_proxy.down();
    assert!(
        t.terminate("rf107_trial_old_leader") >= 1,
        "the leader had a connection to end"
    );
    let lost = wait_line(
        &olrx,
        "cannot renew the scheduler lease, pausing scheduling: ",
    );
    assert!(lost.contains("database"), "{lost}");
    assert!(old.try_wait().unwrap().is_none(), "the old leader exited");

    // The other serve takes over, but only after the lease runs out.
    let started = Instant::now();
    let leads = wait_line_within(&orx, "scheduling: ", Duration::from_secs(40));
    assert!(leads.ends_with(" leads"), "{leads}");
    let took = started.elapsed();
    assert!(
        took >= Duration::from_secs(5) && took < Duration::from_secs(40),
        "the second serve took over after {took:?}"
    );
    let holder = leads
        .trim_start_matches("scheduling: this serve (")
        .trim_end_matches(") leads")
        .to_owned();
    assert!(holder.starts_with("serve-"), "{leads}");

    // The old leader reconnects, finds the lease taken and stands by.
    leader_proxy.up();
    let back = wait_line(&olrx, "standby: ");
    assert!(back.contains(holder.as_str()), "{back}");
    // Its API has its own connection: the first statement after a broken
    // connection fails, the next one reconnects (RF-101).
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let ready = get(old_addr, "/api/v1/health/ready");
        if ready.starts_with("HTTP/1.1 200") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the old leader's API did not reconnect: {ready}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }

    // While it stands by, the next schedule interval is made once, by the
    // serve that holds the lease; the old leader never leads or schedules.
    let deadline = Instant::now() + Duration::from_secs(75);
    let after = loop {
        while let Ok(line) = olrx.try_recv() {
            assert!(
                !line.starts_with("scheduling: "),
                "the old leader led while it stood by: {line}"
            );
        }
        let keys = run_keys(&get(other_addr, "/api/v1/runs?workflow=p"));
        if keys.len() > before.len() {
            break keys;
        }
        assert!(
            Instant::now() < deadline,
            "no run for the interval while the old leader stood by"
        );
        std::thread::sleep(Duration::from_millis(200));
    };
    let mut unique = after.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(
        unique.len(),
        after.len(),
        "two runs for one interval: {after:?}"
    );
    assert_eq!(
        after.len(),
        before.len() + 1,
        "one run for the interval: {before:?} then {after:?}"
    );
    assert!(
        after.iter().all(|k| k.starts_with("schedule:")),
        "{after:?}"
    );

    // The role returns to the old leader only when the holder stops.
    assert_eq!(stop(&mut other), 0);
    let again = wait_line(&olrx, "scheduling: ");
    assert!(again.ends_with(" leads"), "{again}");
    assert_eq!(stop(&mut old), 0);
}
