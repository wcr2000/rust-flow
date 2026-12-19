//! RF-130 end to end with the real binary: two `serve` processes on one
//! store; one leads, the other stands by and takes over when the leader
//! stops. See specs/RF-130-scheduler-failover.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_rustflow");
const TOKEN: &str = "0123456789abcdef0123456789abcdef-rf130";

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

fn spawn(a: &[&str]) -> (Child, Receiver<String>) {
    let mut child = Command::new(BIN)
        .args(a)
        .env_remove("RUSTFLOW_HOME")
        .env_remove("RUSTFLOW_LOG_FORMAT")
        .env("RUSTFLOW_API_TOKEN", TOKEN)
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

fn status(d: &TempDir, run_id: &str) -> String {
    let o = Command::new(BIN)
        .args(["status", run_id, "--state-dir", &d.state()])
        .env_remove("RUSTFLOW_HOME")
        .env_remove("RUSTFLOW_LOG_FORMAT")
        .output()
        .unwrap();
    String::from_utf8_lossy(&o.stdout).into_owned()
}

fn wait_status(d: &TempDir, run_id: &str, want: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let s = status(d, run_id);
        if s.lines().next().is_some_and(|l| l.contains(want)) {
            return s;
        }
        assert!(Instant::now() < deadline, "run is not {want}: {s}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// A `serve` on `dags/` and the shared state directory; returns it, its
/// address and its output.
fn serve(d: &TempDir, extra: &[&str]) -> (Child, SocketAddr, Receiver<String>) {
    let state = d.state();
    let dags = d.path("dags");
    let mut a = vec![
        "serve",
        "--pipelines",
        dags.to_str().unwrap(),
        "--bind",
        "127.0.0.1:0",
        "--state-dir",
        &state,
    ];
    a.extend_from_slice(extra);
    let (child, rx) = spawn(&a);
    let addr = wait_line(&rx, "listening on ")
        .trim_start_matches("listening on ")
        .parse()
        .unwrap();
    (child, addr, rx)
}

#[test]
fn a_standby_serve_takes_over_when_the_leader_stops() {
    let d = TempDir::new("rf130-failover");
    d.write(
        "dags/p.yaml",
        "version: 1\nname: p\ntasks:\n  a:\n    command: [\"true\"]\n  b:\n    depends_on: [a]\n    command: [\"true\"]\n",
    );
    let (mut first, _, rx1) = serve(&d, &[]);
    assert!(wait_line(&rx1, "scheduling: ").ends_with(" leads"));
    let (mut second, addr2, rx2) = serve(&d, &[]);
    let standby = wait_line(&rx2, "standby: ");
    assert!(standby.contains("serve-"), "{standby}");

    // The standby's API works; the leader moves the run along.
    let run = run_id_of(&post(addr2, "/api/v1/workflows/p/runs"));
    wait_status(&d, &run, " succeeded ");

    assert_eq!(stop(&mut first), 0);
    let started = Instant::now();
    assert!(wait_line(&rx2, "scheduling: ").ends_with(" leads"));
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "took over at once"
    );
    let run = run_id_of(&post(addr2, "/api/v1/workflows/p/runs"));
    wait_status(&d, &run, " succeeded ");
    assert_eq!(stop(&mut second), 0);
}

fn signal(child: &Child, sig: &str) {
    let st = Command::new("kill")
        .args([sig, &child.id().to_string()])
        .status()
        .unwrap();
    assert!(st.success());
}

#[test]
fn a_hung_leader_is_replaced_when_its_lease_runs_out() {
    let d = TempDir::new("rf130-hung");
    d.write(
        "dags/p.yaml",
        "version: 1\nname: p\ntasks:\n  a:\n    command: [\"true\"]\n",
    );
    let (mut first, _, rx1) = serve(&d, &[]);
    wait_line(&rx1, "scheduling: ");
    let (mut second, addr2, rx2) = serve(&d, &[]);
    wait_line(&rx2, "standby: ");

    // The leader stops answering but keeps its lease for a while.
    signal(&first, "-STOP");
    let paused = Instant::now();
    let run = run_id_of(&post(addr2, "/api/v1/workflows/p/runs"));
    // The standby does not tick: the run makes no progress meanwhile.
    std::thread::sleep(Duration::from_secs(3));
    assert!(
        status(&d, &run)
            .lines()
            .next()
            .unwrap()
            .contains(" queued "),
        "{}",
        status(&d, &run)
    );
    assert!(wait_line(&rx2, "scheduling: ").ends_with(" leads"));
    let took = paused.elapsed();
    assert!(
        took >= Duration::from_secs(9) && took < Duration::from_secs(25),
        "took over after {took:?}"
    );
    wait_status(&d, &run, " succeeded ");

    // The old leader wakes up, finds the lease taken and stands by.
    signal(&first, "-CONT");
    assert!(wait_line(&rx1, "standby: ").contains("serve-"));
    assert_eq!(stop(&mut second), 0);
    assert_eq!(stop(&mut first), 0);
}

#[test]
fn a_draining_leader_hands_over_before_its_tasks_finish() {
    let d = TempDir::new("rf130-drain");
    d.write(
        "dags/p.yaml",
        "version: 1\nname: p\ntasks:\n  slow:\n    command: [sleep, \"4\"]\n",
    );
    let (mut first, addr1, rx1) = serve(&d, &["--drain-seconds", "30"]);
    wait_line(&rx1, "scheduling: ");
    // The standby runs no tasks, so the slow task runs in the leader.
    let (mut second, _, rx2) = serve(&d, &["--no-execute"]);
    wait_line(&rx2, "standby: ");
    let run = run_id_of(&post(addr1, "/api/v1/workflows/p/runs"));
    let deadline = Instant::now() + Duration::from_secs(20);
    while !status(&d, &run).contains("  slow running ") {
        assert!(Instant::now() < deadline, "{}", status(&d, &run));
        std::thread::sleep(Duration::from_millis(50));
    }
    signal(&first, "-TERM");
    let asked = Instant::now();
    assert!(wait_line(&rx2, "scheduling: ").ends_with(" leads"));
    assert!(
        asked.elapsed() < Duration::from_secs(4),
        "{:?}",
        asked.elapsed()
    );
    assert!(
        first.try_wait().unwrap().is_none(),
        "the old leader is still draining"
    );
    // The task finishes in the draining process; the new leader finishes the run.
    wait_status(&d, &run, " succeeded ");
    let deadline = Instant::now() + Duration::from_secs(20);
    while first.try_wait().unwrap().is_none() {
        assert!(Instant::now() < deadline, "drain did not end");
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(stop(&mut second), 0);
}
