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
fn serve(d: &TempDir) -> (Child, SocketAddr, Receiver<String>) {
    let (child, rx) = spawn(&[
        "serve",
        "--pipelines",
        d.path("dags").to_str().unwrap(),
        "--bind",
        "127.0.0.1:0",
        "--state-dir",
        &d.state(),
    ]);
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
    let (mut first, _, rx1) = serve(&d);
    assert!(wait_line(&rx1, "scheduling: ").ends_with(" leads"));
    let (mut second, addr2, rx2) = serve(&d);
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
