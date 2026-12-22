//! RF-113 end to end with the real binary: `serve --no-execute` with a
//! separate `rustflow worker`, pools, and draining on a stop signal.
//! See specs/RF-113-worker-pool.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant};

use rustflow_cli::{Command as Parsed, Execution, parse_invocation};
use rustflow_core::{Clock, SystemClock};
use rustflow_scheduler::{ParamInput, create_manual_run_with_params, tick};
use rustflow_storage::Store;

const BIN: &str = env!("CARGO_BIN_EXE_rustflow");
const TOKEN: &str = "0123456789abcdef0123456789abcdef-rf113";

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

fn args(a: &[&str]) -> Vec<String> {
    a.iter().map(|s| (*s).to_owned()).collect()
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

fn get(addr: SocketAddr, path: &str) -> String {
    let mut c = TcpStream::connect(addr).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    write!(
        c,
        "GET {path} HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer {TOKEN}\r\n\r\n"
    )
    .unwrap();
    let mut out = String::new();
    c.read_to_string(&mut out).unwrap();
    out
}

fn body_of(response: &str) -> &str {
    response
        .split_once("\r\n\r\n")
        .map_or(response, |(_, body)| body)
}

/// The stored output JSON of `task` through the API.
fn output_value(addr: SocketAddr, run_id: &str, task: &str) -> String {
    let r = get(addr, &format!("/api/v1/runs/{run_id}/tasks/{task}/output"));
    assert!(r.starts_with("HTTP/1.1 200"), "{task}: {r}");
    let after = body_of(&r).split_once("\"value\":").expect("value").1;
    after
        .split_once(",\"created_at\"")
        .expect("created_at")
        .0
        .to_owned()
}

/// The task state lines of `rustflow status` (everything but the run line).
fn task_lines(d: &TempDir, run_id: &str) -> Vec<String> {
    status(d, run_id)
        .lines()
        .filter(|l| l.starts_with("  "))
        .map(str::to_owned)
        .collect()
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

/// `serve` on `dags/`; without execution it only schedules.
fn serve_process(d: &TempDir, execute: bool) -> (Child, SocketAddr) {
    let pipelines = d.path("dags");
    let state = d.state();
    let mut a = vec![
        "serve",
        "--pipelines",
        pipelines.to_str().unwrap(),
        "--bind",
        "127.0.0.1:0",
    ];
    if !execute {
        a.push("--no-execute");
    }
    a.extend(["--state-dir", state.as_str()]);
    let (child, rx) = spawn(&a);
    let addr = wait_line(&rx, "listening on ")
        .trim_start_matches("listening on ")
        .parse()
        .unwrap();
    std::mem::forget(rx);
    (child, addr)
}

/// `serve --no-execute` on `dags/`; returns it and its address.
fn scheduler(d: &TempDir) -> (Child, SocketAddr) {
    serve_process(d, false)
}

#[test]
fn worker_and_serve_options_parse() {
    let inv = parse_invocation(&args(&[
        "worker",
        "--pool",
        "big",
        "--pool",
        "gpu",
        "--pool",
        "big",
        "--parallel",
        "3",
    ]))
    .unwrap();
    assert_eq!(
        inv.command,
        Parsed::Worker {
            parallel: Some(3),
            pools: vec!["big".into(), "gpu".into()],
            bundle: None,
            drain_seconds: 60,
            container: None,
            state_dir: None,
        }
    );
    let serve = parse_invocation(&args(&[
        "serve",
        "--pipelines",
        "d",
        "--pool",
        "big",
        "--drain-seconds",
        "30",
    ]))
    .unwrap();
    assert_eq!(
        serve.execution,
        Execution {
            no_execute: false,
            pools: vec!["big".into()],
            bundle: None,
            drain_seconds: 30,
            container: None,
        }
    );
    let scheduler_only =
        parse_invocation(&args(&["serve", "--pipelines", "d", "--no-execute"])).unwrap();
    assert!(scheduler_only.execution.no_execute);
    for bad in [
        &["worker", "--pool", "a b"][..],
        &["worker", "--drain-seconds", "86401"],
        &["worker", "extra"],
        &["worker", "--bundle", "a b"],
        &["serve", "--pipelines", "d", "--no-execute", "--pool", "x"],
        &[
            "serve",
            "--pipelines",
            "d",
            "--no-execute",
            "--bundle",
            "v1",
        ],
        &[
            "serve",
            "--pipelines",
            "d",
            "--no-execute",
            "--parallel",
            "2",
        ],
    ] {
        assert!(parse_invocation(&args(bad)).is_err(), "{bad:?}");
    }
}

#[test]
fn bundle_options_parse() {
    let w = parse_invocation(&args(&["worker", "--bundle", "v1.2.3"])).unwrap();
    assert_eq!(
        w.command,
        Parsed::Worker {
            parallel: None,
            pools: Vec::new(),
            bundle: Some("v1.2.3".into()),
            drain_seconds: 60,
            container: None,
            state_dir: None,
        }
    );
    let s = parse_invocation(&args(&["serve", "--pipelines", "d", "--bundle", "v1"])).unwrap();
    assert_eq!(s.execution.bundle.as_deref(), Some("v1"));
    let long = "a".repeat(65);
    for bad in [
        &["worker", "--bundle", "a/b"][..],
        &["worker", "--bundle", long.as_str()],
        &["worker", "--bundle", "v1", "--bundle", "v2"],
    ] {
        assert!(parse_invocation(&args(bad)).is_err(), "{bad:?}");
    }
}

#[test]
fn a_separate_worker_runs_what_serve_schedules_by_pool() {
    let d = TempDir::new("rf113-pools");
    d.write(
        "dags/p.yaml",
        "version: 1\nname: p\ntasks:\n  light:\n    command: [\"true\"]\n  heavy:\n    pool: big\n    depends_on: [light]\n    command: [sh, -c, 'echo heavy']\n",
    );
    let (mut serve, addr) = scheduler(&d);
    let run = run_id_of(&post(addr, "/api/v1/workflows/p/runs"));
    std::thread::sleep(Duration::from_millis(600));
    assert!(
        status(&d, &run).contains("  light ready "),
        "{}",
        status(&d, &run)
    );

    let (mut small, rx) = spawn(&["worker", "--pool", "default", "--state-dir", &d.state()]);
    assert!(wait_line(&rx, "worker ").ends_with("ready (pools default)"));
    let deadline = Instant::now() + Duration::from_secs(20);
    while !status(&d, &run).contains("  heavy ready ") {
        assert!(Instant::now() < deadline, "{}", status(&d, &run));
        std::thread::sleep(Duration::from_millis(100));
    }
    let (mut big, rx2) = spawn(&["worker", "--pool", "big", "--state-dir", &d.state()]);
    wait_line(&rx2, "worker ");
    wait_status(&d, &run, " succeeded ");
    assert_eq!(stop(&mut small), 0);
    assert_eq!(stop(&mut big), 0);
    assert_eq!(stop(&mut serve), 0);
}

#[test]
fn a_stopped_worker_drains_running_tasks() {
    let d = TempDir::new("rf113-drain");
    d.write(
        "dags/slow.yaml",
        "version: 1\nname: slow\ntasks:\n  t:\n    command: [sleep, '1.5']\n",
    );
    let (mut serve, addr) = scheduler(&d);
    let (mut worker, rx) = spawn(&["worker", "--drain-seconds", "20", "--state-dir", &d.state()]);
    wait_line(&rx, "worker ");
    let run = run_id_of(&post(addr, "/api/v1/workflows/slow/runs"));
    let deadline = Instant::now() + Duration::from_secs(20);
    while !status(&d, &run).contains("  t running ") {
        assert!(Instant::now() < deadline, "{}", status(&d, &run));
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(stop(&mut worker), 0);
    let s = wait_status(&d, &run, " succeeded ");
    assert!(s.contains("  t succeeded attempts 1/1"), "{s}");
    assert_eq!(stop(&mut serve), 0);
}

#[test]
fn a_worker_stopped_without_drain_leaves_the_task_for_review() {
    let d = TempDir::new("rf113-nodrain");
    d.write(
        "dags/slow.yaml",
        "version: 1\nname: slow\ntasks:\n  t:\n    command: [sleep, '30']\n",
    );
    let (mut serve, addr) = scheduler(&d);
    let (mut worker, rx) = spawn(&["worker", "--drain-seconds", "0", "--state-dir", &d.state()]);
    wait_line(&rx, "worker ");
    let run = run_id_of(&post(addr, "/api/v1/workflows/slow/runs"));
    let deadline = Instant::now() + Duration::from_secs(20);
    while !status(&d, &run).contains("  t running ") {
        assert!(Instant::now() < deadline, "{}", status(&d, &run));
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(stop(&mut worker), 0);
    let s = wait_status(&d, &run, " needs_review ");
    assert!(s.contains("  t needs_review "), "{s}");
    assert_eq!(stop(&mut serve), 0);
}

#[test]
fn a_worker_started_before_serve_waits_for_the_store() {
    let d = TempDir::new("rf113-early");
    d.write(
        "dags/p.yaml",
        "version: 1\nname: p\ntasks:\n  t:\n    command: [\"true\"]\n",
    );
    let (mut worker, rx) = spawn(&["worker", "--state-dir", &d.state()]);
    assert!(wait_line(&rx, "waiting for the store at ").contains("rustflow.db"));
    let (mut serve, addr) = scheduler(&d);
    wait_line(&rx, "worker ");
    let run = run_id_of(&post(addr, "/api/v1/workflows/p/runs"));
    wait_status(&d, &run, " succeeded ");
    assert_eq!(stop(&mut worker), 0);
    assert_eq!(stop(&mut serve), 0);
}

const PARITY_PIPELINE: &str = r#"version: 1
name: parity
tasks:
  produce:
    command: [sh, -c, 'printf "{\"count\": 3}" > "$RUSTFLOW_OUTPUT_FILE"']
  report:
    depends_on: [produce]
    env:
      COUNT: "${output.produce.count}"
    command: [sh, -c, 'printf "{\"reported\": %s}" "$COUNT" > "$RUSTFLOW_OUTPUT_FILE"']
"#;

/// Acceptance in issue #25: the same fixture run has the same states and
/// outputs in local mode (`serve` runs tasks) and through a separate worker.
#[test]
fn a_fixture_run_has_the_same_states_and_outputs_locally_and_with_a_worker() {
    let local = TempDir::new("rf113-parity-local");
    let separate = TempDir::new("rf113-parity-worker");
    for d in [&local, &separate] {
        d.write("dags/parity.yaml", PARITY_PIPELINE);
    }

    let (mut local_serve, local_addr) = serve_process(&local, true);
    let local_run = run_id_of(&post(local_addr, "/api/v1/workflows/parity/runs"));
    let local_status = wait_status(&local, &local_run, " succeeded ");
    let local_outputs: Vec<String> = ["produce", "report"]
        .iter()
        .map(|t| output_value(local_addr, &local_run, t))
        .collect();
    assert_eq!(stop(&mut local_serve), 0);

    let (mut serve, addr) = scheduler(&separate);
    let (mut worker, rx) = spawn(&["worker", "--state-dir", &separate.state()]);
    wait_line(&rx, "worker ");
    let worker_run = run_id_of(&post(addr, "/api/v1/workflows/parity/runs"));
    let worker_status = wait_status(&separate, &worker_run, " succeeded ");
    let worker_outputs: Vec<String> = ["produce", "report"]
        .iter()
        .map(|t| output_value(addr, &worker_run, t))
        .collect();
    assert_eq!(stop(&mut worker), 0);
    assert_eq!(stop(&mut serve), 0);

    assert_eq!(
        task_lines(&local, &local_run),
        task_lines(&separate, &worker_run)
    );
    assert_eq!(local_outputs, worker_outputs);
    assert_eq!(
        local_outputs,
        vec![r#"{"count":3}"#.to_owned(), r#"{"reported":3}"#.to_owned()]
    );
    assert!(
        local_status.contains("  produce succeeded attempts 1/1"),
        "{local_status}"
    );
    assert!(
        worker_status.contains("  report succeeded attempts 1/1"),
        "{worker_status}"
    );
}
fn workers_cmd(d: &TempDir) -> (Option<i32>, String, String) {
    let o = Command::new(BIN)
        .args(["workers", "--state-dir", &d.state()])
        .env_remove("RUSTFLOW_HOME")
        .env_remove("RUSTFLOW_LOG_FORMAT")
        .output()
        .unwrap();
    (
        o.status.code(),
        String::from_utf8_lossy(&o.stdout).into_owned(),
        String::from_utf8_lossy(&o.stderr).into_owned(),
    )
}

#[test]
fn workers_parses_a_state_dir_and_refuses_positionals() {
    let inv = parse_invocation(&args(&["workers", "--state-dir", "s"])).unwrap();
    assert_eq!(
        inv.command,
        Parsed::Workers {
            state_dir: Some(PathBuf::from("s")),
        }
    );
    assert!(parse_invocation(&args(&["workers", "extra"])).is_err());
}

#[test]
fn workers_lists_a_running_worker_until_it_stops() {
    let d = TempDir::new("rf113-registry");
    d.write(
        "dags/p.yaml",
        "version: 1\nname: p\ntasks:\n  t:\n    command: [\"true\"]\n",
    );
    let (mut serve, _addr) = scheduler(&d);
    // `serve --no-execute` runs no tasks, so it never registers.
    let (code, out, err) = workers_cmd(&d);
    assert_eq!(code, Some(0), "{err}");
    assert_eq!(out.trim(), "no workers registered");

    let (mut worker, rx) = spawn(&[
        "worker",
        "--pool",
        "big",
        "--bundle",
        "v1.2.3",
        "--parallel",
        "2",
        "--state-dir",
        &d.state(),
    ]);
    let ready = wait_line(&rx, "worker ");
    let id = ready.split_whitespace().nth(1).unwrap().to_owned();
    let deadline = Instant::now() + Duration::from_secs(20);
    let line = loop {
        let (code, out, err) = workers_cmd(&d);
        assert_eq!(code, Some(0), "{err}");
        if let Some(line) = out.lines().find(|l| l.starts_with(&id)).map(str::to_owned) {
            break line;
        }
        assert!(Instant::now() < deadline, "{id} not listed: {out}");
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(
        line.contains("pools big bundle v1.2.3 slots=2 started="),
        "{line}"
    );
    assert!(line.contains(" last_seen="), "{line}");
    assert!(!line.contains(" stale"), "{line}");

    // A normal stop removes the row.
    assert_eq!(stop(&mut worker), 0);
    let (code, out, err) = workers_cmd(&d);
    assert_eq!(code, Some(0), "{err}");
    assert_eq!(out.trim(), "no workers registered");
    assert_eq!(stop(&mut serve), 0);

    let missing = Command::new(BIN)
        .args([
            "workers",
            "--state-dir",
            &d.path("nowhere").display().to_string(),
        ])
        .env_remove("RUSTFLOW_HOME")
        .env_remove("RUSTFLOW_LOG_FORMAT")
        .output()
        .unwrap();
    assert_eq!(missing.status.code(), Some(1), "{missing:?}");
    let bad = Command::new(BIN)
        .args(["workers", "extra", "--state-dir", &d.state()])
        .env_remove("RUSTFLOW_HOME")
        .env_remove("RUSTFLOW_LOG_FORMAT")
        .output()
        .unwrap();
    assert_eq!(bad.status.code(), Some(2), "{bad:?}");
}

#[test]
fn workers_warns_about_ready_tasks_no_live_worker_serves() {
    let d = TempDir::new("rf113-unserved");
    let pipeline = "version: 1\nname: p\ntasks:\n  light:\n    command: [\"true\"]\n  heavy:\n    pool: big\n    command: [\"true\"]\n";
    std::fs::create_dir_all(d.path("state")).unwrap();
    {
        let mut store = Store::open(d.path("state").join("rustflow.db")).unwrap();
        let t = SystemClock.now();
        create_manual_run_with_params(&mut store, pipeline, None, ParamInput::None, t).unwrap();
        tick(&mut store, t).unwrap();
    }
    let (code, out, err) = workers_cmd(&d);
    assert_eq!(code, Some(0), "{err}");
    assert_eq!(
        out.trim(),
        "no workers registered\nwarning: 1 ready task needs pool big, no live worker serves it\nwarning: 1 ready task needs pool default, no live worker serves it"
    );
}
