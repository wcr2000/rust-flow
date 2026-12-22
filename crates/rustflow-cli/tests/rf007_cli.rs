//! RF-007: the `rustflow` binary end to end: validate, run, status, cancel,
//! logs and serve (API over a real socket, auth, loopback default, signals).
//! See specs/RF-007-cli-and-api.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant};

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
        .env_remove("RUSTFLOW_API_TOKEN");
    c
}

fn rustflow(args: &[&str]) -> Output {
    cmd(args).output().unwrap()
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

/// Lines of a child's stdout, read on a separate thread.
fn lines(child: &mut Child) -> Receiver<String> {
    let out = child.stdout.take().unwrap();
    let (tx, rx) = channel();
    std::thread::spawn(move || {
        for line in BufReader::new(out).lines() {
            match line {
                Ok(l) => {
                    if tx.send(l).is_err() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    });
    rx
}

fn wait_line(rx: &Receiver<String>, pred: impl Fn(&str) -> bool, what: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match rx.recv_timeout(left) {
            Ok(l) if pred(&l) => return l,
            Ok(_) => {}
            Err(e) => panic!("no line for {what}: {e}"),
        }
    }
}

fn wait_exit(child: &mut Child, limit: Duration) -> i32 {
    let deadline = Instant::now() + limit;
    loop {
        if let Some(st) = child.try_wait().unwrap() {
            return st.code().unwrap_or(-1);
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            panic!("child did not exit within {limit:?}");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn signal(child: &Child, sig: &str) {
    let st = Command::new("kill")
        .args([sig, &child.id().to_string()])
        .status()
        .unwrap();
    assert!(st.success());
}

const OK: &str = "version: 1\nname: hello\ntasks:\n  greet:\n    command: [sh, -c, 'echo hello from greet']\n  after:\n    command: [sh, -c, 'echo done >&2']\n    depends_on: [greet]\n";
const FAIL: &str =
    "version: 1\nname: broken_run\ntasks:\n  bad:\n    command: [sh, -c, 'exit 7']\n";
const SLOW: &str = "version: 1\nname: slow\ntasks:\n  wait:\n    command: [sleep, '30']\n";
const SLOW_TIMEOUT: &str = "version: 1\nname: slow_timeout\nrun_timeout_seconds: 1\ntasks:\n  wait:\n    command: [sleep, '30']\n";
const INVALID: &str = "version: 1\nname: cyc\ntasks:\n  a:\n    command: [x]\n    depends_on: [b]\n  b:\n    command: [x]\n    depends_on: [a]\n";

// ---- basics ----

#[test]
fn version_help_and_usage_errors() {
    let v = rustflow(&["--version"]);
    assert_eq!(v.status.code(), Some(0));
    assert!(text(&v.stdout).starts_with("rustflow "));
    let h = rustflow(&["help"]);
    assert_eq!(h.status.code(), Some(0));
    for c in ["validate", "serve", "run", "status", "cancel", "logs"] {
        assert!(text(&h.stdout).contains(c), "help lists {c}");
    }
    let u = rustflow(&["frobnicate"]);
    assert_eq!(u.status.code(), Some(2));
    assert!(text(&u.stderr).contains("frobnicate"));
    assert!(u.stdout.is_empty());
}

#[test]
fn validate_reports_ok_and_diagnostics() {
    let d = TempDir::new("cli-validate");
    let good = d.write("good.yaml", OK);
    let bad = d.write("bad.yaml", INVALID);
    let o = rustflow(&["validate", good.to_str().unwrap()]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    assert_eq!(
        text(&o.stdout),
        format!("ok: {}: hello (2 tasks)\n", good.display())
    );
    let o = rustflow(&[
        "validate",
        good.to_str().unwrap(),
        bad.to_str().unwrap(),
        "/nonexistent/x.yaml",
    ]);
    assert_eq!(o.status.code(), Some(1));
    let err = text(&o.stderr);
    assert!(
        err.contains(&bad.display().to_string()) && err.contains("cycle"),
        "{err}"
    );
    assert!(err.contains("/nonexistent/x.yaml"), "{err}");
    assert!(
        text(&o.stdout).contains("ok: "),
        "valid file still reported"
    );
    assert!(!d.path("state").exists() && !Path::new(".rustflow").join("never").exists());
}

// ---- run, status, logs ----

#[test]
fn run_executes_in_the_foreground_and_status_and_logs_read_the_result() {
    let d = TempDir::new("cli-run");
    let p = d.write("hello.yaml", OK);
    let state = d.state();
    let o = rustflow(&[
        "run",
        p.to_str().unwrap(),
        "--state-dir",
        &state,
        "--key",
        "first",
    ]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    let out = text(&o.stdout);
    let run_id = out
        .lines()
        .next()
        .unwrap()
        .trim_start_matches("run ")
        .to_owned();
    assert!(out.contains("succeeded"), "{out}");
    let mode = std::fs::metadata(&state).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o700, "state dir mode");

    let s = rustflow(&["status", &run_id, "--state-dir", &state]);
    assert_eq!(s.status.code(), Some(0));
    let st = text(&s.stdout);
    assert!(st.contains("hello") && st.contains("succeeded"), "{st}");
    assert!(st.contains("greet") && st.contains("after"), "{st}");

    let list = rustflow(&["status", "--state-dir", &state]);
    assert!(text(&list.stdout).contains(&run_id));

    let l = rustflow(&["logs", &run_id, "--state-dir", &state]);
    assert_eq!(l.status.code(), Some(0), "{}", text(&l.stderr));
    let logs = text(&l.stdout);
    assert!(logs.contains("== greet attempt 1 =="), "{logs}");
    assert!(logs.contains("hello from greet"), "{logs}");
    assert!(logs.contains("done"), "{logs}");
    let only = text(&rustflow(&["logs", &run_id, "--task", "after", "--state-dir", &state]).stdout);
    assert!(
        !only.contains("hello from greet") && only.contains("done"),
        "{only}"
    );

    // Running the same key again does not start a second run.
    let again = rustflow(&[
        "run",
        p.to_str().unwrap(),
        "--state-dir",
        &state,
        "--key",
        "first",
    ]);
    assert_eq!(again.status.code(), Some(0));
    assert!(text(&again.stdout).starts_with(&format!("run {run_id}")));

    for (args, code) in [
        (vec!["status", "missing"], 1),
        (vec!["logs", "missing"], 1),
        (vec!["logs", run_id.as_str(), "--task", "nope"], 1),
        (
            vec!["logs", run_id.as_str(), "--task", "greet", "--attempt", "9"],
            1,
        ),
        (vec!["cancel", run_id.as_str()], 1),
    ] {
        let mut a = args.clone();
        a.extend(["--state-dir", state.as_str()]);
        assert_eq!(rustflow(&a).status.code(), Some(code), "{a:?}");
    }
}

#[test]
fn a_failed_run_exits_1() {
    let d = TempDir::new("cli-fail");
    let p = d.write("f.yaml", FAIL);
    let o = rustflow(&["run", p.to_str().unwrap(), "--state-dir", &d.state()]);
    assert_eq!(o.status.code(), Some(1));
    assert!(text(&o.stdout).contains("failed"));
    let bad = d.write("bad.yaml", INVALID);
    let o = rustflow(&["run", bad.to_str().unwrap(), "--state-dir", &d.state()]);
    assert_eq!(o.status.code(), Some(1));
    assert!(text(&o.stderr).contains("cycle"));
}

#[test]
fn cancel_from_another_process_stops_a_foreground_run() {
    let d = TempDir::new("cli-cancel");
    let p = d.write("slow.yaml", SLOW);
    let state = d.state();
    let mut child = cmd(&["run", p.to_str().unwrap(), "--state-dir", &state])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let rx = lines(&mut child);
    let first = wait_line(&rx, |l| l.starts_with("run "), "run id");
    let run_id = first.trim_start_matches("run ").to_owned();
    wait_line(
        &rx,
        |l| l.contains("wait") && l.contains("running"),
        "task started",
    );
    let started = Instant::now();
    let c = rustflow(&["cancel", &run_id, "--state-dir", &state]);
    assert_eq!(c.status.code(), Some(0), "{}", text(&c.stderr));
    assert_eq!(wait_exit(&mut child, Duration::from_secs(20)), 1);
    assert!(started.elapsed() < Duration::from_secs(20));
    let s = text(&rustflow(&["status", &run_id, "--state-dir", &state]).stdout);
    assert!(s.contains("canceled"), "{s}");
}

#[test]
fn a_run_past_its_timeout_ends_failed_and_says_timed_out() {
    let d = TempDir::new("cli-timeout");
    let p = d.write("timeout.yaml", SLOW_TIMEOUT);
    let state = d.state();
    let started = Instant::now();
    let o = rustflow(&["run", p.to_str().unwrap(), "--state-dir", &state]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "the run stopped for its timeout, not the task's own 30 s"
    );
    let out = text(&o.stdout);
    let run_id = out
        .lines()
        .next()
        .unwrap()
        .trim_start_matches("run ")
        .to_owned();
    assert!(out.contains("failed"), "{out}");
    let s = text(&rustflow(&["status", &run_id, "--state-dir", &state]).stdout);
    assert!(s.contains("failed (timed out)"), "{s}");
}

#[test]
fn sigterm_stops_a_foreground_run_and_records_an_unknown_outcome() {
    let d = TempDir::new("cli-sigterm");
    let p = d.write("slow.yaml", SLOW);
    let state = d.state();
    let mut child = cmd(&["run", p.to_str().unwrap(), "--state-dir", &state])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let rx = lines(&mut child);
    let run_id = wait_line(&rx, |l| l.starts_with("run "), "run id")
        .trim_start_matches("run ")
        .to_owned();
    wait_line(&rx, |l| l.contains("running"), "task started");
    signal(&child, "-TERM");
    assert_eq!(wait_exit(&mut child, Duration::from_secs(20)), 1);
    let s = text(&rustflow(&["status", &run_id, "--state-dir", &state]).stdout);
    assert!(s.contains("needs_review"), "{s}");
}

// ---- serve ----

fn http(addr: SocketAddr, method: &str, path: &str, token: Option<&str>) -> (u16, String) {
    let mut c = TcpStream::connect(addr).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    let auth = token
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    write!(
        c,
        "{method} {path} HTTP/1.1\r\nHost: test\r\n{auth}Content-Length: 0\r\n\r\n"
    )
    .unwrap();
    let mut out = String::new();
    c.read_to_string(&mut out).unwrap();
    let status: u16 = out[9..12].parse().unwrap();
    let body = out
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_owned())
        .unwrap_or_default();
    (status, body)
}

fn json_str(body: &str, name: &str) -> Option<String> {
    let key = format!("\"{name}\":\"");
    let start = body.find(&key)? + key.len();
    let end = body[start..].find('"')? + start;
    Some(body[start..end].to_owned())
}

#[test]
fn serve_exposes_an_authenticated_api_on_loopback_and_runs_work() {
    let d = TempDir::new("cli-serve");
    d.write("dags/hello.yaml", OK);
    d.write("dags/broken.yml", INVALID);
    d.write("dags/dup.yaml", &OK.replace("greet", "other"));
    d.write("dags/notes.txt", "not a pipeline");
    d.write("dags/sub/deep.yaml", SLOW);
    let state = d.state();
    let mut child = cmd(&[
        "serve",
        "--pipelines",
        d.path("dags").to_str().unwrap(),
        "--bind",
        "127.0.0.1:0",
        "--state-dir",
        &state,
        "--parallel",
        "2",
    ])
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .unwrap();
    let rx = lines(&mut child);
    let listening = wait_line(&rx, |l| l.starts_with("listening on "), "listening");
    let addr: SocketAddr = listening
        .trim_start_matches("listening on ")
        .parse()
        .unwrap();
    assert!(addr.ip().is_loopback());

    let token_path = d.path("state/api-token");
    let mode = std::fs::metadata(&token_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600, "token file mode");
    let token = std::fs::read_to_string(&token_path)
        .unwrap()
        .trim()
        .to_owned();
    assert_eq!(token.len(), 64);

    assert_eq!(http(addr, "GET", "/api/v1/health/live", None).0, 200);
    assert_eq!(http(addr, "GET", "/api/v1/health/ready", None).0, 200);
    let (code, body) = http(addr, "POST", "/api/v1/workflows/hello/runs", None);
    assert_eq!(code, 401, "{body}");
    assert_eq!(http(addr, "GET", "/api/v1/runs", None).0, 401);
    assert_eq!(
        http(
            addr,
            "GET",
            "/api/v1/runs",
            Some("wrong-token-wrong-token-wrong-token")
        )
        .0,
        401
    );

    let (code, list) = http(addr, "GET", "/api/v1/workflows", Some(&token));
    assert_eq!(code, 200);
    assert!(list.contains("\"name\":\"hello\""), "{list}");
    assert!(
        !list.contains("\"name\":\"cyc\"") && !list.contains("\"name\":\"slow\""),
        "{list}"
    );

    let (code, created) = http(addr, "POST", "/api/v1/workflows/hello/runs", Some(&token));
    assert_eq!(code, 201, "{created}");
    let run_id = json_str(&created, "run_id").unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let (_, run) = http(addr, "GET", &format!("/api/v1/runs/{run_id}"), Some(&token));
        if json_str(&run, "state").as_deref() == Some("succeeded") {
            break;
        }
        assert!(Instant::now() < deadline, "run did not finish: {run}");
        std::thread::sleep(Duration::from_millis(100));
    }
    let (_, tasks) = http(
        addr,
        "GET",
        &format!("/api/v1/runs/{run_id}/tasks"),
        Some(&token),
    );
    let marker = "\"attempt_history\":[{\"attempt_id\":";
    let start = tasks.find(marker).unwrap() + marker.len();
    let attempt: i64 = tasks[start..]
        .split(|c: char| !c.is_ascii_digit())
        .next()
        .unwrap()
        .parse()
        .unwrap();
    let (code, logs) = http(
        addr,
        "GET",
        &format!("/api/v1/attempts/{attempt}/logs"),
        Some(&token),
    );
    assert_eq!(code, 200);
    assert!(
        logs.contains("hello from greet") || logs.contains("done"),
        "{logs}"
    );

    // The CLI sees the same store while the server runs.
    let s = text(&rustflow(&["status", &run_id, "--state-dir", &state]).stdout);
    assert!(s.contains("succeeded"), "{s}");

    signal(&child, "-TERM");
    assert_eq!(wait_exit(&mut child, Duration::from_secs(20)), 0);
    let mut err = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut err)
        .unwrap();
    assert!(err.contains("broken.yml"), "invalid file reported: {err}");
    assert!(
        err.contains("dup.yaml") && err.contains("hello"),
        "duplicate reported: {err}"
    );
    assert!(
        !err.contains(&token) && !listening.contains(&token),
        "token never printed"
    );
    assert!(err.contains("api-token"), "token location printed: {err}");
}

#[test]
fn serve_refuses_a_public_address_unless_allowed() {
    let d = TempDir::new("cli-bind");
    d.write("dags/hello.yaml", OK);
    let o = rustflow(&[
        "serve",
        "--pipelines",
        d.path("dags").to_str().unwrap(),
        "--bind",
        "0.0.0.0:0",
        "--state-dir",
        &d.state(),
    ]);
    assert_eq!(o.status.code(), Some(2));
    assert!(text(&o.stderr).contains("loopback"), "{}", text(&o.stderr));
    assert!(text(&o.stderr).contains("--allow-remote"));

    let mut child = cmd(&[
        "serve",
        "--pipelines",
        d.path("dags").to_str().unwrap(),
        "--bind",
        "0.0.0.0:0",
        "--allow-remote",
        "--state-dir",
        &d.state(),
    ])
    .stdout(Stdio::piped())
    .stderr(Stdio::null())
    .spawn()
    .unwrap();
    let rx = lines(&mut child);
    let l = wait_line(&rx, |l| l.starts_with("listening on "), "listening");
    assert!(l.contains("0.0.0.0:"), "{l}");
    signal(&child, "-INT");
    assert_eq!(wait_exit(&mut child, Duration::from_secs(20)), 0);
}

#[test]
fn serve_uses_a_token_file_and_refuses_a_weak_one() {
    let d = TempDir::new("cli-token");
    d.write("dags/hello.yaml", OK);
    let weak = d.write("weak", "short\n");
    let o = rustflow(&[
        "serve",
        "--pipelines",
        d.path("dags").to_str().unwrap(),
        "--bind",
        "127.0.0.1:0",
        "--state-dir",
        &d.state(),
        "--token-file",
        weak.to_str().unwrap(),
    ]);
    assert_eq!(o.status.code(), Some(2));
    assert!(!text(&o.stderr).contains("short"), "token not echoed");
    let o = cmd(&[
        "serve",
        "--pipelines",
        d.path("dags").to_str().unwrap(),
        "--bind",
        "127.0.0.1:0",
        "--state-dir",
        &d.state(),
    ])
    .env("RUSTFLOW_API_TOKEN", "")
    .output()
    .unwrap();
    assert_eq!(o.status.code(), Some(2), "an empty variable is not a token");

    let strong = "s".repeat(40);
    let file = d.write("strong", &format!("  {strong}\n"));
    let mut child = cmd(&[
        "serve",
        "--pipelines",
        d.path("dags").to_str().unwrap(),
        "--bind",
        "127.0.0.1:0",
        "--state-dir",
        &d.state(),
        "--token-file",
        file.to_str().unwrap(),
    ])
    .stdout(Stdio::piped())
    .stderr(Stdio::null())
    .spawn()
    .unwrap();
    let rx = lines(&mut child);
    let addr: SocketAddr = wait_line(&rx, |l| l.starts_with("listening on "), "listening")
        .trim_start_matches("listening on ")
        .parse()
        .unwrap();
    assert_eq!(http(addr, "GET", "/api/v1/workflows", Some(&strong)).0, 200);
    assert!(
        !d.path("state/api-token").exists(),
        "no token generated when one is given"
    );
    signal(&child, "-TERM");
    assert_eq!(wait_exit(&mut child, Duration::from_secs(20)), 0);
}
