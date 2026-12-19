//! RF-131 end to end with the real binary: JSON log lines and `/metrics`.
//! See specs/RF-131-metrics-and-logs.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

const BIN: &str = env!("CARGO_BIN_EXE_rustflow");
const TOKEN: &str = "0123456789abcdef0123456789abcdef-rf131";

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!("rustflow-{tag}-{}-{n}", std::process::id()));
        std::fs::create_dir_all(dir.join("dags")).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn get(addr: SocketAddr, path: &str, token: &str) -> String {
    let mut c = TcpStream::connect(addr).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    write!(
        c,
        "GET {path} HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer {token}\r\n\r\n"
    )
    .unwrap();
    let mut out = String::new();
    c.read_to_string(&mut out).unwrap();
    out
}

#[test]
fn serve_logs_json_lines_and_serves_metrics() {
    let d = TempDir::new("rf131");
    let mut child = Command::new(BIN)
        .args([
            "serve",
            "--pipelines",
            d.0.join("dags").to_str().unwrap(),
            "--bind",
            "127.0.0.1:0",
            "--state-dir",
            d.0.join("state").to_str().unwrap(),
        ])
        .env_remove("RUSTFLOW_HOME")
        .env_remove("RUSTFLOW_LOG_FORMAT")
        .env("RUSTFLOW_API_TOKEN", TOKEN)
        .env("RUSTFLOW_LOG_FORMAT", "json")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let first = lines.next().unwrap().unwrap();
    assert!(first.starts_with("{\"ts\":\""), "{first}");
    assert!(first.contains("\"level\":\"info\""), "{first}");
    let key = "\"msg\":\"listening on ";
    let at = first.find(key).unwrap() + key.len();
    let addr: SocketAddr = first[at..].split('"').next().unwrap().parse().unwrap();

    // Wait until this serve leads, so the lease shows in the metrics.
    loop {
        let l = lines.next().unwrap().unwrap();
        if l.contains("\"msg\":\"scheduling: ") {
            break;
        }
    }
    let ok = get(addr, "/metrics", TOKEN);
    assert!(ok.starts_with("HTTP/1.1 200"), "{ok}");
    assert!(ok.contains("rustflow_store_up 1"), "{ok}");
    assert!(
        ok.contains("rustflow_scheduler_leader{holder=\"serve-"),
        "{ok}"
    );
    let denied = get(addr, "/metrics", "not-the-token-not-the-token-xxxxx");
    assert!(denied.starts_with("HTTP/1.1 401"), "{denied}");

    let _ = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status();
    assert!(child.wait().unwrap().success());
}

#[test]
fn an_unknown_log_format_is_a_usage_error() {
    let d = TempDir::new("rf131-bad");
    let o = Command::new(BIN)
        .args(["worker", "--state-dir", d.0.join("state").to_str().unwrap()])
        .env_remove("RUSTFLOW_HOME")
        .env_remove("RUSTFLOW_LOG_FORMAT")
        .env("RUSTFLOW_LOG_FORMAT", "yaml")
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&o.stderr).contains("RUSTFLOW_LOG_FORMAT"));
}
