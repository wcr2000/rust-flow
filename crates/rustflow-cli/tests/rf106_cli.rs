//! RF-106 log sink end to end with the real binary: `serve` ships its log
//! lines to a UDP collector. See specs/RF-106-log-sink.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{BufRead, BufReader};
use std::net::UdpSocket;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

const BIN: &str = env!("CARGO_BIN_EXE_rustflow");
const TOKEN: &str = "0123456789abcdef0123456789abcdef-rf106";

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

#[test]
fn serve_ships_its_log_lines_to_a_udp_sink() {
    let collector = UdpSocket::bind("127.0.0.1:0").unwrap();
    collector
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let sink = collector.local_addr().unwrap();
    let d = TempDir::new("rf106");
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
        .env_remove("RUSTFLOW_LOG_SINK")
        .env("RUSTFLOW_API_TOKEN", TOKEN)
        .env("RUSTFLOW_LOG_FORMAT", "json")
        .env("RUSTFLOW_LOG_SINK", format!("udp://{sink}"))
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    // stdout still carries the line, JSON as before.
    let first = BufReader::new(child.stdout.take().unwrap())
        .lines()
        .next()
        .unwrap()
        .unwrap();
    assert!(first.starts_with("{\"ts\":\""), "{first}");
    assert!(first.contains("\"msg\":\"listening on "), "{first}");

    // The same line arrives at the collector as a syslog message.
    let mut buf = [0u8; 4096];
    loop {
        let (n, _) = collector.recv_from(&mut buf).unwrap();
        let datagram = String::from_utf8_lossy(&buf[..n]).into_owned();
        if datagram.contains("\"msg\":\"listening on ") {
            assert!(datagram.starts_with("<14>1 "), "{datagram}");
            assert!(datagram.contains(" - rustflow "), "{datagram}");
            assert!(datagram.ends_with(&format!(" - - {first}")), "{datagram}");
            break;
        }
    }

    let _ = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status();
    assert!(child.wait().unwrap().success());
}

#[test]
fn a_bad_log_sink_is_a_usage_error() {
    let d = TempDir::new("rf106-bad");
    let o = Command::new(BIN)
        .args(["worker", "--state-dir", d.0.join("state").to_str().unwrap()])
        .env_remove("RUSTFLOW_HOME")
        .env_remove("RUSTFLOW_LOG_FORMAT")
        .env_remove("RUSTFLOW_LOG_SINK")
        .env("RUSTFLOW_LOG_SINK", "http://127.0.0.1:5140")
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&o.stderr).contains("RUSTFLOW_LOG_SINK"));
}
