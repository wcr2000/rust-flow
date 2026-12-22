//! RF-106 log sink: real UDP datagrams on the loopback interface.
//! See specs/RF-106-log-sink.md and docs/adr/ADR-025-log-sink.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::net::UdpSocket;
use std::time::Duration;

use rustflow_observability::sink::{LogSink, MAX_DATAGRAM_BYTES};

const TS: &str = "2026-12-22T18:00:00.000Z";

#[test]
fn lines_arrive_as_syslog_datagrams() {
    let collector = UdpSocket::bind("127.0.0.1:0").unwrap();
    collector
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let addr = collector.local_addr().unwrap();
    let sink = LogSink::open(&format!("udp://{addr}")).unwrap();
    assert_eq!(sink.target(), addr);

    let json = format!("{{\"ts\":\"{TS}\",\"level\":\"info\",\"pid\":11,\"msg\":\"listening\"}}");
    assert!(sink.line(false, TS, 11, &json));
    assert!(sink.line(true, TS, 11, "step failed"));

    let mut buf = [0u8; 2048];
    let (n, from) = collector.recv_from(&mut buf).unwrap();
    let first = String::from_utf8_lossy(&buf[..n]).into_owned();
    assert_eq!(first, format!("<14>1 {TS} - rustflow 11 - - {json}"));
    assert!(from.ip().is_loopback());

    let (n, _) = collector.recv_from(&mut buf).unwrap();
    let second = String::from_utf8_lossy(&buf[..n]).into_owned();
    assert_eq!(second, format!("<12>1 {TS} - rustflow 11 - - step failed"));
}

#[test]
fn an_oversized_line_is_dropped() {
    let collector = UdpSocket::bind("127.0.0.1:0").unwrap();
    collector
        .set_read_timeout(Some(Duration::from_millis(300)))
        .unwrap();
    let addr = collector.local_addr().unwrap();
    let sink = LogSink::open(&format!("udp://{addr}")).unwrap();

    let long = "x".repeat(MAX_DATAGRAM_BYTES);
    assert!(!sink.line(false, TS, 1, &long));
    let mut buf = [0u8; 64];
    assert!(collector.recv_from(&mut buf).is_err());

    assert!(sink.line(false, TS, 1, "short"));
    let mut buf = [0u8; 256];
    assert!(collector.recv_from(&mut buf).is_ok());
}

#[test]
fn a_sink_that_is_down_never_panics() {
    let addr = {
        let s = UdpSocket::bind("127.0.0.1:0").unwrap();
        s.local_addr().unwrap()
    };
    let sink = LogSink::open(&format!("udp://{addr}")).unwrap();
    let _ = sink.line(false, TS, 1, "one");
    let _ = sink.line(true, TS, 1, "two");
}
