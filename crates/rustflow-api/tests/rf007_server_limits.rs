//! RF-007: the server's limits hold against slow and excess clients.
//! See specs/RF-007-cli-and-api.md, section HTTP API (limits).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use rustflow_api::{ApiState, Server, Token};
use rustflow_storage::Store;

const TOKEN: &str = "0123456789abcdef0123456789abcdef-test";

fn start(read_timeout: Duration, max: usize) -> (SocketAddr, Arc<AtomicBool>, JoinHandle<()>) {
    let state = Arc::new(ApiState::new(
        Store::open_in_memory().unwrap(),
        Token::new(TOKEN).unwrap(),
    ));
    let server = Server::bind("127.0.0.1:0".parse().unwrap(), false, state)
        .unwrap()
        .with_limits(read_timeout, max);
    let addr = server.local_addr();
    let stop = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&stop);
    let handle = std::thread::spawn(move || server.run(&flag));
    (addr, stop, handle)
}

/// Send one byte of a request head every `every` until the server closes
/// the connection or `max` passes. Returns the stream for reading.
fn trickle(addr: SocketAddr, every: Duration, max: Duration) -> (TcpStream, JoinHandle<()>) {
    let c = TcpStream::connect(addr).unwrap();
    let mut w = c.try_clone().unwrap();
    let h = std::thread::spawn(move || {
        let start = Instant::now();
        let head = b"GET /api/v1/health/live HTTP/1.1\r\nX-Slow: ";
        let mut i = 0usize;
        while start.elapsed() < max {
            let byte = head.get(i).copied().unwrap_or(b'a');
            if w.write_all(&[byte]).is_err() {
                return;
            }
            i += 1;
            std::thread::sleep(every);
        }
    });
    (c, h)
}

#[test]
fn a_client_that_sends_one_byte_at_a_time_is_cut_off_at_the_request_limit() {
    let (addr, stop, handle) = start(Duration::from_secs(1), 4);
    let started = Instant::now();
    let (mut c, writer) = trickle(addr, Duration::from_millis(100), Duration::from_secs(8));
    c.set_read_timeout(Some(Duration::from_secs(8))).unwrap();
    let mut out = Vec::new();
    let _ = c.read_to_end(&mut out);
    let took = started.elapsed();
    assert!(
        took < Duration::from_secs(4),
        "the connection stayed open {took:?} although each read made progress"
    );
    assert!(
        out.is_empty(),
        "no response is owed to an unfinished request"
    );
    drop(c);
    writer.join().unwrap();
    stop.store(true, Ordering::SeqCst);
    handle.join().unwrap();
}

#[test]
fn excess_clients_get_503_and_slow_clients_cannot_delay_accept_or_stop() {
    let (addr, stop, handle) = start(Duration::from_secs(30), 1);
    // Holds the only slot for up to 30 s without finishing its request.
    let (holder, holder_writer) =
        trickle(addr, Duration::from_millis(200), Duration::from_secs(20));
    std::thread::sleep(Duration::from_millis(300));

    // Slow clients beyond the limit must not stall the accept loop.
    let mut slow = Vec::new();
    for _ in 0..3 {
        slow.push(trickle(
            addr,
            Duration::from_millis(200),
            Duration::from_secs(20),
        ));
    }
    let started = Instant::now();
    let mut c = TcpStream::connect(addr).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    c.write_all(b"GET /api/v1/health/live HTTP/1.1\r\n\r\n")
        .unwrap();
    let mut out = Vec::new();
    let _ = c.read_to_end(&mut out);
    let text = String::from_utf8_lossy(&out);
    assert!(text.starts_with("HTTP/1.1 503 "), "{text}");
    assert!(text.contains("too many connections"), "{text}");
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "the refusal took {:?}",
        started.elapsed()
    );

    // Stop is honored promptly while slow clients are still connected.
    let stopping = Instant::now();
    stop.store(true, Ordering::SeqCst);
    handle.join().unwrap();
    assert!(
        stopping.elapsed() < Duration::from_secs(1),
        "stop took {:?}",
        stopping.elapsed()
    );
    let _ = holder.shutdown(std::net::Shutdown::Both);
    for (s, w) in slow {
        let _ = s.shutdown(std::net::Shutdown::Both);
        w.join().unwrap();
    }
    holder_writer.join().unwrap();
}
