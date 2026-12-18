//! The TCP server: loopback-only by default, one request per connection,
//! a thread per connection up to a fixed limit.

use std::fmt;
use std::io::{self, BufReader, Read};
use std::net::{IpAddr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use rustflow_core::{Clock, SystemClock, random_hex};

use crate::handlers::{ApiState, handle};
use crate::http::{ParseError, Response, parse_request, write_response};
use crate::json::Obj;

/// Most connections handled at once; more get 503.
pub const MAX_CONNECTIONS: usize = 64;
/// How long reading a request may take.
pub const READ_TIMEOUT: Duration = Duration::from_secs(10);
/// How often the accept loop checks the stop flag.
const POLL: Duration = Duration::from_millis(50);

/// Why an address may not be bound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BindError {
    /// The address is not loopback and remote access was not allowed.
    NotLoopback(SocketAddr),
}

impl fmt::Display for BindError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotLoopback(a) => write!(
                f,
                "{a} is not a loopback address; the API listens on loopback only \
                 (127.0.0.0/8 or ::1) unless --allow-remote is given"
            ),
        }
    }
}

impl std::error::Error for BindError {}

/// Refuse a non-loopback address unless `allow_remote`. An IPv4-mapped IPv6
/// address is not loopback here, because whether it reaches 127.0.0.1
/// depends on system settings.
pub fn check_bind(addr: SocketAddr, allow_remote: bool) -> Result<(), BindError> {
    let loopback = match addr.ip() {
        IpAddr::V4(ip) => ip.is_loopback(),
        IpAddr::V6(ip) => ip.is_loopback(),
    };
    if loopback || allow_remote {
        Ok(())
    } else {
        Err(BindError::NotLoopback(addr))
    }
}

/// A bound API server.
#[derive(Debug)]
pub struct Server {
    listener: TcpListener,
    addr: SocketAddr,
    state: Arc<ApiState>,
}

impl Server {
    /// Bind `addr` after [`check_bind`]. A refused address is an error of
    /// kind `PermissionDenied` whose message says why.
    pub fn bind(addr: SocketAddr, allow_remote: bool, state: Arc<ApiState>) -> io::Result<Self> {
        check_bind(addr, allow_remote)
            .map_err(|e| io::Error::new(io::ErrorKind::PermissionDenied, e.to_string()))?;
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        let addr = listener.local_addr()?;
        Ok(Self {
            listener,
            addr,
            state,
        })
    }

    /// The bound address (with the real port when port 0 was asked for).
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Accept connections until `stop` is set, then close the listener.
    /// Requests already being answered finish on their own threads.
    pub fn run(self, stop: &AtomicBool) {
        let active = Arc::new(AtomicUsize::new(0));
        while !stop.load(Ordering::SeqCst) {
            match self.listener.accept() {
                Ok((stream, _)) => {
                    if stream.set_nonblocking(false).is_err() {
                        continue;
                    }
                    if active.fetch_add(1, Ordering::SeqCst) >= MAX_CONNECTIONS {
                        active.fetch_sub(1, Ordering::SeqCst);
                        refuse_busy(stream);
                        continue;
                    }
                    let state = Arc::clone(&self.state);
                    let counter = Arc::clone(&active);
                    let spawned = std::thread::Builder::new()
                        .name("rustflow-api-conn".to_owned())
                        .spawn(move || {
                            serve_connection(stream, &state);
                            counter.fetch_sub(1, Ordering::SeqCst);
                        });
                    if spawned.is_err() {
                        active.fetch_sub(1, Ordering::SeqCst);
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => std::thread::sleep(POLL),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                // Per-connection failures (for example the client reset
                // before accept finished) must not stop the server.
                Err(_) => std::thread::sleep(POLL),
            }
        }
    }
}

fn error_response(status: u16, code: &str, message: &str) -> Response {
    let id = random_hex(8);
    let body = Obj::new()
        .raw(
            "error",
            &Obj::new()
                .str("code", code)
                .str("message", message)
                .str("request_id", &id)
                .finish(),
        )
        .finish();
    Response {
        status,
        headers: vec![
            ("Content-Type".to_owned(), "application/json".to_owned()),
            ("X-Request-Id".to_owned(), id),
        ],
        body,
    }
}

fn refuse_busy(mut stream: TcpStream) {
    let _ = stream.set_write_timeout(Some(Duration::from_secs(1)));
    let _ = write_response(
        &mut stream,
        &error_response(503, "unavailable", "too many connections"),
    );
    close_gracefully(stream);
}

fn serve_connection(stream: TcpStream, state: &ApiState) {
    let _ = stream.set_read_timeout(Some(READ_TIMEOUT));
    let _ = stream.set_write_timeout(Some(READ_TIMEOUT));
    let Ok(read_half) = stream.try_clone() else {
        return;
    };
    let mut reader = BufReader::new(read_half);
    let response = match parse_request(&mut reader) {
        Ok(req) => handle(state, &req, SystemClock.now()),
        Err(ParseError::TooLarge(why)) => error_response(413, "payload_too_large", why),
        Err(ParseError::Malformed(why)) => error_response(400, "invalid_request", why),
        // Timed out or reset: there is no one to answer.
        Err(ParseError::Io(_)) => return,
    };
    let mut out = &stream;
    let _ = write_response(&mut out, &response);
    close_gracefully(stream);
}

/// Stop writing, then read and drop what the client still sends (bounded),
/// so the kernel does not reset the connection and lose the response.
fn close_gracefully(stream: TcpStream) {
    let _ = stream.shutdown(Shutdown::Write);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = io::copy(&mut (&stream).take(2 * 1024 * 1024), &mut io::sink());
}
