//! The TCP server: loopback-only by default, one request per connection,
//! a thread per connection up to a fixed limit.

use std::fmt;
use std::io::{self, BufReader, Read};
use std::net::{IpAddr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use rustflow_core::{Clock, SystemClock, random_hex};

use crate::handlers::{ApiState, handle};
use crate::http::{ParseError, Response, parse_request, write_response};
use crate::json::Obj;

/// Most connections handled at once; more get 503.
pub const MAX_CONNECTIONS: usize = 64;
/// How long reading a whole request may take, counted from accept. The
/// limit is on the request, not on each read, so a client sending one byte
/// at a time is still cut off.
pub const READ_TIMEOUT: Duration = Duration::from_secs(10);
/// How long the server waits for a client to close after its response.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);
/// Most bytes read and dropped while waiting for a client to close.
const CLOSE_DRAIN_BYTES: u64 = 64 * 1024;
/// Most busy refusals closed on their own threads at once; beyond this a
/// refused connection is closed at once.
const MAX_REFUSALS: usize = 16;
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
    read_timeout: Duration,
    max_connections: usize,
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
            read_timeout: READ_TIMEOUT,
            max_connections: MAX_CONNECTIONS,
        })
    }

    /// Change the request read limit and the connection limit from
    /// [`READ_TIMEOUT`] and [`MAX_CONNECTIONS`]. Both are clamped to at
    /// least 1 (millisecond, connection).
    #[must_use]
    pub fn with_limits(mut self, read_timeout: Duration, max_connections: usize) -> Self {
        self.read_timeout = read_timeout.max(Duration::from_millis(1));
        self.max_connections = max_connections.max(1);
        self
    }

    /// The bound address (with the real port when port 0 was asked for).
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Accept connections until `stop` is set, then close the listener.
    /// Requests already being answered finish on their own threads; none
    /// of them can delay the accept loop or its stop.
    pub fn run(self, stop: &AtomicBool) {
        let active = Arc::new(AtomicUsize::new(0));
        let refusing = Arc::new(AtomicUsize::new(0));
        while !stop.load(Ordering::SeqCst) {
            match self.listener.accept() {
                Ok((stream, _)) => {
                    if stream.set_nonblocking(false).is_err() {
                        continue;
                    }
                    let Some(slot) = Slot::take(&active, self.max_connections) else {
                        refuse_busy(stream, &refusing);
                        continue;
                    };
                    let state = Arc::clone(&self.state);
                    let read_timeout = self.read_timeout;
                    // A failed spawn drops the closure, its stream and its
                    // slot, which closes the connection and frees the slot.
                    let _ = std::thread::Builder::new()
                        .name("rustflow-api-conn".to_owned())
                        .spawn(move || {
                            let _slot = slot;
                            serve_connection(stream, &state, read_timeout);
                        });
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

/// One counted connection; dropping it frees the place, also on panic.
struct Slot(Arc<AtomicUsize>);

impl Slot {
    fn take(counter: &Arc<AtomicUsize>, limit: usize) -> Option<Self> {
        if counter.fetch_add(1, Ordering::SeqCst) >= limit {
            counter.fetch_sub(1, Ordering::SeqCst);
            None
        } else {
            Some(Self(Arc::clone(counter)))
        }
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Reads from a stream until a fixed point in time: before each read the
/// socket timeout is set to the time left, and once none is left a read
/// fails with `TimedOut`.
struct DeadlineReader<'a> {
    stream: &'a TcpStream,
    deadline: Instant,
}

impl Read for DeadlineReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let left = self.deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "request read time limit reached",
            ));
        }
        self.stream.set_read_timeout(Some(left))?;
        let mut s = self.stream;
        s.read(buf)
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

/// Answer 503 without ever blocking the accept loop: the short response is
/// written with a small timeout, and waiting for the client to close runs
/// on its own thread (a bounded number of them; beyond that the connection
/// is closed at once).
fn refuse_busy(mut stream: TcpStream, refusing: &Arc<AtomicUsize>) {
    let _ = stream.set_write_timeout(Some(Duration::from_millis(100)));
    let _ = write_response(
        &mut stream,
        &error_response(503, "unavailable", "too many connections"),
    );
    let Some(slot) = Slot::take(refusing, MAX_REFUSALS) else {
        let _ = stream.shutdown(Shutdown::Both);
        return;
    };
    let _ = std::thread::Builder::new()
        .name("rustflow-api-busy".to_owned())
        .spawn(move || {
            let _slot = slot;
            close_gracefully(stream);
        });
}

fn serve_connection(stream: TcpStream, state: &ApiState, read_timeout: Duration) {
    let deadline = Instant::now() + read_timeout;
    let _ = stream.set_write_timeout(Some(read_timeout));
    let mut reader = BufReader::new(DeadlineReader {
        stream: &stream,
        deadline,
    });
    let response = match parse_request(&mut reader) {
        Ok(req) => handle(state, &req, SystemClock.now()),
        Err(ParseError::TooLarge(why)) => error_response(413, "payload_too_large", why),
        Err(ParseError::Malformed(why)) => error_response(400, "invalid_request", why),
        // Timed out or reset: there is no one to answer.
        Err(ParseError::Io(_)) => return,
    };
    drop(reader);
    let mut out = &stream;
    let _ = write_response(&mut out, &response);
    close_gracefully(stream);
}

/// Stop writing, then read and drop what the client still sends, for at
/// most [`CLOSE_TIMEOUT`] in total and [`CLOSE_DRAIN_BYTES`], so the kernel
/// does not reset the connection and lose the response.
fn close_gracefully(stream: TcpStream) {
    let _ = stream.shutdown(Shutdown::Write);
    let mut reader = DeadlineReader {
        stream: &stream,
        deadline: Instant::now() + CLOSE_TIMEOUT,
    };
    let _ = io::copy(&mut (&mut reader).take(CLOSE_DRAIN_BYTES), &mut io::sink());
}
