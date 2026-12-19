//! A small synchronous PostgreSQL client for the RustFlow store (RF-101).
//! See `specs/RF-101-postgres-store.md`.
//!
//! It speaks the frontend/backend protocol version 3 over TCP or a Unix
//! socket, authenticates with SCRAM-SHA-256, MD5 or a cleartext password,
//! and runs statements with the extended protocol: parameters are sent as
//! text with their types, results come back as text. It does not do TLS;
//! see the spec for how to reach a server that requires it.

pub mod crypto;

use std::fmt;
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::time::Duration;

/// Type OIDs this client sends.
pub mod oid {
    /// `boolean`.
    pub const BOOL: u32 = 16;
    /// `bytea`.
    pub const BYTEA: u32 = 17;
    /// `bigint`.
    pub const INT8: u32 = 20;
    /// `text`.
    pub const TEXT: u32 = 25;
    /// `double precision`.
    pub const FLOAT8: u32 = 701;
}

/// A statement parameter.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// SQL NULL of the given type OID.
    Null(u32),
    /// `bigint`.
    Int(i64),
    /// `double precision`.
    Float(f64),
    /// `text`.
    Text(String),
    /// `boolean`.
    Bool(bool),
    /// `bytea`.
    Bytes(Vec<u8>),
}

impl Value {
    fn type_oid(&self) -> u32 {
        match self {
            Self::Null(o) => *o,
            Self::Int(_) => oid::INT8,
            Self::Float(_) => oid::FLOAT8,
            Self::Text(_) => oid::TEXT,
            Self::Bool(_) => oid::BOOL,
            Self::Bytes(_) => oid::BYTEA,
        }
    }

    fn text(&self) -> Option<Vec<u8>> {
        match self {
            Self::Null(_) => None,
            Self::Int(n) => Some(n.to_string().into_bytes()),
            Self::Float(x) => Some(format!("{x:?}").into_bytes()),
            Self::Text(s) => Some(s.clone().into_bytes()),
            Self::Bool(b) => Some(if *b { b"t".to_vec() } else { b"f".to_vec() }),
            Self::Bytes(b) => Some(format!("\\x{}", crypto::hex(b)).into_bytes()),
        }
    }
}

/// A result row: each column's text, or `None` for NULL.
#[derive(Debug, Clone)]
pub struct Row {
    columns: Arc<Vec<Column>>,
    values: Vec<Option<Vec<u8>>>,
}

/// A result column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    /// Name.
    pub name: String,
    /// Type OID.
    pub type_oid: u32,
}

impl Row {
    /// Number of columns.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Whether the row has no columns.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// The columns.
    pub fn columns(&self) -> &[Column] {
        &self.columns
    }

    /// Column `i` as text; `Ok(None)` for NULL.
    pub fn text(&self, i: usize) -> Result<Option<&str>, Error> {
        match self.values.get(i) {
            None => Err(Error::Protocol(format!("no column {i}"))),
            Some(None) => Ok(None),
            Some(Some(b)) => std::str::from_utf8(b)
                .map(Some)
                .map_err(|_| Error::Protocol(format!("column {i} is not UTF-8"))),
        }
    }

    /// Column `i` as bytes: a `bytea` column decoded from its hex form,
    /// any other column's text as bytes; `Ok(None)` for NULL.
    pub fn bytes(&self, i: usize) -> Result<Option<Vec<u8>>, Error> {
        let Some(raw) = self
            .values
            .get(i)
            .ok_or_else(|| Error::Protocol(format!("no column {i}")))?
        else {
            return Ok(None);
        };
        let is_bytea = self
            .columns
            .get(i)
            .is_some_and(|c| c.type_oid == oid::BYTEA);
        if is_bytea && raw.starts_with(b"\\x") {
            let hexs = &raw[2..];
            if hexs.len() % 2 != 0 {
                return Err(Error::Protocol("odd bytea hex".to_owned()));
            }
            let mut out = Vec::with_capacity(hexs.len() / 2);
            for pair in hexs.chunks_exact(2) {
                let s =
                    std::str::from_utf8(pair).map_err(|_| Error::Protocol("bad bytea".into()))?;
                out.push(
                    u8::from_str_radix(s, 16).map_err(|_| Error::Protocol("bad bytea".into()))?,
                );
            }
            Ok(Some(out))
        } else {
            Ok(Some(raw.clone()))
        }
    }
}

/// An error from the server, the connection or the protocol.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The server reported an error.
    Server {
        /// SQLSTATE code, for example `23505` for a unique violation.
        code: String,
        /// Message.
        message: String,
        /// Detail, if any.
        detail: Option<String>,
    },
    /// Reading or writing the connection failed.
    Io(String),
    /// The server sent something this client does not expect.
    Protocol(String),
    /// Authentication failed or needs something this client lacks.
    Auth(String),
    /// The connection string is not usable.
    Config(String),
}

impl Error {
    /// The SQLSTATE of a server error.
    pub fn code(&self) -> Option<&str> {
        match self {
            Self::Server { code, .. } => Some(code),
            _ => None,
        }
    }

    /// Whether the connection is unusable after this error.
    pub fn is_fatal(&self) -> bool {
        matches!(self, Self::Io(_) | Self::Protocol(_))
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Server {
                code,
                message,
                detail,
            } => {
                write!(f, "{message} (SQLSTATE {code})")?;
                if let Some(d) = detail {
                    write!(f, ": {d}")?;
                }
                Ok(())
            }
            Self::Io(m) => write!(f, "connection error: {m}"),
            Self::Protocol(m) => write!(f, "protocol error: {m}"),
            Self::Auth(m) => write!(f, "authentication failed: {m}"),
            Self::Config(m) => write!(f, "bad connection string: {m}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Self::Io(e.to_string())
    }
}

/// A socket read or write that takes longer fails and breaks the
/// connection, so a silently dropped network cannot block a process for
/// ever. Longer than [`STATEMENT_TIMEOUT`], so a slow statement fails on
/// the server first.
pub const IO_TIMEOUT: Duration = Duration::from_secs(330);
/// Server setting: the longest one statement may run.
pub const STATEMENT_TIMEOUT: &str = "300s";
/// Server setting: the longest a statement waits for a lock (for RustFlow,
/// the write lock). Like SQLite's busy timeout, but longer.
pub const LOCK_TIMEOUT: &str = "60s";
/// Server setting: a transaction left idle this long is ended by the
/// server, releasing its locks (for example if this process stalls).
pub const IDLE_IN_TRANSACTION_TIMEOUT: &str = "60s";

/// Where and how to connect.
#[derive(Clone, PartialEq, Eq)]
pub struct Config {
    /// Host name or address, or a Unix socket directory (starts with `/`).
    pub host: String,
    /// Port.
    pub port: u16,
    /// User.
    pub user: String,
    /// Password, if any.
    pub password: Option<String>,
    /// Database.
    pub dbname: String,
    /// `application_name`.
    pub application_name: String,
    /// Connect timeout.
    pub connect_timeout: Duration,
    /// Server settings sent at startup (`options`, as in libpq), for
    /// example `-c search_path=rustflow`.
    pub options: Option<String>,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "[REDACTED]"))
            .field("dbname", &self.dbname)
            .finish_non_exhaustive()
    }
}

fn percent_decode(s: &str) -> Result<String, Error> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' {
            let hexs = s
                .get(i + 1..i + 3)
                .ok_or_else(|| Error::Config("bad percent escape".to_owned()))?;
            out.push(
                u8::from_str_radix(hexs, 16)
                    .map_err(|_| Error::Config("bad percent escape".to_owned()))?,
            );
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| Error::Config("escape is not UTF-8".to_owned()))
}

impl Config {
    /// Parse `postgres://user:password@host:port/dbname?options`. Options:
    /// `sslmode` (`disable`, `allow` or `prefer`; this client never uses
    /// TLS, so `require` and stronger are refused), `host` (a Unix socket
    /// directory), `application_name`, `connect_timeout` (seconds),
    /// `options` (server settings, for example `-c search_path=rustflow`).
    pub fn parse(url: &str) -> Result<Self, Error> {
        let rest = url
            .strip_prefix("postgres://")
            .or_else(|| url.strip_prefix("postgresql://"))
            .ok_or_else(|| Error::Config("expected postgres://".to_owned()))?;
        // The user part ends at the last `@` before the first `?` that
        // follows an `@`: a password with an unescaped `/` or `?` stays in
        // it, and an `@` in a query value does not end it.
        let first_at = rest.find('@');
        let limit = first_at
            .and_then(|a| rest[a..].find('?').map(|q| a + q))
            .unwrap_or(rest.len());
        let (userinfo, after) = match rest[..limit].rfind('@') {
            Some(at) => (Some(&rest[..at]), &rest[at + 1..]),
            None => (None, rest),
        };
        let (main, query) = after.split_once('?').unwrap_or((after, ""));
        let (hostport, dbname) = main.split_once('/').unwrap_or((main, ""));
        let (user, password) = match userinfo {
            Some(u) => match u.split_once(':') {
                Some((n, p)) => (percent_decode(n)?, Some(percent_decode(p)?)),
                None => (percent_decode(u)?, None),
            },
            None => (String::new(), None),
        };
        let (mut host, port) = if let Some(h) = hostport.strip_prefix('[') {
            let (h, after) = h
                .split_once(']')
                .ok_or_else(|| Error::Config("unclosed [".to_owned()))?;
            (h.to_owned(), after.strip_prefix(':'))
        } else {
            match hostport.rsplit_once(':') {
                Some((h, p)) => (h.to_owned(), Some(p)),
                None => (hostport.to_owned(), None),
            }
        };
        let port = match port {
            Some(p) if !p.is_empty() => p
                .parse()
                .map_err(|_| Error::Config("the port is not a number".to_owned()))?,
            _ => 5432,
        };
        let mut cfg = Self {
            host: String::new(),
            port,
            user,
            password,
            dbname: percent_decode(dbname)?,
            application_name: "rustflow".to_owned(),
            connect_timeout: Duration::from_secs(10),
            options: None,
        };
        for kv in query.split('&').filter(|s| !s.is_empty()) {
            let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
            let v = percent_decode(v)?;
            match k {
                "sslmode" => match v.as_str() {
                    "disable" | "allow" | "prefer" => {}
                    "require" | "verify-ca" | "verify-full" => {
                        return Err(Error::Config(format!(
                            "sslmode={v} needs TLS, which this client does not do yet"
                        )));
                    }
                    _ => return Err(Error::Config("unknown sslmode".to_owned())),
                },
                "host" => host = v,
                "application_name" => cfg.application_name = v,
                "options" => cfg.options = Some(v),
                "connect_timeout" => {
                    let secs: u64 = v
                        .parse()
                        .map_err(|_| Error::Config("connect_timeout is not a number".to_owned()))?;
                    cfg.connect_timeout = Duration::from_secs(secs.max(1));
                }
                other if other.bytes().all(|b| b.is_ascii_lowercase() || b == b'_') => {
                    return Err(Error::Config(format!("unknown option `{other}`")));
                }
                _ => return Err(Error::Config("unknown option".to_owned())),
            }
        }
        if host.is_empty() {
            host = "localhost".to_owned();
        }
        // A NUL would end a startup value early or add another setting.
        let fields = [
            Some(&cfg.user),
            cfg.password.as_ref(),
            Some(&cfg.dbname),
            Some(&cfg.application_name),
            cfg.options.as_ref(),
            Some(&host),
        ];
        if fields.into_iter().flatten().any(|f| f.contains('\0')) {
            return Err(Error::Config("the address contains a NUL byte".to_owned()));
        }
        if cfg.user.is_empty() {
            return Err(Error::Config("a user is required".to_owned()));
        }
        if cfg.dbname.is_empty() {
            cfg.dbname.clone_from(&cfg.user);
        }
        cfg.host = host;
        Ok(cfg)
    }
}

/// The largest message accepted from the server (RustFlow's rows are far
/// smaller); a larger length is treated as a broken connection.
const MAX_MESSAGE: usize = 64 << 20;

trait Stream: Read + Write + Send {}
impl<T: Read + Write + Send> Stream for T {}

/// One connection.
pub struct Client {
    reader: BufReader<Box<dyn Stream>>,
    writer: BufWriter<Box<dyn Stream>>,
    /// `I` idle, `T` in a transaction, `E` in a failed transaction.
    status: u8,
    broken: bool,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("status", &(self.status as char))
            .finish_non_exhaustive()
    }
}

fn put_cstr(buf: &mut Vec<u8>, s: &str) {
    buf.extend_from_slice(s.as_bytes());
    buf.push(0);
}

fn put_i32(buf: &mut Vec<u8>, n: i32) {
    buf.extend_from_slice(&n.to_be_bytes());
}

fn len_i32(n: usize) -> Result<i32, Error> {
    i32::try_from(n).map_err(|_| Error::Protocol("message too large".to_owned()))
}

/// A message body being read.
struct Body<'a> {
    b: &'a [u8],
}

impl<'a> Body<'a> {
    fn i32(&mut self) -> Result<i32, Error> {
        if self.b.len() < 4 {
            return Err(Error::Protocol("short message".to_owned()));
        }
        let (h, t) = self.b.split_at(4);
        self.b = t;
        Ok(i32::from_be_bytes([h[0], h[1], h[2], h[3]]))
    }
    fn i16(&mut self) -> Result<i16, Error> {
        if self.b.len() < 2 {
            return Err(Error::Protocol("short message".to_owned()));
        }
        let (h, t) = self.b.split_at(2);
        self.b = t;
        Ok(i16::from_be_bytes([h[0], h[1]]))
    }
    fn cstr(&mut self) -> Result<&'a str, Error> {
        let end = self
            .b
            .iter()
            .position(|&c| c == 0)
            .ok_or_else(|| Error::Protocol("unterminated string".to_owned()))?;
        let s = std::str::from_utf8(&self.b[..end])
            .map_err(|_| Error::Protocol("string is not UTF-8".to_owned()))?;
        self.b = &self.b[end + 1..];
        Ok(s)
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8], Error> {
        if self.b.len() < n {
            return Err(Error::Protocol("short message".to_owned()));
        }
        let (h, t) = self.b.split_at(n);
        self.b = t;
        Ok(h)
    }
}

fn server_error(body: &[u8]) -> Error {
    let mut code = String::new();
    let mut message = String::new();
    let mut detail = None;
    let mut b = Body { b: body };
    while let Some(&field) = b.b.first() {
        if field == 0 {
            break;
        }
        b.b = &b.b[1..];
        let Ok(v) = b.cstr() else { break };
        match field {
            b'C' => code = v.to_owned(),
            b'M' => message = v.to_owned(),
            b'D' => detail = Some(v.to_owned()),
            _ => {}
        }
    }
    Error::Server {
        code,
        message,
        detail,
    }
}

/// Rows and the affected-row count of one statement.
#[derive(Debug, Default)]
pub struct Outcome {
    /// Result rows.
    pub rows: Vec<Row>,
    /// Rows the statement affected (from its command tag).
    pub affected: u64,
}

impl Client {
    /// Connect and authenticate.
    pub fn connect(cfg: &Config) -> Result<Self, Error> {
        let stream: Box<dyn Stream> = if cfg.host.starts_with('/') {
            let path = format!("{}/.s.PGSQL.{}", cfg.host, cfg.port);
            let s = UnixStream::connect(&path).map_err(|e| Error::Io(format!("{path}: {e}")))?;
            s.set_read_timeout(Some(IO_TIMEOUT))?;
            s.set_write_timeout(Some(IO_TIMEOUT))?;
            Box::new(s)
        } else {
            let addrs: Vec<_> = (cfg.host.as_str(), cfg.port)
                .to_socket_addrs()
                .map_err(|e| Error::Io(format!("{}: {e}", cfg.host)))?
                .collect();
            let mut last = None;
            let mut stream = None;
            for a in addrs {
                match TcpStream::connect_timeout(&a, cfg.connect_timeout) {
                    Ok(s) => {
                        stream = Some(s);
                        break;
                    }
                    Err(e) => last = Some(e),
                }
            }
            let s = stream.ok_or_else(|| {
                Error::Io(format!(
                    "{}:{}: {}",
                    cfg.host,
                    cfg.port,
                    last.map_or_else(|| "no address".to_owned(), |e| e.to_string())
                ))
            })?;
            s.set_nodelay(true)?;
            s.set_read_timeout(Some(IO_TIMEOUT))?;
            s.set_write_timeout(Some(IO_TIMEOUT))?;
            Box::new(s)
        };
        // Reader and writer share one socket through a duplicated handle.
        let (r, w): Halves = split(stream)?;
        let mut c = Self {
            reader: BufReader::new(r),
            writer: BufWriter::new(w),
            status: b'I',
            broken: false,
        };
        c.startup(cfg)?;
        Ok(c)
    }

    fn send(&mut self, kind: u8, body: &[u8]) -> Result<(), Error> {
        self.writer.write_all(&[kind])?;
        self.writer
            .write_all(&len_i32(body.len() + 4)?.to_be_bytes())?;
        self.writer.write_all(body)?;
        Ok(())
    }

    fn flush(&mut self) -> Result<(), Error> {
        self.writer.flush()?;
        Ok(())
    }

    fn recv(&mut self) -> Result<(u8, Vec<u8>), Error> {
        let mut head = [0u8; 5];
        self.reader.read_exact(&mut head)?;
        let len = i32::from_be_bytes([head[1], head[2], head[3], head[4]]);
        let len = usize::try_from(len)
            .ok()
            .filter(|n| *n >= 4 && *n <= MAX_MESSAGE)
            .ok_or_else(|| Error::Protocol(format!("bad message length {len}")))?;
        let mut body = vec![0u8; len - 4];
        self.reader.read_exact(&mut body)?;
        Ok((head[0], body))
    }

    fn startup(&mut self, cfg: &Config) -> Result<(), Error> {
        let mut body = Vec::new();
        put_i32(&mut body, 196_608); // protocol 3.0
        for (k, v) in [
            ("user", cfg.user.as_str()),
            ("database", cfg.dbname.as_str()),
            ("application_name", cfg.application_name.as_str()),
            ("client_encoding", "UTF8"),
            ("DateStyle", "ISO"),
            ("bytea_output", "hex"),
            ("default_transaction_isolation", "read committed"),
            ("statement_timeout", STATEMENT_TIMEOUT),
            ("lock_timeout", LOCK_TIMEOUT),
            (
                "idle_in_transaction_session_timeout",
                IDLE_IN_TRANSACTION_TIMEOUT,
            ),
            ("tcp_keepalives_idle", "30"),
            ("tcp_keepalives_interval", "10"),
            ("tcp_keepalives_count", "3"),
        ] {
            put_cstr(&mut body, k);
            put_cstr(&mut body, v);
        }
        if let Some(options) = &cfg.options {
            put_cstr(&mut body, "options");
            put_cstr(&mut body, options);
        }
        body.push(0);
        self.writer
            .write_all(&len_i32(body.len() + 4)?.to_be_bytes())?;
        self.writer.write_all(&body)?;
        self.flush()?;
        let mut scram: Option<Scram> = None;
        let mut scram_verified = false;
        loop {
            let (kind, body) = self.recv()?;
            match kind {
                b'R' => {
                    let mut b = Body { b: &body };
                    match b.i32()? {
                        0 => {
                            // After SCRAM starts, only the server's verified
                            // signature proves it knows the password.
                            if scram.is_some() && !scram_verified {
                                return Err(Error::Auth(
                                    "the server skipped SCRAM verification".to_owned(),
                                ));
                            }
                        }
                        3 => {
                            // Without TLS a plain-text password could be read
                            // on the way; only send it over a local socket.
                            if !cfg.host.starts_with('/') {
                                return Err(Error::Auth(
                                    "the server asks for the password in plain text; configure \
                                     scram-sha-256 authentication for this user"
                                        .to_owned(),
                                ));
                            }
                            let pw = cfg.password.as_deref().ok_or_else(|| {
                                Error::Auth("the server wants a password".to_owned())
                            })?;
                            let mut m = Vec::new();
                            put_cstr(&mut m, pw);
                            self.send(b'p', &m)?;
                            self.flush()?;
                        }
                        5 => {
                            let pw = cfg.password.as_deref().ok_or_else(|| {
                                Error::Auth("the server wants a password".to_owned())
                            })?;
                            let salt = b.take(4)?;
                            let inner =
                                crypto::hex(&crypto::md5(format!("{pw}{}", cfg.user).as_bytes()));
                            let mut x = inner.into_bytes();
                            x.extend_from_slice(salt);
                            let mut m = Vec::new();
                            put_cstr(&mut m, &format!("md5{}", crypto::hex(&crypto::md5(&x))));
                            self.send(b'p', &m)?;
                            self.flush()?;
                        }
                        10 => {
                            let mut mechs = Vec::new();
                            loop {
                                let m = b.cstr()?;
                                if m.is_empty() {
                                    break;
                                }
                                mechs.push(m);
                            }
                            if !mechs.contains(&"SCRAM-SHA-256") {
                                return Err(Error::Auth(format!(
                                    "the server offers only {}",
                                    mechs.join(", ")
                                )));
                            }
                            let pw = cfg.password.as_deref().ok_or_else(|| {
                                Error::Auth("the server wants a password".to_owned())
                            })?;
                            let s = Scram::new(pw)?;
                            let first = s.client_first();
                            let mut m = Vec::new();
                            put_cstr(&mut m, "SCRAM-SHA-256");
                            put_i32(&mut m, len_i32(first.len())?);
                            m.extend_from_slice(first.as_bytes());
                            self.send(b'p', &m)?;
                            self.flush()?;
                            scram = Some(s);
                        }
                        11 => {
                            let s = scram
                                .as_mut()
                                .ok_or_else(|| Error::Protocol("unexpected SASL".to_owned()))?;
                            let server_first = std::str::from_utf8(b.b)
                                .map_err(|_| Error::Protocol("SASL is not UTF-8".to_owned()))?;
                            let fin = s.client_final(server_first)?;
                            self.send(b'p', fin.as_bytes())?;
                            self.flush()?;
                        }
                        12 => {
                            let s = scram
                                .as_ref()
                                .ok_or_else(|| Error::Protocol("unexpected SASL".to_owned()))?;
                            let server_final = std::str::from_utf8(b.b)
                                .map_err(|_| Error::Protocol("SASL is not UTF-8".to_owned()))?;
                            s.verify(server_final)?;
                            scram_verified = true;
                        }
                        other => {
                            return Err(Error::Auth(format!(
                                "authentication method {other} is not supported"
                            )));
                        }
                    }
                }
                b'E' => {
                    return Err(match server_error(&body) {
                        Error::Server { code, message, .. } if code.starts_with("28") => {
                            Error::Auth(message)
                        }
                        e => e,
                    });
                }
                b'S' | b'K' | b'N' => {}
                b'Z' => {
                    self.status = body.first().copied().unwrap_or(b'I');
                    return Ok(());
                }
                other => {
                    return Err(Error::Protocol(format!(
                        "unexpected message `{}` during startup",
                        other as char
                    )));
                }
            }
        }
    }

    /// `I` idle, `T` in a transaction block, `E` in a failed one.
    pub fn transaction_status(&self) -> u8 {
        self.status
    }

    /// Whether a fatal error made the connection unusable.
    pub fn is_broken(&self) -> bool {
        self.broken
    }

    fn guard<T>(&mut self, r: Result<T, Error>) -> Result<T, Error> {
        if let Err(e) = &r
            && e.is_fatal()
        {
            self.broken = true;
        }
        r
    }

    /// Run one or more statements without parameters (simple protocol).
    pub fn batch(&mut self, sql: &str) -> Result<(), Error> {
        let r = self.batch_inner(sql);
        self.guard(r)
    }

    fn batch_inner(&mut self, sql: &str) -> Result<(), Error> {
        let mut m = Vec::new();
        put_cstr(&mut m, sql);
        self.send(b'Q', &m)?;
        self.flush()?;
        let mut err = None;
        loop {
            let (kind, body) = self.recv()?;
            match kind {
                b'E' => err = Some(server_error(&body)),
                b'Z' => {
                    self.status = body.first().copied().unwrap_or(b'I');
                    return err.map_or(Ok(()), Err);
                }
                b'G' | b'H' | b'W' => {
                    return Err(Error::Protocol("COPY is not supported".to_owned()));
                }
                _ => {}
            }
        }
    }

    /// Run one statement with parameters (extended protocol).
    pub fn run(&mut self, sql: &str, params: &[Value]) -> Result<Outcome, Error> {
        let r = self.run_inner(sql, params);
        self.guard(r)
    }

    fn run_inner(&mut self, sql: &str, params: &[Value]) -> Result<Outcome, Error> {
        let n = i16::try_from(params.len())
            .map_err(|_| Error::Protocol("too many parameters".to_owned()))?;
        // Parse (unnamed statement) with parameter types.
        let mut m = Vec::new();
        put_cstr(&mut m, "");
        put_cstr(&mut m, sql);
        m.extend_from_slice(&n.to_be_bytes());
        for p in params {
            m.extend_from_slice(&p.type_oid().to_be_bytes());
        }
        self.send(b'P', &m)?;
        // Bind: text parameters, text results.
        let mut m = Vec::new();
        put_cstr(&mut m, "");
        put_cstr(&mut m, "");
        m.extend_from_slice(&0i16.to_be_bytes());
        m.extend_from_slice(&n.to_be_bytes());
        for p in params {
            match p.text() {
                None => put_i32(&mut m, -1),
                Some(t) => {
                    put_i32(&mut m, len_i32(t.len())?);
                    m.extend_from_slice(&t);
                }
            }
        }
        m.extend_from_slice(&0i16.to_be_bytes());
        self.send(b'B', &m)?;
        self.send(b'D', b"P\0")?;
        let mut m = Vec::new();
        put_cstr(&mut m, "");
        put_i32(&mut m, 0);
        self.send(b'E', &m)?;
        self.send(b'S', &[])?;
        self.flush()?;

        let mut out = Outcome::default();
        let mut columns: Arc<Vec<Column>> = Arc::new(Vec::new());
        let mut err = None;
        loop {
            let (kind, body) = self.recv()?;
            match kind {
                b'1' | b'2' | b'n' | b'N' | b'S' | b's' => {}
                b'T' => {
                    let mut b = Body { b: &body };
                    let count = b.i16()?;
                    let mut cols = Vec::with_capacity(usize::try_from(count).unwrap_or(0));
                    for _ in 0..count {
                        let name = b.cstr()?.to_owned();
                        b.take(6)?; // table oid, column number
                        let type_oid = u32::from_be_bytes(
                            b.take(4)?
                                .try_into()
                                .map_err(|_| Error::Protocol("bad oid".to_owned()))?,
                        );
                        b.take(8)?; // size, modifier, format
                        cols.push(Column { name, type_oid });
                    }
                    columns = Arc::new(cols);
                }
                b'D' => {
                    let mut b = Body { b: &body };
                    let count = b.i16()?;
                    let mut values = Vec::with_capacity(usize::try_from(count).unwrap_or(0));
                    for _ in 0..count {
                        let len = b.i32()?;
                        if len < 0 {
                            values.push(None);
                        } else {
                            values.push(Some(b.take(usize::try_from(len).unwrap_or(0))?.to_vec()));
                        }
                    }
                    out.rows.push(Row {
                        columns: Arc::clone(&columns),
                        values,
                    });
                }
                b'C' => {
                    let tag = Body { b: &body }.cstr()?;
                    out.affected = tag
                        .rsplit(' ')
                        .next()
                        .and_then(|n| n.parse().ok())
                        .unwrap_or(0);
                }
                b'I' => {}
                b'E' => err = Some(server_error(&body)),
                b'Z' => {
                    self.status = body.first().copied().unwrap_or(b'I');
                    return err.map_or(Ok(out), Err);
                }
                other => {
                    return Err(Error::Protocol(format!(
                        "unexpected message `{}`",
                        other as char
                    )));
                }
            }
        }
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        // Terminate politely; the server closes the connection.
        let _ = self.send(b'X', &[]);
        let _ = self.flush();
    }
}

/// A connection's reading and writing halves.
type Halves = (Box<dyn Stream>, Box<dyn Stream>);

fn split(s: Box<dyn Stream>) -> Result<Halves, Error> {
    // A boxed stream cannot be cloned generally; share it behind a lock.
    let shared = Arc::new(std::sync::Mutex::new(s));
    Ok((
        Box::new(Shared(Arc::clone(&shared))),
        Box::new(Shared(shared)),
    ))
}

struct Shared(Arc<std::sync::Mutex<Box<dyn Stream>>>);

impl Read for Shared {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.0
            .lock()
            .map_err(|_| io::Error::other("poisoned"))?
            .read(buf)
    }
}

impl Write for Shared {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .map_err(|_| io::Error::other("poisoned"))?
            .write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0
            .lock()
            .map_err(|_| io::Error::other("poisoned"))?
            .flush()
    }
}

/// SCRAM-SHA-256 client state (RFC 5802, 7677), without channel binding.
struct Scram {
    password: String,
    nonce: String,
    client_first_bare: String,
    server_signature: Option<[u8; 32]>,
}

impl Scram {
    fn new(password: &str) -> Result<Self, Error> {
        let mut raw = [0u8; 24];
        std::fs::File::open("/dev/urandom")
            .and_then(|mut f| f.read_exact(&mut raw))
            .map_err(|e| Error::Auth(format!("no random source for SCRAM: {e}")))?;
        let nonce = crypto::base64_encode(&raw);
        Ok(Self {
            password: password.to_owned(),
            client_first_bare: format!("n=,r={nonce}"),
            nonce,
            server_signature: None,
        })
    }

    fn client_first(&self) -> String {
        format!("n,,{}", self.client_first_bare)
    }

    fn client_final(&mut self, server_first: &str) -> Result<String, Error> {
        let mut r = None;
        let mut s = None;
        let mut i = None;
        for part in server_first.split(',') {
            match part.split_at_checked(2) {
                Some(("r=", v)) => r = Some(v),
                Some(("s=", v)) => s = Some(v),
                Some(("i=", v)) => i = Some(v),
                _ => {}
            }
        }
        let (Some(r), Some(s), Some(i)) = (r, s, i) else {
            return Err(Error::Auth("malformed SCRAM challenge".to_owned()));
        };
        if !r.starts_with(&self.nonce) || r.len() <= self.nonce.len() {
            return Err(Error::Auth("SCRAM nonce mismatch".to_owned()));
        }
        let salt = crypto::base64_decode(s).ok_or_else(|| Error::Auth("bad SCRAM salt".into()))?;
        let iterations: u32 = i
            .parse()
            .ok()
            .filter(|n| (1..=1_000_000).contains(n))
            .ok_or_else(|| Error::Auth("bad SCRAM iteration count".to_owned()))?;
        let salted = crypto::pbkdf2_sha256(self.password.as_bytes(), &salt, iterations);
        let client_key = crypto::hmac_sha256(&salted, b"Client Key");
        let stored_key = crypto::sha256(&client_key);
        let without_proof = format!("c=biws,r={r}");
        let auth_message = format!("{},{server_first},{without_proof}", self.client_first_bare);
        let client_signature = crypto::hmac_sha256(&stored_key, auth_message.as_bytes());
        let proof: Vec<u8> = client_key
            .iter()
            .zip(client_signature.iter())
            .map(|(a, b)| a ^ b)
            .collect();
        let server_key = crypto::hmac_sha256(&salted, b"Server Key");
        self.server_signature = Some(crypto::hmac_sha256(&server_key, auth_message.as_bytes()));
        Ok(format!(
            "{without_proof},p={}",
            crypto::base64_encode(&proof)
        ))
    }

    fn verify(&self, server_final: &str) -> Result<(), Error> {
        let v = server_final
            .strip_prefix("v=")
            .and_then(crypto::base64_decode)
            .ok_or_else(|| Error::Auth(format!("SCRAM failed: {server_final}")))?;
        match self.server_signature {
            Some(sig) if sig[..] == v[..] => Ok(()),
            _ => Err(Error::Auth(
                "the server's SCRAM signature is wrong".to_owned(),
            )),
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn urls_parse() {
        let c =
            Config::parse("postgres://rf:p%40ss@db.example:6543/flows?application_name=x").unwrap();
        assert_eq!(c.host, "db.example");
        assert_eq!(c.port, 6543);
        assert_eq!(c.user, "rf");
        assert_eq!(c.password.as_deref(), Some("p@ss"));
        assert_eq!(c.dbname, "flows");
        assert_eq!(c.application_name, "x");
        assert!(!format!("{c:?}").contains("p@ss"));

        let c = Config::parse("postgresql://rf@[::1]/x?host=/var/run/postgresql").unwrap();
        assert_eq!(c.host, "/var/run/postgresql");
        assert_eq!(c.port, 5432);
        assert_eq!(c.password, None);

        let c = Config::parse("postgres://rf@db").unwrap();
        assert_eq!(c.dbname, "rf");
        assert_eq!(c.options, None);

        let c = Config::parse("postgres://rf@db/x?options=-c%20search_path%3Drf").unwrap();
        assert_eq!(c.options.as_deref(), Some("-c search_path=rf"));
        // A password with an unescaped `/` or `?` stays the password and is
        // never repeated in an error.
        let c = Config::parse("postgres://u:s3cr3t/x@db/rf").unwrap();
        assert_eq!(
            (c.password.as_deref(), c.host.as_str(), c.dbname.as_str()),
            (Some("s3cr3t/x"), "db", "rf")
        );
        let c = Config::parse("postgres://u:123?abc@db/rf").unwrap();
        assert_eq!(c.password.as_deref(), Some("123?abc"));
        for bad in [
            "postgres://u:s3cr3t@db:s3cr3t/rf",
            "postgres://u:pw@db/rf?s3cr3t",
            "postgres://u:pw@db/rf?sslmode=s3cr3t",
            "postgres://u:pw@db/rf?connect_timeout=s3cr3t",
        ] {
            let e = Config::parse(bad).unwrap_err().to_string();
            assert!(!e.contains("s3cr3t"), "{bad}: {e}");
        }
        for bad in [
            "postgres://u:pw%00x@db/rf",
            "mysql://x",
            "postgres://db/x",
            "postgres://u@db:x/y",
            "postgres://u@db/y?sslmode=require",
            "postgres://u@db/y?nope=1",
            "postgres://u:%zz@db/y",
        ] {
            assert!(Config::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn scram_matches_rfc_7677() {
        // RFC 7677 section 3 example.
        let mut s = Scram {
            password: "pencil".to_owned(),
            nonce: "rOprNGfwEbeRWgbNEkqO".to_owned(),
            client_first_bare: "n=user,r=rOprNGfwEbeRWgbNEkqO".to_owned(),
            server_signature: None,
        };
        let fin = s
            .client_final(
                "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
            )
            .unwrap();
        assert_eq!(
            fin,
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
        );
        s.verify("v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")
            .unwrap();
        assert!(s.verify("v=AAAA").is_err());
    }
}
