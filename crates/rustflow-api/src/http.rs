//! HTTP/1.1 request parsing and response writing, with the RF-007 limits.

use std::fmt;
use std::io::{self, Read, Write};

/// Largest accepted request head (request line and headers), in bytes.
pub const MAX_HEAD_BYTES: usize = 16 * 1024;
/// Largest accepted request body, in bytes.
pub const MAX_BODY_BYTES: u64 = 1024 * 1024;

/// A parsed request. The body (at most 1 MiB) is kept for endpoints that
/// take one; no other endpoint reads it.
/// uses one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    /// Method, as sent (for example `GET`).
    pub method: String,
    /// Request target: path and optional query.
    pub target: String,
    /// Headers in the order sent, values with surrounding whitespace removed.
    pub headers: Vec<(String, String)>,
    /// The body, as sent (empty if there is none).
    pub body: Vec<u8>,
}

impl Request {
    /// The only value of a header, compared case-insensitively. `Err(())` if
    /// it is sent more than once.
    pub(crate) fn header(&self, name: &str) -> Result<Option<&str>, ()> {
        let mut found = None;
        for (k, v) in &self.headers {
            if k.eq_ignore_ascii_case(name) {
                if found.is_some() {
                    return Err(());
                }
                found = Some(v.as_str());
            }
        }
        Ok(found)
    }
}

/// A response. `Content-Length` and `Connection` are added when it is
/// written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response {
    /// Status code.
    pub status: u16,
    /// Headers.
    pub headers: Vec<(String, String)>,
    /// Body (JSON).
    pub body: String,
}

/// Why a request could not be read.
#[derive(Debug)]
pub enum ParseError {
    /// The head or the declared body is over the limit (413).
    TooLarge(&'static str),
    /// The request is not acceptable HTTP/1.1 (400).
    Malformed(&'static str),
    /// Reading failed or timed out.
    Io(io::Error),
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge(why) | Self::Malformed(why) => f.write_str(why),
            Self::Io(e) => write!(f, "read failed: {e}"),
        }
    }
}

impl std::error::Error for ParseError {}

fn is_token_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b)
}

/// Read one request from `input`: the head up to the blank line, then
/// exactly `Content-Length` body bytes, which are discarded. Nothing after
/// the body is consumed. Reads one byte at a time, so wrap a socket in a
/// `BufReader`.
pub fn parse_request<R: Read>(input: &mut R) -> Result<Request, ParseError> {
    let head = read_head(input)?;
    let text = std::str::from_utf8(&head)
        .map_err(|_| ParseError::Malformed("request head is not UTF-8"))?;
    let mut lines = text.split("\r\n");
    let request_line = lines.next().unwrap_or_default();
    let mut parts = request_line.split(' ');
    let (method, target, version) = match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(m), Some(t), Some(v), None) => (m, t, v),
        _ => return Err(ParseError::Malformed("malformed request line")),
    };
    if method.is_empty() || !method.bytes().all(|b| b.is_ascii_uppercase()) {
        return Err(ParseError::Malformed("malformed method"));
    }
    if !target.starts_with('/') || !target.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(ParseError::Malformed(
            "request target must be an absolute path",
        ));
    }
    if version != "HTTP/1.1" {
        return Err(ParseError::Malformed("only HTTP/1.1 is supported"));
    }
    let mut headers = Vec::new();
    let mut length: Option<u64> = None;
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let Some((name, value)) = line.split_once(':') else {
            return Err(ParseError::Malformed("header line without a colon"));
        };
        if name.is_empty() || !name.bytes().all(is_token_char) {
            return Err(ParseError::Malformed("malformed header name"));
        }
        let value = value.trim_matches([' ', '\t']);
        if value.bytes().any(|b| b.is_ascii_control() && b != b'\t') {
            return Err(ParseError::Malformed("control character in a header value"));
        }
        if name.eq_ignore_ascii_case("transfer-encoding") {
            return Err(ParseError::Malformed("Transfer-Encoding is not supported"));
        }
        if name.eq_ignore_ascii_case("content-length") {
            if length.is_some() {
                return Err(ParseError::Malformed("Content-Length sent more than once"));
            }
            if value.is_empty() || value.len() > 19 || !value.bytes().all(|b| b.is_ascii_digit()) {
                return Err(ParseError::Malformed("malformed Content-Length"));
            }
            let n: u64 = value
                .parse()
                .map_err(|_| ParseError::Malformed("malformed Content-Length"))?;
            if n > MAX_BODY_BYTES {
                return Err(ParseError::TooLarge("request body is larger than 1 MiB"));
            }
            length = Some(n);
        }
        headers.push((name.to_owned(), value.to_owned()));
    }
    let mut body = Vec::new();
    if let Some(n) = length {
        let copied = io::copy(&mut input.by_ref().take(n), &mut body).map_err(ParseError::Io)?;
        if copied != n {
            return Err(ParseError::Malformed(
                "request body is shorter than Content-Length",
            ));
        }
    }
    Ok(Request {
        method: method.to_owned(),
        target: target.to_owned(),
        headers,
        body,
    })
}

/// The head without its final blank line.
fn read_head<R: Read>(input: &mut R) -> Result<Vec<u8>, ParseError> {
    let mut head = Vec::with_capacity(512);
    let mut byte = [0u8; 1];
    loop {
        match input.read(&mut byte) {
            Ok(0) => {
                return Err(ParseError::Malformed(
                    "connection closed before the request head ended",
                ));
            }
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(ParseError::Io(e)),
        }
        head.push(byte[0]);
        if head.ends_with(b"\r\n\r\n") {
            head.truncate(head.len() - 4);
            return Ok(head);
        }
        if head.len() >= MAX_HEAD_BYTES {
            return Err(ParseError::TooLarge("request head is larger than 16 KiB"));
        }
    }
}

/// The reason phrase for the status codes the API uses.
pub(crate) fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        413 => "Payload Too Large",
        422 => "Unprocessable Content",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Unknown",
    }
}

/// Write `response` as HTTP/1.1 with `Content-Length` and
/// `Connection: close`.
pub(crate) fn write_response<W: Write>(out: &mut W, response: &Response) -> io::Result<()> {
    let mut head = format!(
        "HTTP/1.1 {} {}\r\n",
        response.status,
        reason(response.status)
    );
    for (k, v) in &response.headers {
        head.push_str(k);
        head.push_str(": ");
        head.push_str(v);
        head.push_str("\r\n");
    }
    head.push_str(&format!(
        "Content-Length: {}\r\nConnection: close\r\n\r\n",
        response.body.len()
    ));
    out.write_all(head.as_bytes())?;
    out.write_all(response.body.as_bytes())?;
    out.flush()
}
