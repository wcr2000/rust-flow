//! Best-effort redaction of task output for RustFlow (RF-008).
//!
//! See `specs/RF-008-logs-and-dashboard.md`, section Redaction, and
//! `docs/adr/ADR-005-log-retention-and-redaction.md`. Output is redacted line
//! by line before it is stored: [`Redactor`] holds the rules and redacts one
//! line, [`LineRedactor`] buffers one stream until its lines end.

use std::sync::Arc;

/// What replaces a redacted value.
pub const REDACTED: &[u8] = b"[REDACTED]";

/// Known values shorter than this are not matched: replacing them would
/// wreck ordinary output.
pub const MIN_SECRET_BYTES: usize = 4;

/// A line longer than this is redacted and released in pieces.
pub const MAX_LINE_BYTES: usize = 64 * 1024;

/// Words that make a key sensitive, lower case.
const SENSITIVE_WORDS: [&[u8]; 9] = [
    b"password",
    b"passwd",
    b"secret",
    b"token",
    b"api_key",
    b"apikey",
    b"access_key",
    b"private_key",
    b"credential",
];

/// Shortest bearer credential that is replaced.
const MIN_BEARER_BYTES: usize = 8;

/// The redaction rules for one attempt: its known secret values plus the
/// fixed patterns.
#[derive(Clone, Default)]
pub struct Redactor {
    /// Known values, longest first, each at least [`MIN_SECRET_BYTES`].
    secrets: Vec<Vec<u8>>,
}

impl std::fmt::Debug for Redactor {
    /// Shows how many values are known, never the values.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Redactor")
            .field("known_values", &self.secrets.len())
            .finish()
    }
}

impl Redactor {
    /// Rules with these known values. Values shorter than
    /// [`MIN_SECRET_BYTES`] are dropped; duplicates are kept once.
    pub fn new<I, S>(secrets: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<[u8]>,
    {
        let mut secrets: Vec<Vec<u8>> = secrets
            .into_iter()
            .map(|s| s.as_ref().to_vec())
            .filter(|s| s.len() >= MIN_SECRET_BYTES)
            .collect();
        secrets.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
        secrets.dedup();
        Self { secrets }
    }

    /// Length of the longest known value, 0 if there is none.
    pub fn longest_secret(&self) -> usize {
        self.secrets.first().map_or(0, Vec::len)
    }

    /// Redact one line (or piece of a line).
    pub fn redact(&self, line: &[u8]) -> Vec<u8> {
        let out = self.replace_known(line);
        let out = replace_url_passwords(&out);
        let out = replace_bearer(&out);
        replace_assignments(&out)
    }

    /// The known value that starts at `line[i..]`, if any (longest first).
    fn known_at(&self, line: &[u8], i: usize) -> Option<usize> {
        self.secrets
            .iter()
            .find(|s| line[i..].starts_with(s))
            .map(Vec::len)
    }

    fn replace_known(&self, line: &[u8]) -> Vec<u8> {
        if self.secrets.is_empty() {
            return line.to_vec();
        }
        let mut out = Vec::with_capacity(line.len());
        let mut i = 0;
        while i < line.len() {
            if let Some(len) = self.known_at(line, i) {
                out.extend_from_slice(REDACTED);
                i += len;
            } else {
                out.push(line[i]);
                i += 1;
            }
        }
        out
    }

    /// `cut`, moved forward to the end of a known value that spans it, so
    /// that redacting `buf[..cut]` and `buf[cut..]` apart misses nothing
    /// that is complete in `buf`.
    fn safe_cut(&self, buf: &[u8], cut: usize) -> usize {
        let mut i = 0;
        while i < cut {
            match self.known_at(buf, i) {
                Some(len) if i + len > cut => return i + len,
                Some(len) => i += len,
                None => i += 1,
            }
        }
        cut
    }
}

/// Buffers one output stream and releases redacted bytes once their line is
/// complete.
#[derive(Debug)]
pub struct LineRedactor {
    rules: Arc<Redactor>,
    buf: Vec<u8>,
}

impl LineRedactor {
    /// A buffer for one stream using `rules`.
    pub fn new(rules: Arc<Redactor>) -> Self {
        Self {
            rules,
            buf: Vec::new(),
        }
    }

    /// Add captured bytes; returns the redacted bytes that are ready to
    /// store (complete lines, or pieces of an over-long line), possibly none.
    pub fn push(&mut self, bytes: &[u8]) -> Vec<u8> {
        self.buf.extend_from_slice(bytes);
        let mut out = Vec::new();
        if let Some(last_nl) = self.buf.iter().rposition(|&b| b == b'\n') {
            let rest = self.buf.split_off(last_nl + 1);
            let complete = std::mem::replace(&mut self.buf, rest);
            for line in complete.split_inclusive(|&b| b == b'\n') {
                out.extend(self.rules.redact(line));
            }
        }
        // Hold back enough to catch a known value that is not complete yet.
        let hold = self
            .rules
            .longest_secret()
            .saturating_sub(1)
            .min(MAX_LINE_BYTES / 2);
        while self.buf.len() >= MAX_LINE_BYTES {
            let cut = self.rules.safe_cut(&self.buf, MAX_LINE_BYTES - hold);
            let rest = self.buf.split_off(cut);
            let piece = std::mem::replace(&mut self.buf, rest);
            out.extend(self.rules.redact(&piece));
        }
        out
    }

    /// Release whatever is held (the stream ended or reached its cap).
    pub fn finish(&mut self) -> Vec<u8> {
        if self.buf.is_empty() {
            return Vec::new();
        }
        let held = std::mem::take(&mut self.buf);
        self.rules.redact(&held)
    }
}

fn is_key_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-')
}

fn contains_ignore_case(hay: &[u8], needle: &[u8]) -> bool {
    hay.len() >= needle.len()
        && hay
            .windows(needle.len())
            .any(|w| w.eq_ignore_ascii_case(needle))
}

/// `scheme://user:password@` becomes `scheme://user:[REDACTED]@`.
fn replace_url_passwords(line: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(line.len());
    let mut i = 0;
    while i < line.len() {
        if !line[i..].starts_with(b"://") {
            out.push(line[i]);
            i += 1;
            continue;
        }
        out.extend_from_slice(b"://");
        i += 3;
        // User part: up to ':' with no '/', '@' or space before it.
        let Some(colon) = line[i..]
            .iter()
            .position(|&b| matches!(b, b':' | b'/' | b'@') || b.is_ascii_whitespace())
            .map(|p| i + p)
            .filter(|&p| line[p] == b':')
        else {
            continue;
        };
        let pass_start = colon + 1;
        let at = line[pass_start..]
            .iter()
            .position(|&b| matches!(b, b'@' | b'/') || b.is_ascii_whitespace())
            .map(|p| pass_start + p)
            .filter(|&p| line[p] == b'@' && p > pass_start);
        if let Some(at) = at {
            out.extend_from_slice(&line[i..pass_start]);
            out.extend_from_slice(REDACTED);
            out.push(b'@');
            i = at + 1;
        }
    }
    out
}

/// `Bearer xxxxxxxx` becomes `Bearer [REDACTED]`.
fn replace_bearer(line: &[u8]) -> Vec<u8> {
    const WORD: &[u8] = b"bearer";
    let is_cred = |b: u8| b.is_ascii_alphanumeric() || b"._~+/=-".contains(&b);
    let mut out = Vec::with_capacity(line.len());
    let mut i = 0;
    while i < line.len() {
        if !(line.len() - i > WORD.len() && line[i..i + WORD.len()].eq_ignore_ascii_case(WORD)) {
            out.push(line[i]);
            i += 1;
            continue;
        }
        let mut j = i + WORD.len();
        let after_word = j;
        while j < line.len() && line[j] == b' ' {
            j += 1;
        }
        let cred_start = j;
        while j < line.len() && is_cred(line[j]) {
            j += 1;
        }
        out.extend_from_slice(&line[i..cred_start]);
        if cred_start > after_word && j - cred_start >= MIN_BEARER_BYTES {
            out.extend_from_slice(REDACTED);
            i = j;
        } else {
            i = cred_start;
        }
    }
    out
}

/// A sensitive `KEY=value`, `KEY: value` or `"KEY": "value"` has its value
/// replaced.
fn replace_assignments(line: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(line.len());
    let mut i = 0;
    while i < line.len() {
        if !is_key_byte(line[i]) {
            out.push(line[i]);
            i += 1;
            continue;
        }
        // One maximal key run, examined once, so the scan stays linear.
        let start = i;
        while i < line.len() && is_key_byte(line[i]) {
            i += 1;
        }
        let key = &line[start..i];
        out.extend_from_slice(key);
        if !SENSITIVE_WORDS.iter().any(|w| contains_ignore_case(key, w)) {
            continue;
        }
        if let Some((value_start, value_end)) = value_after_key(line, i) {
            out.extend_from_slice(&line[i..value_start]);
            out.extend_from_slice(REDACTED);
            i = value_end;
        }
    }
    out
}

/// Where the value of an assignment starting right after a key at `i`
/// lies, if there is a separator and a non-empty value.
fn value_after_key(line: &[u8], i: usize) -> Option<(usize, usize)> {
    let mut j = i;
    // Closing quote of a quoted key.
    if j < line.len() && matches!(line[j], b'"' | b'\'') {
        j += 1;
    }
    while j < line.len() && line[j] == b' ' {
        j += 1;
    }
    if j >= line.len() || !matches!(line[j], b'=' | b':') {
        return None;
    }
    j += 1;
    while j < line.len() && line[j] == b' ' {
        j += 1;
    }
    let quote = match line.get(j) {
        Some(&q @ (b'"' | b'\'')) => {
            j += 1;
            Some(q)
        }
        _ => None,
    };
    let end = match quote {
        Some(q) => line[j..].iter().position(|&b| b == q).map(|p| j + p)?,
        None => line[j..]
            .iter()
            .position(|&b| b.is_ascii_whitespace() || b"\"',;&".contains(&b))
            .map_or(line.len(), |p| j + p),
    };
    (end > j).then_some((j, end))
}
