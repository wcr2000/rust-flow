//! Best-effort redaction of task output for RustFlow (RF-008).
//!
//! See `specs/RF-008-logs-and-dashboard.md`, section Redaction, and
//! `docs/adr/ADR-005-log-retention-and-redaction.md`. Output is redacted line
//! by line before it is stored: [`Redactor`] holds the rules and redacts one
//! line, [`LineRedactor`] buffers one stream until its lines end.
//! [`sink`] carries the processes' own log lines to a UDP collector (RF-106).

pub mod sink;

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
    ///
    /// Every rule looks at the original bytes and reports the ranges it
    /// would replace; overlapping ranges are merged and replaced once. So one
    /// rule's replacement can never hide a match from another rule.
    pub fn redact(&self, line: &[u8]) -> Vec<u8> {
        let mut ranges = Vec::new();
        self.known_ranges(line, &mut ranges);
        url_password_ranges(line, &mut ranges);
        bearer_ranges(line, &mut ranges);
        assignment_ranges(line, &mut ranges);
        apply(line, ranges)
    }

    /// The known value that starts at `line[i..]`, if any (longest first).
    fn known_at(&self, line: &[u8], i: usize) -> Option<usize> {
        self.secrets
            .iter()
            .find(|s| line[i..].starts_with(s))
            .map(Vec::len)
    }

    /// Every place a known value occurs, overlapping ones included.
    fn known_ranges(&self, line: &[u8], ranges: &mut Vec<(usize, usize)>) {
        if self.secrets.is_empty() {
            return;
        }
        for i in 0..line.len() {
            if let Some(len) = self.known_at(line, i) {
                ranges.push((i, i + len));
            }
        }
    }

    /// `cut`, moved forward past every known value that spans it (and any
    /// value overlapping those), so that redacting `buf[..cut]` and
    /// `buf[cut..]` apart misses nothing that is complete in `buf`.
    fn safe_cut(&self, buf: &[u8], cut: usize) -> usize {
        let mut end = cut;
        let mut i = cut.saturating_sub(self.longest_secret().min(MAX_LINE_BYTES / 2));
        while i < end && i < buf.len() {
            for s in &self.secrets {
                if i + s.len() > end && buf[i..].starts_with(s) {
                    end = i + s.len();
                }
            }
            i += 1;
        }
        end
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
        // After every push the buffer holds no newline, so only the new
        // bytes are searched; this keeps output without newlines linear.
        let old_len = self.buf.len();
        self.buf.extend_from_slice(bytes);
        let mut out = Vec::new();
        if let Some(last_nl) = bytes.iter().rposition(|&b| b == b'\n') {
            let rest = self.buf.split_off(old_len + last_nl + 1);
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

/// Space or tab: what may stand around a separator.
fn is_blank(b: u8) -> bool {
    b == b' ' || b == b'\t'
}

fn contains_ignore_case(hay: &[u8], needle: &[u8]) -> bool {
    hay.len() >= needle.len()
        && hay
            .windows(needle.len())
            .any(|w| w.eq_ignore_ascii_case(needle))
}

/// Replace each range (merged where they overlap) with [`REDACTED`].
fn apply(line: &[u8], mut ranges: Vec<(usize, usize)>) -> Vec<u8> {
    if ranges.is_empty() {
        return line.to_vec();
    }
    ranges.sort_unstable();
    let mut out = Vec::with_capacity(line.len());
    let mut done = 0;
    let mut iter = ranges.into_iter().peekable();
    while let Some((start, mut end)) = iter.next() {
        while let Some(&(next_start, next_end)) = iter.peek() {
            if next_start >= end {
                break;
            }
            end = end.max(next_end);
            iter.next();
        }
        let start = start.max(done);
        if start < end {
            out.extend_from_slice(&line[done..start]);
            out.extend_from_slice(REDACTED);
            done = end;
        }
    }
    out.extend_from_slice(&line[done..]);
    out
}

/// The password in `scheme://user:password@host`. It ends at the last `@`
/// before the next `/`, whitespace or the end, as URL parsers read it.
fn url_password_ranges(line: &[u8], ranges: &mut Vec<(usize, usize)>) {
    let mut i = 0;
    while i + 3 <= line.len() {
        if &line[i..i + 3] != b"://" {
            i += 1;
            continue;
        }
        i += 3;
        // User part: up to ':' with no '/', '@' or whitespace before it.
        let Some(colon) = line[i..]
            .iter()
            .position(|&b| matches!(b, b':' | b'/' | b'@') || b.is_ascii_whitespace())
            .map(|p| i + p)
            .filter(|&p| line[p] == b':')
        else {
            continue;
        };
        let pass_start = colon + 1;
        let authority_end = line[pass_start..]
            .iter()
            .position(|&b| b"/?#\\".contains(&b) || b.is_ascii_whitespace())
            .map_or(line.len(), |p| pass_start + p);
        let at = line[pass_start..authority_end]
            .iter()
            .rposition(|&b| b == b'@')
            .map(|p| pass_start + p)
            .filter(|&p| p > pass_start);
        if let Some(at) = at {
            ranges.push((pass_start, at));
            i = at + 1;
        } else {
            i = pass_start;
        }
    }
}

/// The credential in `Bearer xxxxxxxx`.
fn bearer_ranges(line: &[u8], ranges: &mut Vec<(usize, usize)>) {
    const WORD: &[u8] = b"bearer";
    let is_cred = |b: u8| b.is_ascii_alphanumeric() || b"._~+/=-".contains(&b);
    let mut i = 0;
    while i < line.len() {
        if !(line.len() - i > WORD.len() && line[i..i + WORD.len()].eq_ignore_ascii_case(WORD)) {
            i += 1;
            continue;
        }
        let mut j = i + WORD.len();
        let after_word = j;
        while j < line.len() && is_blank(line[j]) {
            j += 1;
        }
        let cred_start = j;
        while j < line.len() && is_cred(line[j]) {
            j += 1;
        }
        if cred_start > after_word && j - cred_start >= MIN_BEARER_BYTES {
            ranges.push((cred_start, j));
            i = j;
        } else {
            i = cred_start.max(i + 1);
        }
    }
}

/// The value of a sensitive `KEY=value`, `KEY: value`, `"KEY": "value"`, or
/// the same with backslash-escaped quotes (JSON inside a JSON string).
fn assignment_ranges(line: &[u8], ranges: &mut Vec<(usize, usize)>) {
    let mut i = 0;
    while i < line.len() {
        if !is_key_byte(line[i]) {
            i += 1;
            continue;
        }
        // One maximal key run, examined once, so the scan stays linear.
        let start = i;
        while i < line.len() && is_key_byte(line[i]) {
            i += 1;
        }
        let key = &line[start..i];
        if !SENSITIVE_WORDS.iter().any(|w| contains_ignore_case(key, w)) {
            continue;
        }
        if let Some((value_start, value_end)) = value_after_key(line, i) {
            ranges.push((value_start, value_end));
            i = value_end;
        }
    }
}

/// A quote at `line[j..]`: `"`, `'`, `\"` or `\'`. Returns the quote
/// bytes' length and whether it was escaped.
fn quote_at(line: &[u8], j: usize) -> Option<(usize, u8, bool)> {
    match line.get(j..) {
        Some([q @ (b'"' | b'\''), ..]) => Some((1, *q, false)),
        Some([b'\\', q @ (b'"' | b'\''), ..]) => Some((2, *q, true)),
        _ => None,
    }
}

/// Where the value of an assignment starting right after a key at `i`
/// lies, if there is a separator and a non-empty value.
fn value_after_key(line: &[u8], i: usize) -> Option<(usize, usize)> {
    let mut j = i;
    // Closing quote of a quoted key.
    if let Some((len, _, _)) = quote_at(line, j) {
        j += len;
    }
    while j < line.len() && is_blank(line[j]) {
        j += 1;
    }
    if j >= line.len() || !matches!(line[j], b'=' | b':') {
        return None;
    }
    j += 1;
    while j < line.len() && is_blank(line[j]) {
        j += 1;
    }
    let quote = quote_at(line, j);
    if let Some((len, _, _)) = quote {
        j += len;
    }
    let end = match quote {
        Some((_, q, escaped)) => quoted_end(line, j, q, escaped),
        None => line[j..]
            .iter()
            .position(|&b| b.is_ascii_whitespace() || b"\"',;&".contains(&b))
            .map_or(line.len(), |p| j + p),
    };
    (end > j).then_some((j, end))
}

/// End of a quoted value starting at `j`. A plain-quoted value skips
/// backslash escapes; an escaped-quoted one ends at the next `\q` that is
/// not itself escaped (`\\\q`). A value with no closing quote runs to the
/// end of the line (`\n`).
fn quoted_end(line: &[u8], j: usize, q: u8, escaped: bool) -> usize {
    let mut k = j;
    while k < line.len() {
        match (line[k], line.get(k + 1).copied()) {
            (b'\n', _) => return k,
            // A backslash right before the end of the line ends the value
            // there, so the newline stays outside the replaced part.
            (b'\\', Some(b'\n')) => return k + 1,
            (b'\\', Some(n)) if escaped && n == q => return k,
            // An inner backslash (`\\`) escapes exactly one inner
            // character, itself written `\x` or `x`.
            (b'\\', Some(b'\\')) if escaped => {
                k += 2;
                k += if line.get(k) == Some(&b'\\') { 2 } else { 1 };
            }
            (b'\\', _) => k += 2,
            (b, _) if b == q && !escaped => return k,
            _ => k += 1,
        }
    }
    line.len()
}
