//! Output of the long-running commands (`serve`, `worker`): plain lines by
//! default, or one JSON object per line with `RUSTFLOW_LOG_FORMAT=json`
//! (RF-131). See `specs/RF-131-metrics-and-logs.md`.

use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};

use rustflow_core::{Clock, SystemClock};

static JSON: AtomicBool = AtomicBool::new(false);

/// Switch to JSON lines if `RUSTFLOW_LOG_FORMAT` says so. Called by `serve`
/// and `worker` only, so other commands always print plain output.
pub(crate) fn configure() -> Result<(), String> {
    match std::env::var("RUSTFLOW_LOG_FORMAT").as_deref() {
        Err(_) | Ok("" | "text") => Ok(()),
        Ok("json") => {
            JSON.store(true, Ordering::SeqCst);
            Ok(())
        }
        Ok(other) => Err(format!(
            "RUSTFLOW_LOG_FORMAT must be `text` or `json`, not `{}`",
            other.escape_default()
        )),
    }
}

/// Words that mark a stderr line as a problem (`warn`); other stderr lines
/// are notices (`info`).
const PROBLEM_WORDS: [&str; 9] = [
    "failed",
    "cannot",
    "could not",
    "error",
    "skipped",
    "ignored",
    "pausing",
    "rustflow:",
    "not recorded",
];

fn level(to_stderr: bool, message: &str) -> &'static str {
    let lower = message.to_ascii_lowercase();
    if to_stderr && PROBLEM_WORDS.iter().any(|w| lower.contains(w)) {
        "warn"
    } else {
        "info"
    }
}

/// One line: stdout for progress, stderr for notices and problems. In JSON
/// mode `level` is `warn` for a line that reports a problem, else `info`.
pub(crate) fn line(to_stderr: bool, message: &str) {
    let text = if JSON.load(Ordering::SeqCst) {
        format!(
            "{{\"ts\":\"{}\",\"level\":\"{}\",\"pid\":{},\"msg\":{}}}",
            SystemClock.now().to_rfc3339(),
            level(to_stderr, message),
            std::process::id(),
            json_string(message)
        )
    } else {
        message.to_owned()
    };
    if to_stderr {
        let mut e = std::io::stderr().lock();
        let _ = writeln!(e, "{text}");
    } else {
        let mut o = std::io::stdout().lock();
        let _ = writeln!(o, "{text}");
        let _ = o.flush();
    }
}

fn json_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if u32::from(c) < 0x20 => out.push_str(&format!("\\u{:04x}", u32::from(c))),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// `println!` for the commands' own output (JSON only in `serve` and
/// `worker` with `RUSTFLOW_LOG_FORMAT=json`). Write errors are ignored.
macro_rules! say {
    ($($t:tt)*) => { $crate::log::line(false, &format!($($t)*)) };
}

/// `eprintln!` likewise.
macro_rules! notice {
    ($($t:tt)*) => { $crate::log::line(true, &format!($($t)*)) };
}

pub(crate) use {notice, say};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn problems_are_warnings_and_notices_info() {
        assert_eq!(level(true, "schedule evaluation failed: x"), "warn");
        assert_eq!(level(true, "Cannot renew the scheduler lease"), "warn");
        assert_eq!(level(true, "shutting down"), "info");
        assert_eq!(level(false, "step failed"), "info");
    }

    #[test]
    fn json_strings_escape_controls() {
        assert_eq!(
            json_string("a\"b\\c\nd\u{1}é"),
            "\"a\\\"b\\\\c\\nd\\u0001é\""
        );
    }
}
