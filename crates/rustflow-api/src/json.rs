//! A minimal JSON writer. The API only produces JSON; it never parses it.

use std::fmt::Write as _;

use rustflow_core::UnixMillis;

/// Append `s` as a JSON string literal, quotes included.
pub(crate) fn push_str(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 || c == '\u{7f}' || c == '\u{2028}' || c == '\u{2029}' => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// A JSON object under construction. Fields are written in the order they
/// are added.
#[derive(Debug, Default)]
pub(crate) struct Obj {
    buf: String,
    any: bool,
}

impl Obj {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn key(&mut self, k: &str) {
        self.buf.push(if self.any { ',' } else { '{' });
        self.any = true;
        push_str(&mut self.buf, k);
        self.buf.push(':');
    }

    pub(crate) fn str(mut self, k: &str, v: &str) -> Self {
        self.key(k);
        push_str(&mut self.buf, v);
        self
    }

    pub(crate) fn opt_str(mut self, k: &str, v: Option<&str>) -> Self {
        self.key(k);
        match v {
            Some(v) => push_str(&mut self.buf, v),
            None => self.buf.push_str("null"),
        }
        self
    }

    pub(crate) fn int(mut self, k: &str, v: i64) -> Self {
        self.key(k);
        let _ = write!(self.buf, "{v}");
        self
    }

    pub(crate) fn opt_int(mut self, k: &str, v: Option<i64>) -> Self {
        self.key(k);
        match v {
            Some(v) => {
                let _ = write!(self.buf, "{v}");
            }
            None => self.buf.push_str("null"),
        }
        self
    }

    pub(crate) fn bool(mut self, k: &str, v: bool) -> Self {
        self.key(k);
        self.buf.push_str(if v { "true" } else { "false" });
        self
    }

    pub(crate) fn time(self, k: &str, v: UnixMillis) -> Self {
        self.str(k, &v.to_rfc3339())
    }

    pub(crate) fn opt_time(self, k: &str, v: Option<UnixMillis>) -> Self {
        let s = v.map(UnixMillis::to_rfc3339);
        self.opt_str(k, s.as_deref())
    }

    /// A field whose value is already-encoded JSON.
    pub(crate) fn raw(mut self, k: &str, json: &str) -> Self {
        self.key(k);
        self.buf.push_str(json);
        self
    }

    pub(crate) fn finish(mut self) -> String {
        if !self.any {
            self.buf.push('{');
        }
        self.buf.push('}');
        self.buf
    }
}

/// Encode already-encoded JSON values as an array.
pub(crate) fn array(items: impl IntoIterator<Item = String>) -> String {
    let mut out = String::from("[");
    for (i, item) in items.into_iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&item);
    }
    out.push(']');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strings_are_escaped() {
        let mut s = String::new();
        push_str(&mut s, "a\"b\\c\nd\u{1}e\u{fffd}");
        assert_eq!(s, "\"a\\\"b\\\\c\\nd\\u0001e\u{fffd}\"");
    }

    #[test]
    fn objects_and_arrays() {
        let o = Obj::new()
            .str("a", "x")
            .int("b", -1)
            .bool("c", true)
            .opt_str("d", None)
            .finish();
        assert_eq!(o, "{\"a\":\"x\",\"b\":-1,\"c\":true,\"d\":null}");
        assert_eq!(Obj::new().finish(), "{}");
        assert_eq!(array(vec!["1".into(), "2".into()]), "[1,2]");
        assert_eq!(array(Vec::new()), "[]");
    }
}
