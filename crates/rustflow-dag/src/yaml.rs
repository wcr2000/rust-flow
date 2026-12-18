//! YAML text loader (RF-001 syntax layer).
//!
//! Turns one YAML document into a [`Value`] tree with the YAML 1.2 core
//! schema, keeping mapping entries in source order and duplicates included,
//! so that [`decode`] can report them. Anchors, aliases, custom tags and
//! multiple documents are rejected, and input size and nesting depth are
//! limited, so a pipeline file means exactly what it says.

use yaml_rust2::parser::{Event, Parser, Tag};
use yaml_rust2::scanner::{Marker, ScanError, TScalarStyle};

use crate::diagnostic::{Diagnostic, DiagnosticKind, Diagnostics};
use crate::schema::{PipelineSpec, decode};
use crate::value::Value;

/// Largest pipeline document accepted, in bytes.
pub const MAX_YAML_BYTES: usize = 1024 * 1024;

/// Deepest nesting of sequences and mappings accepted.
pub const MAX_YAML_DEPTH: usize = 64;

const CORE_TAG_PREFIX: &str = "tag:yaml.org,2002:";

/// Parses one YAML document into a [`Value`] tree.
///
/// Errors are [`DiagnosticKind::Syntax`] diagnostics that name the line and
/// column where the problem was found.
pub fn parse_yaml(text: &str) -> Result<Value, Diagnostics> {
    if text.len() > MAX_YAML_BYTES {
        return Err(syntax(format!(
            "line 1, column 1: document is {} bytes, larger than the limit of {MAX_YAML_BYTES} bytes",
            text.len()
        )));
    }
    Builder::default()
        .run(text)
        .map_err(|d| Diagnostics::from_vec(vec![d]))
}

/// Parses YAML text and decodes it as a v1 pipeline document.
pub fn load_pipeline(text: &str) -> Result<PipelineSpec, Diagnostics> {
    decode(&parse_yaml(text)?)
}

fn syntax(message: String) -> Diagnostics {
    Diagnostics::from_vec(vec![Diagnostic::new(DiagnosticKind::Syntax, "", message)])
}

fn at(mark: Marker, message: impl AsRef<str>) -> Diagnostic {
    Diagnostic::new(
        DiagnosticKind::Syntax,
        "",
        format!(
            "line {}, column {}: {}",
            mark.line(),
            mark.col() + 1,
            message.as_ref()
        ),
    )
}

fn scan_error(e: &ScanError) -> Diagnostic {
    at(*e.marker(), e.info())
}

enum Frame {
    Seq(Vec<Value>),
    Map {
        entries: Vec<(String, Value)>,
        key: Option<String>,
    },
}

#[derive(Default)]
struct Builder {
    stack: Vec<Frame>,
    root: Option<Value>,
    documents: usize,
}

impl Builder {
    fn run(mut self, text: &str) -> Result<Value, Diagnostic> {
        let mut parser = Parser::new_from_str(text);
        let mut end;
        loop {
            let (event, mark) = parser.next_token().map_err(|e| scan_error(&e))?;
            end = mark;
            match event {
                Event::Nothing | Event::StreamStart | Event::DocumentEnd => {}
                Event::StreamEnd => break,
                Event::DocumentStart => {
                    if self.documents > 0 {
                        return Err(at(
                            mark,
                            "only one document is allowed; found a second document",
                        ));
                    }
                    self.documents += 1;
                }
                Event::Alias(_) => {
                    return Err(at(mark, "anchors and aliases are not supported"));
                }
                Event::Scalar(text, style, anchor, tag) => {
                    check_anchor(anchor, mark)?;
                    self.scalar(text, style, tag.as_ref(), mark)?;
                }
                Event::SequenceStart(anchor, tag) => {
                    check_anchor(anchor, mark)?;
                    check_collection_tag(tag.as_ref(), "seq", mark)?;
                    self.open(Frame::Seq(Vec::new()), mark)?;
                }
                Event::MappingStart(anchor, tag) => {
                    check_anchor(anchor, mark)?;
                    check_collection_tag(tag.as_ref(), "map", mark)?;
                    self.open(
                        Frame::Map {
                            entries: Vec::new(),
                            key: None,
                        },
                        mark,
                    )?;
                }
                Event::SequenceEnd | Event::MappingEnd => {
                    let value = match self.stack.pop() {
                        Some(Frame::Seq(items)) => Value::Seq(items),
                        Some(Frame::Map { entries, .. }) => Value::Map(entries),
                        None => return Err(at(mark, "unbalanced collection end")),
                    };
                    self.push(value, mark)?;
                }
            }
        }
        match self.root {
            None | Some(Value::Null) => Err(at(end, "the document is empty")),
            Some(value) => Ok(value),
        }
    }

    fn open(&mut self, frame: Frame, mark: Marker) -> Result<(), Diagnostic> {
        if let Some(Frame::Map { key: None, .. }) = self.stack.last() {
            return Err(at(mark, "mapping keys must be plain text, not collections"));
        }
        if self.stack.len() >= MAX_YAML_DEPTH {
            return Err(at(
                mark,
                format!("nesting is deeper than {MAX_YAML_DEPTH} levels"),
            ));
        }
        self.stack.push(frame);
        Ok(())
    }

    fn scalar(
        &mut self,
        text: String,
        style: TScalarStyle,
        tag: Option<&Tag>,
        mark: Marker,
    ) -> Result<(), Diagnostic> {
        if let Some(Frame::Map {
            key: key @ None, ..
        }) = self.stack.last_mut()
        {
            // A key keeps its text as written, so `1:` names the key "1",
            // but a tagged key must still match its tag.
            if tag.is_some() {
                resolve_scalar(text.clone(), style, tag, mark)?;
            }
            *key = Some(text);
            return Ok(());
        }
        let value = resolve_scalar(text, style, tag, mark)?;
        self.push(value, mark)
    }

    fn push(&mut self, value: Value, mark: Marker) -> Result<(), Diagnostic> {
        match self.stack.last_mut() {
            None => {
                if self.root.is_some() {
                    return Err(at(mark, "only one root value is allowed"));
                }
                self.root = Some(value);
            }
            Some(Frame::Seq(items)) => items.push(value),
            Some(Frame::Map { entries, key }) => match key.take() {
                Some(k) => entries.push((k, value)),
                None => {
                    return Err(at(mark, "mapping keys must be plain text, not collections"));
                }
            },
        }
        Ok(())
    }
}

fn check_anchor(anchor: usize, mark: Marker) -> Result<(), Diagnostic> {
    if anchor == 0 {
        Ok(())
    } else {
        Err(at(mark, "anchors and aliases are not supported"))
    }
}

/// Returns the core-schema name of a `!!` tag, or an error for any other tag.
fn core_tag(tag: &Tag, mark: Marker) -> Result<&str, Diagnostic> {
    let name = if tag.handle == CORE_TAG_PREFIX || tag.handle == "!!" {
        tag.suffix.as_str()
    } else {
        ""
    };
    match name {
        "str" | "int" | "float" | "bool" | "null" | "seq" | "map" => Ok(name),
        _ => Err(at(
            mark,
            format!(
                "tag `{}{}` is not supported; only standard tags such as !!str are allowed",
                tag.handle, tag.suffix
            ),
        )),
    }
}

fn check_collection_tag(tag: Option<&Tag>, expected: &str, mark: Marker) -> Result<(), Diagnostic> {
    let Some(tag) = tag else { return Ok(()) };
    let name = core_tag(tag, mark)?;
    if name == expected {
        Ok(())
    } else {
        Err(at(
            mark,
            format!("tag !!{name} cannot be used on a {expected}"),
        ))
    }
}

fn resolve_scalar(
    text: String,
    style: TScalarStyle,
    tag: Option<&Tag>,
    mark: Marker,
) -> Result<Value, Diagnostic> {
    let Some(tag) = tag else {
        return Ok(match style {
            TScalarStyle::Plain => resolve_plain(text),
            _ => Value::Str(text),
        });
    };
    let name = core_tag(tag, mark)?;
    let resolved = match name {
        "str" => Some(Value::Str(text.clone())),
        "null" => is_null(&text).then_some(Value::Null),
        "bool" => parse_bool(&text).map(Value::Bool),
        "int" => parse_int(&text).map(Value::Int),
        "float" => parse_float(&text)
            .or_else(|| parse_int(&text).map(|i| i as f64))
            .map(Value::Float),
        _ => None,
    };
    resolved.ok_or_else(|| at(mark, format!("`{text}` is not a valid !!{name}")))
}

/// YAML 1.2 core schema resolution for an untagged plain scalar.
fn resolve_plain(text: String) -> Value {
    if is_null(&text) {
        Value::Null
    } else if let Some(b) = parse_bool(&text) {
        Value::Bool(b)
    } else if let Some(i) = parse_int(&text) {
        Value::Int(i)
    } else if let Some(f) = parse_float(&text) {
        Value::Float(f)
    } else if let Some(f) = big_int(&text) {
        // An integer too large for i64 is still a number, never a string.
        Value::Float(f)
    } else {
        Value::Str(text)
    }
}

fn is_null(s: &str) -> bool {
    matches!(s, "" | "~" | "null" | "Null" | "NULL")
}

fn parse_bool(s: &str) -> Option<bool> {
    match s {
        "true" | "True" | "TRUE" => Some(true),
        "false" | "False" | "FALSE" => Some(false),
        _ => None,
    }
}

fn is_decimal_int(s: &str) -> bool {
    let digits = s.strip_prefix(['-', '+']).unwrap_or(s);
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
}

fn parse_int(s: &str) -> Option<i64> {
    if let Some(oct) = s.strip_prefix("0o") {
        return radix(oct, 8);
    }
    if let Some(hex) = s.strip_prefix("0x") {
        return radix(hex, 16);
    }
    if is_decimal_int(s) {
        s.parse().ok()
    } else {
        None
    }
}

/// Value of a decimal, `0o` or `0x` integer that does not fit in i64.
fn big_int(s: &str) -> Option<f64> {
    let (digits, base) = if let Some(oct) = s.strip_prefix("0o") {
        (oct, 8)
    } else if let Some(hex) = s.strip_prefix("0x") {
        (hex, 16)
    } else if is_decimal_int(s) {
        return s.parse().ok();
    } else {
        return None;
    };
    if digits.is_empty() {
        return None;
    }
    digits.chars().try_fold(0.0_f64, |acc, c| {
        c.to_digit(base)
            .map(|d| acc * f64::from(base) + f64::from(d))
    })
}

fn radix(digits: &str, base: u32) -> Option<i64> {
    if digits.is_empty() || !digits.chars().all(|c| c.is_digit(base)) {
        return None;
    }
    i64::from_str_radix(digits, base).ok()
}

fn parse_float(s: &str) -> Option<f64> {
    let unsigned = s.strip_prefix(['-', '+']).unwrap_or(s);
    let negative = s.starts_with('-');
    match unsigned {
        ".inf" | ".Inf" | ".INF" => {
            return Some(if negative {
                f64::NEG_INFINITY
            } else {
                f64::INFINITY
            });
        }
        ".nan" | ".NaN" | ".NAN" if unsigned.len() == s.len() => return Some(f64::NAN),
        _ => {}
    }
    // [-+]? ( \. [0-9]+ | [0-9]+ ( \. [0-9]* )? ) ( [eE] [-+]? [0-9]+ )?
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(i) => (&unsigned[..i], Some(&unsigned[i + 1..])),
        None => (unsigned, None),
    };
    let (int_part, frac_part) = match mantissa.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (mantissa, None),
    };
    let all_digits = |p: &str| p.bytes().all(|b| b.is_ascii_digit());
    let mantissa_ok = match frac_part {
        Some(frac) => {
            all_digits(int_part) && all_digits(frac) && !(int_part.is_empty() && frac.is_empty())
        }
        None => !int_part.is_empty() && all_digits(int_part),
    };
    let exponent_ok = match exponent {
        Some(e) => {
            let digits = e.strip_prefix(['-', '+']).unwrap_or(e);
            !digits.is_empty() && all_digits(digits)
        }
        None => true,
    };
    // A bare integer is an int, not a float.
    if !mantissa_ok || !exponent_ok || (frac_part.is_none() && exponent.is_none()) {
        return None;
    }
    s.parse().ok()
}
