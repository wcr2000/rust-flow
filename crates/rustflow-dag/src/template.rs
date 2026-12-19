//! Placeholders in task commands and environment values (RF-111, RF-119):
//! `${params.NAME}`, `${run.FIELD}` and `${output.TASK}` or
//! `${output.TASK.path.to.field}`. Only `${` directly followed by
//! `params.`, `run.` or `output.` starts a placeholder, so shell syntax such
//! as `${HOME}` or `${VAR%%-*}` passes through unchanged (a dot is not
//! allowed in shell variable names). `$${params.` (and the same for `run.`
//! and `output.`) writes the text literally. There is no other syntax: no
//! expressions, no nesting, no recursion.

use std::fmt;

/// Run fields a placeholder may name.
pub const RUN_FIELDS: &[&str] = &["id", "key", "trigger", "logical_start", "logical_end"];

/// One piece of a parsed template.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Piece {
    /// Text copied as it is.
    Text(String),
    /// `${params.NAME}`.
    Param(String),
    /// `${run.FIELD}`.
    Run(String),
    /// `${output.TASK}` (empty path) or `${output.TASK.a.b}`.
    Output {
        /// Upstream task ID.
        task: String,
        /// Dotted path into the output value; empty for the whole value.
        path: String,
    },
}

/// A placeholder that cannot be parsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TemplateError(pub String);

impl fmt::Display for TemplateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

fn is_name(s: &str) -> bool {
    let mut c = s.chars();
    matches!(c.next(), Some(ch) if ch.is_ascii_alphanumeric() || ch == '_')
        && c.all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-'))
}

/// Split `text` into pieces.
pub fn parse_template(text: &str) -> Result<Vec<Piece>, TemplateError> {
    let mut out: Vec<Piece> = Vec::new();
    let mut lit = String::new();
    let mut rest = text;
    while let Some(i) = rest.find('$') {
        lit.push_str(&rest[..i]);
        let tail = &rest[i..];
        if let Some(after) = tail.strip_prefix("$${").filter(|a| starts_placeholder(a)) {
            lit.push_str("${");
            rest = after;
        } else if let Some(after) = tail.strip_prefix("${").filter(|a| starts_placeholder(a)) {
            let end = after
                .find('}')
                .ok_or_else(|| TemplateError("`${` without a closing `}`".into()))?;
            let inner = &after[..end];
            if !lit.is_empty() {
                out.push(Piece::Text(std::mem::take(&mut lit)));
            }
            out.push(placeholder(inner)?);
            rest = &after[end + 1..];
        } else {
            lit.push('$');
            rest = &tail[1..];
        }
    }
    lit.push_str(rest);
    if !lit.is_empty() {
        out.push(Piece::Text(lit));
    }
    Ok(out)
}

/// Whether text after `${` begins a RustFlow placeholder.
fn starts_placeholder(after: &str) -> bool {
    ["params.", "run.", "output."]
        .iter()
        .any(|p| after.starts_with(p))
}

fn placeholder(inner: &str) -> Result<Piece, TemplateError> {
    let bad = || {
        TemplateError(format!(
            "`${{{inner}}}` is not a placeholder; use ${{params.NAME}}, ${{run.FIELD}} \
             (one of {}) or ${{output.TASK}} / ${{output.TASK.path}}",
            RUN_FIELDS.join(", ")
        ))
    };
    let (kind, rest) = inner.split_once('.').ok_or_else(bad)?;
    match kind {
        "params" if is_name(rest) => Ok(Piece::Param(rest.to_owned())),
        "run" if RUN_FIELDS.contains(&rest) => Ok(Piece::Run(rest.to_owned())),
        "output" => {
            let (task, path) = rest.split_once('.').unwrap_or((rest, ""));
            let path_ok = path.is_empty() || path.split('.').all(|p| !p.is_empty());
            if task.is_empty() || !path_ok {
                return Err(bad());
            }
            Ok(Piece::Output {
                task: task.to_owned(),
                path: path.to_owned(),
            })
        }
        _ => Err(bad()),
    }
}

/// Values for placeholders.
pub trait Lookup {
    /// Text for `${params.name}`, `None` if unknown.
    fn param(&self, name: &str) -> Option<String>;
    /// Text for `${run.field}`.
    fn run(&self, field: &str) -> Option<String>;
    /// Text for `${output.task.path}`. `Ok(None)` means "no value" and
    /// renders as the empty string; `Err` stops the task.
    fn output(&self, task: &str, path: &str) -> Result<Option<String>, String>;
}

/// Substitute every placeholder in `text`.
pub fn render(text: &str, values: &dyn Lookup) -> Result<String, String> {
    let pieces = parse_template(text).map_err(|e| e.to_string())?;
    let mut out = String::new();
    for p in pieces {
        match p {
            Piece::Text(t) => out.push_str(&t),
            Piece::Param(n) => out.push_str(
                &values
                    .param(&n)
                    .ok_or_else(|| format!("parameter `{n}` has no value"))?,
            ),
            Piece::Run(f) => out.push_str(&values.run(&f).unwrap_or_default()),
            Piece::Output { task, path } => {
                out.push_str(&values.output(&task, &path)?.unwrap_or_default());
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
#[allow(clippy::panic, clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn parses_pieces_and_escapes() {
        assert_eq!(
            parse_template("a ${params.n} b $${params.x} $5 ${output.t.k.0}${run.id}"),
            Ok(vec![
                Piece::Text("a ".into()),
                Piece::Param("n".into()),
                Piece::Text(" b ${params.x} $5 ".into()),
                Piece::Output {
                    task: "t".into(),
                    path: "k.0".into()
                },
                Piece::Run("id".into()),
            ])
        );
        assert_eq!(
            parse_template("plain"),
            Ok(vec![Piece::Text("plain".into())])
        );
        // Shell syntax is left alone.
        for shell in ["${HOME}", "${X%%-*}", "$${HOME}", "a$", "${params}"] {
            assert_eq!(
                parse_template(shell),
                Ok(vec![Piece::Text(shell.into())]),
                "{shell}"
            );
        }
        for bad in [
            "${params.}",
            "${run.nope}",
            "${output.}",
            "${output.t..k}",
            "${params.n",
        ] {
            assert!(parse_template(bad).is_err(), "{bad}");
        }
    }
}
