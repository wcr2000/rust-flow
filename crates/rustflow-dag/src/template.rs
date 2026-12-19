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
    /// `${map.index}`, `${map.item}` or `${map.item.a.b}` in a mapped task
    /// (RF-117).
    Map {
        /// `index` or `item`.
        field: String,
        /// Dotted path into the item (only for `item`); empty for all of it.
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
    ["params.", "run.", "output.", "map."]
        .iter()
        .any(|p| after.starts_with(p))
}

fn placeholder(inner: &str) -> Result<Piece, TemplateError> {
    let bad = || {
        TemplateError(format!(
            "`${{{inner}}}` is not a placeholder; use ${{params.NAME}}, ${{run.FIELD}} \
             (one of {}), ${{output.TASK}} / ${{output.TASK.path}}, or in a mapped task \
             ${{map.index}} / ${{map.item}} / ${{map.item.path}}",
            RUN_FIELDS.join(", ")
        ))
    };
    let (kind, rest) = inner.split_once('.').ok_or_else(bad)?;
    match kind {
        "params" if is_name(rest) => Ok(Piece::Param(rest.to_owned())),
        "run" if RUN_FIELDS.contains(&rest) => Ok(Piece::Run(rest.to_owned())),
        "output" => {
            // Task IDs may contain dots, so `task` and `path` are split at
            // the first dot here and re-split against the task's
            // dependencies by [`resolve_output`].
            let (task, path) = rest.split_once('.').unwrap_or((rest, ""));
            let segment_ok = |p: &str| {
                !p.is_empty()
                    && p.chars()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
            };
            if task.is_empty() || !rest.split('.').all(segment_ok) {
                return Err(bad());
            }
            Ok(Piece::Output {
                task: task.to_owned(),
                path: path.to_owned(),
            })
        }
        "map" => {
            let (field, path) = rest.split_once('.').unwrap_or((rest, ""));
            let segment_ok = |p: &str| {
                !p.is_empty()
                    && p.chars()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
            };
            match field {
                "index" if path.is_empty() => Ok(Piece::Map {
                    field: field.to_owned(),
                    path: String::new(),
                }),
                "item" if path.is_empty() || path.split('.').all(segment_ok) => Ok(Piece::Map {
                    field: field.to_owned(),
                    path: path.to_owned(),
                }),
                _ => Err(bad()),
            }
        }
        _ => Err(bad()),
    }
}

/// Split an output placeholder against the task's dependencies: the
/// longest dependency ID that the reference starts with (whole dot-separated
/// segments) is the task, the rest is the path. `None` if no dependency
/// matches.
pub fn resolve_output<'a>(task: &str, path: &str, deps: &[&'a str]) -> Option<(&'a str, String)> {
    let full = if path.is_empty() {
        task.to_owned()
    } else {
        format!("{task}.{path}")
    };
    deps.iter()
        .filter(|d| full == **d || full.starts_with(&format!("{d}.")))
        .max_by_key(|d| d.len())
        .map(|d| (*d, full[d.len()..].trim_start_matches('.').to_owned()))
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
    /// Text for `${map.index}` / `${map.item.path}` (RF-117). The default
    /// has no mapped item.
    fn map(&self, field: &str, path: &str) -> Result<Option<String>, String> {
        let _ = (field, path);
        Err("`${map.…}` is only available in a mapped task".to_owned())
    }
}

/// Substitute every placeholder in `text`.
pub fn render(text: &str, values: &dyn Lookup) -> Result<String, String> {
    let pieces = parse_template(text).map_err(|e| e.to_string())?;
    let mut out = String::new();
    for p in pieces {
        render_piece(&mut out, p, values)?;
    }
    if out.contains('\0') {
        return Err(
            "a placeholder's value contains a NUL byte, which no command line or \
                    environment value can carry"
                .to_owned(),
        );
    }
    Ok(out)
}

fn render_piece(out: &mut String, p: Piece, values: &dyn Lookup) -> Result<(), String> {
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
        Piece::Map { field, path } => {
            out.push_str(&values.map(&field, &path)?.unwrap_or_default());
        }
    }
    Ok(())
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
        assert_eq!(
            resolve_output("a", "b.k", &["a", "a.b"]),
            Some(("a.b", "k".to_owned()))
        );
        assert_eq!(
            resolve_output("my", "task", &["my.task"]),
            Some(("my.task", String::new()))
        );
        assert_eq!(
            resolve_output("a", "x", &["a"]),
            Some(("a", "x".to_owned()))
        );
        assert_eq!(resolve_output("ab", "", &["a"]), None);
        for bad in [
            "${params.}",
            "${run.nope}",
            "${output.}",
            "${output.t..k}",
            "${output.t.a b}",
            "${output.t.${params.x}}",
            "${params.n",
        ] {
            assert!(parse_template(bad).is_err(), "{bad}");
        }
    }
}
