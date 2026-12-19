//! RF-150: the user documentation stays in step with the binary. Every
//! example pipeline and every pipeline in the reference validates, every
//! `rustflow` command line in the docs parses, and the reference names
//! every pipeline key the schema accepts.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::{Path, PathBuf};
use std::process::Command;

use rustflow_cli::parse_invocation;

const BIN: &str = env!("CARGO_BIN_EXE_rustflow");

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn read(rel: &str) -> String {
    let path = repo().join(rel);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// Markdown files a reader is pointed to.
const DOCS: &[&str] = &[
    "README.md",
    "docs/getting-started.md",
    "docs/pipeline-reference.md",
    "docs/operations.md",
    "docs/trial/side-by-side.md",
    "docs/trial/rewriting-airflow-dags.md",
    "examples/README.md",
    "deploy/README.md",
];

/// The fenced code blocks of a Markdown text, with their info strings.
fn code_blocks(text: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut current: Option<(String, String)> = None;
    for line in text.lines() {
        let trimmed = line.trim_start();
        if let Some(info) = trimmed.strip_prefix("```") {
            match current.take() {
                Some(block) => out.push(block),
                None => current = Some((info.trim().to_owned(), String::new())),
            }
        } else if let Some((_, body)) = current.as_mut() {
            body.push_str(line);
            body.push('\n');
        }
    }
    out
}

fn validate(path: &Path) {
    let out = Command::new(BIN)
        .arg("validate")
        .arg(path)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}: {}{}",
        path.display(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn example_pipelines_validate() {
    let mut files: Vec<PathBuf> = std::fs::read_dir(repo().join("examples"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "yaml"))
        .collect();
    files.sort();
    assert!(files.len() >= 5, "{files:?}");
    let listed = read("examples/README.md");
    for f in &files {
        validate(f);
        let name = f.file_name().unwrap().to_str().unwrap();
        assert!(
            listed.contains(name),
            "examples/README.md does not list {name}"
        );
    }
}

#[test]
fn pipelines_in_the_docs_validate() {
    let dir = std::env::temp_dir().join(format!("rustflow-rf150-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut n = 0;
    for doc in DOCS {
        for (info, body) in code_blocks(&read(doc)) {
            if info != "yaml" || !body.contains("version: 1") {
                continue;
            }
            let path = dir.join(format!("doc-{n}.yaml"));
            std::fs::write(&path, &body).unwrap();
            let out = Command::new(BIN)
                .arg("validate")
                .arg(&path)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "a pipeline in {doc} does not validate:\n{body}\n{}{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            n += 1;
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
    assert!(n >= 4, "only {n} pipelines found in the docs");
}

#[test]
fn command_lines_in_the_docs_parse() {
    let mut n = 0;
    for doc in DOCS {
        for (info, body) in code_blocks(&read(doc)) {
            if !matches!(info.as_str(), "" | "sh" | "console") {
                continue;
            }
            for line in body.lines() {
                let line = line.split(" #").next().unwrap_or(line).trim();
                let mut words = line.split_whitespace();
                let Some(first) = words.next() else { continue };
                if first != "rustflow" && !first.ends_with("/rustflow") {
                    continue;
                }
                let args: Vec<String> = words.map(str::to_owned).collect();
                if let Err(e) = parse_invocation(&args) {
                    panic!("{doc}: `{line}` does not parse: {e}");
                }
                n += 1;
            }
        }
    }
    assert!(n >= 20, "only {n} command lines found in the docs");
}

/// The strings of `const NAME: &[&str] = &[ ... ];` in schema.rs.
fn schema_list(source: &str, name: &str) -> Vec<String> {
    let start = source
        .find(&format!("const {name}: &[&str] = &["))
        .unwrap_or_else(|| panic!("{name} not found in schema.rs"));
    let rest = &source[start..];
    let body = &rest[rest.find("= &[").unwrap() + 4..rest.find("];").unwrap()];
    body.split(',')
        .map(|s| s.trim().trim_matches('"').to_owned())
        .filter(|s| !s.is_empty())
        .collect()
}

#[test]
fn reference_names_every_schema_key() {
    let source = read("crates/rustflow-dag/src/schema.rs");
    let reference = read("docs/pipeline-reference.md");
    let mut n = 0;
    for list in [
        "TOP_FIELDS",
        "TRIGGER_FIELDS",
        "PARAM_FIELDS",
        "DEFAULT_FIELDS",
        "TASK_FIELDS",
        "RESOURCE_FIELDS",
        "MAP_FIELDS",
        "ENV_REF_FIELDS",
    ] {
        for key in schema_list(&source, list) {
            // A table row that names the key: `key` or `{key: ...}`.
            let in_table = reference.lines().any(|l| {
                l.starts_with('|')
                    && (l.contains(&format!("`{key}`")) || l.contains(&format!("`{{{key}:")))
            });
            assert!(
                in_table,
                "docs/pipeline-reference.md has no table row for `{key}` ({list})"
            );
            n += 1;
        }
    }
    assert!(n >= 40, "{n}");
}
