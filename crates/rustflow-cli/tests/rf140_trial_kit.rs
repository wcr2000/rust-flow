//! RF-140: the trial kit in `deploy/` stays in step with the binary. The
//! example pipelines validate, every command line the manifests and units
//! give `rustflow` parses, the files kustomize lists exist, and the image
//! builds with the pinned toolchain. See specs/RF-140-trial-kit.md.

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

/// The items of the YAML block list under `key:` (one `- item` per line),
/// for the simple lists the kit's manifests use.
fn block_list(text: &str, key: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        if line.trim() != format!("{key}:") {
            continue;
        }
        let indent = line.len() - line.trim_start().len();
        for item in lines.by_ref() {
            let t = item.trim();
            if item.len() - item.trim_start().len() <= indent || !t.starts_with("- ") {
                break;
            }
            let v = t.trim_start_matches("- ");
            let v = v.split(" #").next().unwrap_or(v).trim();
            out.push(v.to_owned());
        }
        break;
    }
    out
}

fn parses(args: &[String], source: &str) {
    if let Err(e) = parse_invocation(args) {
        panic!(
            "{source}: `rustflow {}` does not parse: {e}",
            args.join(" ")
        );
    }
}

#[test]
fn example_pipelines_validate() {
    let dir = repo().join("deploy/kubernetes/pipelines");
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "yaml"))
        .collect();
    files.sort();
    assert_eq!(files.len(), 3, "{files:?}");
    let out = Command::new(BIN)
        .arg("validate")
        .args(&files)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn kustomization_lists_existing_files() {
    let text = read("deploy/kubernetes/kustomization.yaml");
    let resources = block_list(&text, "resources");
    let files = block_list(&text, "files");
    assert!(resources.len() >= 5, "{resources:?}");
    assert_eq!(files.len(), 3, "{files:?}");
    for rel in resources.iter().chain(&files) {
        let path = repo().join("deploy/kubernetes").join(rel);
        assert!(path.is_file(), "kustomization.yaml lists missing {rel}");
    }
    // The secret example is never applied: real secrets come from elsewhere.
    assert!(
        !resources.iter().any(|r| r.contains("secret")),
        "{resources:?}"
    );
}

#[test]
fn manifest_command_lines_parse() {
    for (file, first) in [
        ("deploy/kubernetes/serve.yaml", "serve"),
        ("deploy/kubernetes/worker.yaml", "worker"),
        ("deploy/kubernetes/db-upgrade-job.yaml", "db"),
    ] {
        let text = read(file);
        let mut args = block_list(&text, "args");
        if args.is_empty() {
            // `args: [db, upgrade, ...]` on one line.
            let line = text
                .lines()
                .find(|l| l.trim().starts_with("args: ["))
                .unwrap();
            let inner = line
                .trim()
                .trim_start_matches("args: [")
                .trim_end_matches(']');
            args = inner.split(',').map(|s| s.trim().to_owned()).collect();
        }
        assert_eq!(args.first().map(String::as_str), Some(first), "{file}");
        parses(&args, file);
    }
}

#[test]
fn systemd_command_lines_parse() {
    for file in [
        "deploy/single-host/rustflow-serve.service",
        "deploy/single-host/rustflow-worker.service",
    ] {
        let text = read(file);
        let mut seen = 0;
        for line in text.lines() {
            let Some(cmd) = line
                .strip_prefix("ExecStart=")
                .or_else(|| line.strip_prefix("ExecStartPre="))
            else {
                continue;
            };
            let mut words = cmd.split_whitespace();
            assert_eq!(words.next(), Some("/usr/local/bin/rustflow"), "{file}");
            let args: Vec<String> = words.map(str::to_owned).collect();
            parses(&args, file);
            seen += 1;
        }
        assert!(seen >= 1, "{file} has no ExecStart");
    }
}

#[test]
fn image_uses_the_pinned_toolchain() {
    let toolchain = read("rust-toolchain.toml");
    let version = toolchain
        .lines()
        .find_map(|l| l.trim().strip_prefix("channel = "))
        .unwrap()
        .trim_matches('"');
    let dockerfile = read("deploy/container/Dockerfile");
    let build = dockerfile
        .lines()
        .find(|l| l.starts_with("FROM") && l.contains("rust:"))
        .unwrap();
    assert!(
        build.contains(&format!("rust:{version}-")),
        "Dockerfile builds with `{build}`, rust-toolchain.toml pins {version}"
    );
    assert!(
        dockerfile.contains("--locked"),
        "the image must build from Cargo.lock"
    );
    assert!(
        dockerfile.contains("USER 10001"),
        "the image must not run as root"
    );
}
