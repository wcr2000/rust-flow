//! RF-160: the release files agree with the version being prepared, and the
//! build workflow can only build. See specs/RF-160-release-prep.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::{Path, PathBuf};
use std::process::Command;

const BIN: &str = env!("CARGO_BIN_EXE_rustflow");
const VERSION: &str = env!("CARGO_PKG_VERSION");

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn read(rel: &str) -> String {
    let path = repo().join(rel);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

#[test]
fn version_flag_prints_the_crate_version() {
    let out = Command::new(BIN).arg("--version").output().unwrap();
    assert!(out.status.success());
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        format!("rustflow {VERSION}")
    );
}

#[test]
fn changelog_and_release_notes_cover_this_version() {
    let changelog = read("CHANGELOG.md");
    assert!(
        changelog.contains(&format!("## [{VERSION}]")),
        "CHANGELOG.md has no section for {VERSION}"
    );
    assert!(changelog.contains("## [Unreleased]"));
    let notes = read(&format!("docs/releases/v{VERSION}.md"));
    assert!(
        notes.starts_with(&format!("# RustFlow {VERSION}")),
        "{notes}"
    );
}

#[test]
fn deployment_files_use_this_version() {
    for file in [
        "deploy/kubernetes/kustomization.yaml",
        "deploy/kubernetes/upgrade/kustomization.yaml",
    ] {
        let text = read(file);
        let line = text
            .lines()
            .find(|l| l.trim().starts_with("newTag:"))
            .unwrap();
        assert!(line.contains(&format!("\"{VERSION}\"")), "{file}: {line}");
    }
}

#[test]
fn build_workflow_only_builds() {
    let wf = read(".github/workflows/build.yml");
    let code: String = wf
        .lines()
        .filter(|l| !l.trim_start().starts_with('#'))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(code.contains("permissions:\n  contents: read"), "{code}");
    for forbidden in [
        "contents: write",
        "gh release",
        "action-gh-release",
        "create-release",
        "upload-release-asset",
        "git push",
        "git tag",
        "secrets.",
    ] {
        assert!(
            !code.contains(forbidden),
            "build.yml contains `{forbidden}`"
        );
    }
    // Every action is pinned to a full commit SHA.
    for line in code.lines().filter(|l| l.contains("uses: ")) {
        let pin = line.split('@').nth(1).unwrap_or("");
        let sha = pin.split_whitespace().next().unwrap_or("");
        assert!(
            sha.len() == 40 && sha.chars().all(|c| c.is_ascii_hexdigit()),
            "not pinned to a commit: {line}"
        );
    }
}
