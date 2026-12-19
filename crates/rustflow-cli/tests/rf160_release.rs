//! RF-160: the release files agree with the version being prepared, and the
//! build workflow can only build. See specs/RF-160-release-prep.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::{Path, PathBuf};
use std::process::Command;

use yaml_rust2::{Yaml, YamlLoader};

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

fn keys(y: &Yaml) -> Vec<String> {
    let mut keys: Vec<String> = y
        .as_hash()
        .map(|h| {
            h.keys()
                .filter_map(|k| k.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    keys.sort();
    keys
}

#[test]
fn build_workflow_only_builds() {
    let text = read(".github/workflows/build.yml");
    let doc = YamlLoader::load_from_str(&text).unwrap().remove(0);

    // The token can read the repository and nothing else, and no job widens it.
    let permissions = &doc["permissions"];
    assert_eq!(keys(permissions), ["contents"], "{permissions:?}");
    assert_eq!(permissions["contents"].as_str(), Some("read"));
    let jobs = doc["jobs"].as_hash().unwrap();
    for (name, job) in jobs {
        assert!(
            job["permissions"].is_badvalue(),
            "job {name:?} sets permissions"
        );
    }

    // Triggers: version tags, by hand, and pull requests (no pull_request_target
    // or workflow_run, which run with more access).
    let on = &doc["on"];
    assert_eq!(keys(on), ["pull_request", "push", "workflow_dispatch"]);
    assert_eq!(keys(&on["push"]), ["tags"], "push must be tags only");

    // No step publishes, tags, pushes or uses a secret.
    let code: String = text
        .lines()
        .filter(|l| !l.trim_start().starts_with('#'))
        .collect::<Vec<_>>()
        .join("\n");
    for forbidden in [
        "gh release",
        "gh api",
        "repos/",
        "action-gh-release",
        "create-release",
        "upload-release-asset",
        "git push",
        "git tag",
        "secrets.",
        "curl ",
    ] {
        assert!(
            !code.contains(forbidden),
            "build.yml contains `{forbidden}`"
        );
    }

    // Every action is pinned to a full commit SHA.
    let mut pinned = 0;
    for line in code.lines().filter(|l| l.contains("uses: ")) {
        let pin = line.split('@').nth(1).unwrap_or("");
        let sha = pin.split_whitespace().next().unwrap_or("");
        assert!(
            sha.len() == 40 && sha.chars().all(|c| c.is_ascii_hexdigit()),
            "not pinned to a commit: {line}"
        );
        pinned += 1;
    }
    assert!(pinned >= 2);
}
