# RF-160 — Release preparation for 0.1.0

Status: implemented (preparation only; nothing is tagged or published)
Upstream reference: none.
Builds on: RF-140 (deployment files), RF-150 (docs).

## Why

A maintainer should be able to approve and publish 0.1.0 without more work:
the version set, the changes listed, notes written, and binaries built by
CI from the tagged commit.

## What is prepared

- Workspace version `0.1.0` (`Cargo.toml`, `Cargo.lock`); `rustflow
  --version` and the `rustflow_build_info` metric report it.
- `CHANGELOG.md` with a `0.1.0` section marked "not released yet".
- `docs/releases/v0.1.0.md`: draft release notes.
- `.github/workflows/build.yml`: builds `rustflow` for x86_64 and aarch64
  Linux (on Ubuntu 22.04, so glibc 2.35 or newer) and aarch64 macOS,
  packages each with the license, notice, README and changelog, writes a
  SHA-256 file, and keeps them as workflow artifacts for 30 days. It runs on
  a pushed `v*` tag, by hand, and on pull requests that touch the release
  files (Linux only there). It has read-only repository permissions and
  never creates a release, pushes or tags.

## Publishing (manual, by a maintainer)

1. Change the changelog heading's "not released yet" to the release date
   and remove "draft" from the notes.
2. Tag the commit `v0.1.0` and push the tag; the workflow builds the
   archives.
3. Create the GitHub release from the tag with the notes, and attach the
   archives and `.sha256` files from the workflow run.

## Acceptance

`crates/rustflow-cli/tests/rf160_release.rs` checks that `--version` prints
the crate version, the changelog and release notes have a section for it,
both kustomizations use it as the image tag, and the build workflow has
read-only permissions, contains no release, push, tag or secret steps, and
pins every action to a commit.
