# RF-160 — Release preparation for 0.1.0

Status: implemented (preparation only; nothing is tagged or published)
Upstream reference: none.
Builds on: RF-140 (deployment files), RF-150 (docs).

## Why

A maintainer should be able to approve and publish 0.1.0 with a short
checklist: the version set, the changes listed, notes written, and
binaries, notices and an SBOM built by CI from the tagged commit.

## What is prepared

- Workspace version `0.1.0` (`Cargo.toml`, `Cargo.lock`); `rustflow
  --version` and the `rustflow_build_info` metric report it.
- `CHANGELOG.md` with a `0.1.0` section, dated when the release is approved.
- `docs/releases/v0.1.0.md`: draft release notes.
- `.github/workflows/build.yml`: builds `rustflow` for x86_64 and aarch64
  Linux (on Ubuntu 22.04, so glibc 2.35 or newer; aarch64 cross-compiled)
  and aarch64 macOS (macOS 11 or newer), smoke-tests each binary
  (`--version` and `validate` on the examples; one `run` on the native
  builds only, since tasks did not run under qemu for aarch64 Linux), and packages it with `LICENSE`, `NOTICE`, `README.md`,
  `CHANGELOG.md` and `THIRD-PARTY-NOTICES.txt`. Next to each archive it
  writes a CycloneDX SBOM and a SHA-256 file, and keeps them as workflow
  artifacts for 30 days. On a tag push it fails unless the tag is
  `v<crate version>`, the changelog section is dated and the notes no
  longer say draft. It runs on a pushed `v*` tag, by hand, and on pull
  requests that touch the release files (Linux only there). It has
  read-only repository permissions and never creates a release, pushes or
  tags.
- `scripts/release_notices.py`: follows the binary's normal dependencies in
  `cargo metadata` and writes the notices file and the SBOM. It fails if a
  crate has no license expression or no license file, so a release cannot
  go out without its notices (`docs/sop/LICENSE_POLICY.md`).

- `scripts/release_bump.py`: prepares a version bump in one command —
  workspace version in `Cargo.toml`, the workspace members in `Cargo.lock`,
  both Kubernetes `newTag` lines, the dated `CHANGELOG.md` section, the
  `docs/releases/vX.Y.Z.md` notes skeleton with versioned install commands,
  the `README.md` status line, and on a minor bump a `SECURITY.md`
  supported-versions row. Human-written prose stays as `TODO(release-bump)`
  markers; `--check` re-asserts the invariants tested in
  `crates/rustflow-cli/tests/rf160_release.rs` plus the provenance gate
  (`docs/sop/LICENSE_POLICY.md` rule 6) and fails while a marker or a pending
  record remains. Unit tests: `benchmarks/tests/test_release_bump.py`.

## Publishing (manual, by a maintainer)

1. Run the workflow by hand on `main` once, so the macOS job has run, and
   check its artifacts.
2. In one commit: date the changelog heading (`## [0.1.0] - YYYY-MM-DD`),
   remove the draft banner from the notes, change README's status line, and
   update the supported versions in `SECURITY.md`.
3. Tag that commit `v0.1.0` and push the tag; the workflow checks the tag
   against the version and builds the archives.
4. Create the GitHub release from the tag with the notes, and attach the
   archives, SBOMs and `.sha256` files from the workflow run.

Not done by the workflow, and to decide before 1.0: signing the archives
and build provenance attestations (on a private repository these need a
GitHub plan that offers them, and `id-token: write`).

## Acceptance

`crates/rustflow-cli/tests/rf160_release.rs` checks that `--version` prints
the crate version, the changelog and release notes have a section for it,
both kustomizations use it as the image tag, and the build workflow has
read-only permissions, contains no release, push, tag or secret steps, and
pins every action to a commit. The workflow file is parsed: the
top-level token permissions must be exactly `contents: read`, no job may
set its own, and the triggers must be exactly tag pushes, manual runs and
pull requests.
