# Contributing to RustFlow

Thank you for your interest. RustFlow is pre-alpha and run by a small
maintainer team, so please open an issue before starting a large change.

## Ground rules

- Every change maps to a feature or issue ID (for example `RF-002`) with
  acceptance criteria.
- Write or update the behavior spec and tests **before** the implementation.
- Keep pull requests focused. Fill in the PR template completely, including
  real test evidence. Do not weaken tests or disable checks to get green.
- Do not copy code from projects whose license you have not verified. Follow
  [docs/sop/LICENSE_POLICY.md](docs/sop/LICENSE_POLICY.md). Specification-based
  implementation is the default for Apache Airflow behavior.
- AI-assisted contributions are welcome and must follow [AGENTS.md](AGENTS.md).

## Developer Certificate of Origin

Sign off every commit (`git commit -s`) to certify the
[Developer Certificate of Origin 1.1](https://developercertificate.org/):
that you wrote the change or otherwise have the right to submit it under the
project license.

## Local checks

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --locked
cargo deny check
```

The toolchain is pinned in `rust-toolchain.toml`.

## Review and merge

A maintainer who did not write the change reviews code and evidence. Only a
human maintainer merges, tags or releases.
