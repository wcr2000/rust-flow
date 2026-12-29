# RSI Memory — validated lessons
Reusable facts proven by an iteration or by a real failure in this repo. One
rule per bullet: the rule, then why / evidence. Add only what was verified.

- **A schema change needs both stores in the same PR.** SQLite and PostgreSQL
  migrations are checked for parity by CI; a change lands in one file and the
  other only when CI says so, one round trip at a time. Evidence:
  `docs/sop/` schema checklist; storage migration parity tests.
- **Repo files are CRLF.** `cargo fmt --all` rewrites touched `.rs` files as
  LF and a fresh `write_file` writes LF — convert back to CRLF and check
  `git diff --stat` before committing, or the diff becomes a whole-file
  rewrite. Evidence: `git diff --stat` on any formatted file.
- **Actions failure in under 10 s with no steps is an account block, not a
  code failure.** Read the check-run annotations first; the free org
  allowance ($12/month) repeats on the 1st 00:00 UTC. Do not treat it as a
  test failure or touch billing. Evidence: run annotations on any
  `failure` check with `steps: 0`.
- **A check-run id is the Actions job id.** Fetch its log with `curl -L` (not
  Python `urllib`, which gets 403 after the redirect) and grep `FAILED`,
  `panicked at`, `error[E`, `error:`. Evidence: job log retrieval.
- **A kind-profile benchmark round disables Docker Desktop on the node.**
  Arm the self-restoring scheduled task and the stop → `.wslconfig` → restore
  chain before the first destructive call. Evidence:
  `docs/adr/ADR-039-benchmark-afk-w5-drain.md` and `benchmarks/`.
- **A release is published only after its artifact checksums verify.** Build
  the release as a draft, upload all assets, confirm 9 uploaded, then flip
  `draft: false`; read it back. A half-uploaded published release is worse
  than a draft. Evidence: `docs/releases/v0.1.0.md`, release `v0.1.0`.
- **When the spec queue is empty, work comes from PRD rows and the RSI
  backlog — never from inventing unchecked boxes.** `specs_open_boxes` = 0
  since 2026-12-26; the gap is filled by `RSI_BACKLOG.md` and maintainer
  scope decisions. Evidence: `RSI_BENCHMARKS.md` baseline.
- **Measure a start/stop phase where it happens.** Host-side timing through a
  wrapper CLI carries ~130 ms startup / ~350 ms daemon teardown and will
  credit or discredit a fix wrongly; time inside the container and repeat.
  Evidence: `benchmarks/` protocol notes.
