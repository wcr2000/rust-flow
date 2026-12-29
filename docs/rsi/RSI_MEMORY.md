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
- **Reproduce an `RSI_BENCHMARKS.md` recipe verbatim before scripting it.**
  `grep -l '^Status: part implemented'` is a prefix match (`RF-201` has a
  trailing description), and `ls`/`grep` recipes count untracked files on disk
  while `git ls-files` ones count only tracked files — a script that answers
  differently from the hand command is a silent baseline drift. Evidence:
  RSI-001, `scripts/rsi_metrics.py` vs the baseline table at `4491e00`.
- **A publication claim is a protocol gate, not a summary task.** All four
  `benchmarks/results/` sets are marked internal and criterion 3 of
  `benchmarks/PLAN.md` is unmet (reduced repeats, shared host, 3 kind w5
  repeats did not drain), so no benchmark number can be published from the
  existing data; it needs a dedicated-host rerun and the maintainer's answer.
  Evidence: `benchmarks/results/README.md`; B01 evaluation in
  `RSI_EXPERIMENTS.md`.
- **A freshly written executable can fail `exec` with `ETXTBSY` while any process holds
  it open for writing.** The `command` secret helper is spawned right after a script is
  written while sibling tests fork children that inherit the write fd, so `Command::new`
  can return `Text file busy (os error 26)` and fail the attempt before start. Retry
  `ErrorKind::ExecutableFileBusy` for a bounded time (25 × 10 ms) instead. Evidence:
  RSI-002, `spawn_helper` in `crates/rustflow-scheduler/src/secrets.rs`, regression test
  `a_secret_helper_open_for_writing_is_retried_until_it_starts`, 2 CI failures on
  2026-12-29 (PR #40 and `main`).
- **A red `test on PostgreSQL` is not always the `rf104_sensor.rs:547` flake.**
  Read the job log for the failing test name: on PR #40 (Python-only change)
  `rf116_secrets.rs:381` failed with `the secret helper could not be started:
  Text file busy (os error 26)` and the rerun passed — an `ETXTBSY` spawn race,
  tracked as backlog B09. Evidence: job log of check-run 162257579459.
