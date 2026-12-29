# RSI State
Last updated: 2026-12-29 | Protocol: `docs/sop/RSI_PROTOCOL.md` | Decision: `docs/adr/ADR-040-recursive-self-improvement-loop.md`

## Iteration status
| | |
|---|---|
| Current iteration | RSI-004 — B04 `scripts/release_bump.py` prepares a release bump from one command and `--check` re-asserts the release invariants locally (E-004) |
| Last accepted change | RSI-004 — `scripts/release_bump.py` (bump + `--check`) and `benchmarks/tests/test_release_bump.py` (16 tests); `--check` accepts the merged 0.1.1 tree `10/10` |
| Next iteration | RSI-005 — B10: the 4 s wall-clock bound in `crates/rustflow-cli/tests/rf007_cli_signals.rs:99` |
| Budget | one unit per run, 100 tool iterations per loop run, one release per run |

## System snapshot (measured 2026-12-29 at the RSI-004 branch head; `python3 scripts/rsi_metrics.py`)
- Evaluate command: `python3 scripts/rsi_metrics.py` (add `--json` for a dict, `--out FILE` to save)
- Release: `v0.1.1`, published, 9 assets (v0.1.0 released earlier the same day); RSI-004 is tooling-only, no release shipped
- Specs: 32 files — 31 implemented, 1 part implemented (`RF-201`), 0 unchecked acceptance boxes
- ADRs: 39 files, highest `ADR-040`
- Provenance: 33 records, 0 pending
- Open: 2 issues (#33 P1 pilot track, #24 RF-113 standing worker), 0 PRs
- Benchmarks: 4 result sets under `benchmarks/results/` (2026-12-19 .. 2026-12-21), none published yet
- Local metrics: `rust_loc 60667`, `test_fns 832` (unchanged by RSI-004; Python-only change; `benchmarks/tests` now runs 63 tests, 3 skipped)

## Open questions for the maintainer
- Whether kind-profile benchmark numbers (issue #24) get published under `BENCHMARK_PROTOCOL.md`; the loop only measures until then. B01 is blocked until this is answered and criterion 3 of `benchmarks/PLAN.md` is met by a dedicated-host round.
- CI metrics (`open_issues`, `open_prs`, `releases_published`) are still API-only; the script does not fetch them (no token in the repo).

## Where things live
- Baseline metrics and how to reproduce them: `RSI_BENCHMARKS.md`
- Ranked candidates: `RSI_BACKLOG.md`
- Experiments, one row each: `RSI_EXPERIMENTS.md`
- Validated lessons: `RSI_MEMORY.md`
- Accepted and rejected iterations: `RSI_CHANGELOG.md`
