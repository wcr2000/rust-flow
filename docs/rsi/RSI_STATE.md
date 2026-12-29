# RSI State
Last updated: 2026-12-30 | Protocol: `docs/sop/RSI_PROTOCOL.md` | Decision: `docs/adr/ADR-040-recursive-self-improvement-loop.md`

## Iteration status
| | |
|---|---|
| Current iteration | RSI-006 — B05 the PostgreSQL migration list must mirror every SQLite version after the baseline and the live PostgreSQL schema must hold the same tables and columns as SQLite (E-006) |
| Last accepted change | RSI-006 — `crates/rustflow-storage/src/pg_schema.rs` gains a missing-PostgreSQL-version guard and a live SQLite-vs-PostgreSQL schema comparison (PR #49); RSI-005 before it (PR #45) |
| Next iteration | RSI-007 — B06: CI duration budget (record median job wall time per workflow) or B07 (spec-to-test traceability); re-rank first |
| Budget | one unit per run, 100 tool iterations per loop run, one release per run |

## System snapshot (measured 2026-12-30 at the RSI-006 branch head; `python3 scripts/rsi_metrics.py`)
- Evaluate command: `python3 scripts/rsi_metrics.py` (add `--json` for a dict, `--out FILE` to save)
- Release: `v0.1.1`, published, 9 assets (v0.1.0 released earlier the same day); RSI-004, RSI-005 and RSI-006 are tooling/test-only and the benchmark harness fix + AF-K diagnostic record (PR #46, PR #47) are docs/scripts only, so no release shipped for them
- Specs: 32 files — 31 implemented, 1 part implemented (`RF-201`), 0 unchecked acceptance boxes
- ADRs: 40 files, highest `ADR-041`
- Provenance: 33 records, 0 pending
- Open: 2 issues (#33 P1 pilot track, #24 RF-113 standing worker), 0 PRs
- Benchmarks: 5 result sets under `benchmarks/results/` (2026-12-19 .. 2026-12-30), none published yet; criterion 3 of `benchmarks/PLAN.md` still unmet
- Local metrics: `rust_loc 60806`, `test_fns 835` (+3 tests in `pg_schema.rs`, +123 `rust_loc` lines)

## Recorded maintainer answers
- 2026-12-29 (recorded 2026-12-30): benchmark numbers MAY be published per `docs/sop/BENCHMARK_PROTOCOL.md` once criterion 3 of `benchmarks/PLAN.md` is met on a dedicated-host round. B01 stays blocked until that round; the round runs on the RFBench WSL2 distro on `desktop-vqjkhuo` and is a main-session job (the loop only prepares scripts and packages results).

## Open questions for the maintainer
- CI metrics (`open_issues`, `open_prs`, `releases_published`) are still API-only; the script does not fetch them (no token in the repo).

## Where things live
- Baseline metrics and how to reproduce them: `RSI_BENCHMARKS.md`
- Ranked candidates: `RSI_BACKLOG.md`
- Experiments, one row each: `RSI_EXPERIMENTS.md`
- Validated lessons: `RSI_MEMORY.md`
- Accepted and rejected iterations: `RSI_CHANGELOG.md`
