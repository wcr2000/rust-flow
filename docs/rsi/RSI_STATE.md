# RSI State
Last updated: 2026-12-29 | Protocol: `docs/sop/RSI_PROTOCOL.md` | Decision: `docs/adr/ADR-040-recursive-self-improvement-loop.md`

## Iteration status
| | |
|---|---|
| Current iteration | RSI-003 — B02 `rf104_sensor.rs` poke-gap check derives its bound from the stored clock instead of a fixed 900 ms wall-clock gap (E-003) |
| Last accepted change | RSI-003 — the end-to-end sensor test asserts `next started >= min(prev ended + interval, first start + timeout)` (the `eligible_at` the scheduler stores) and two pure tests pin the slow-host sample and a tight loop |
| Next iteration | RSI-004 — B04: one script for the release version bump (Cargo.toml + lock, both kustomization newTag files, CHANGELOG, release notes, README/SECURITY rows) |
| Budget | one unit per run, 100 tool iterations per loop run, one release per run |

## System snapshot (measured 2026-12-29 at the RSI-003 branch head; `python3 scripts/rsi_metrics.py`)
- Evaluate command: `python3 scripts/rsi_metrics.py` (add `--json` for a dict, `--out FILE` to save)
- Release: `v0.1.1`, published, 9 assets (v0.1.0 released earlier the same day)
- Specs: 32 files — 31 implemented, 1 part implemented (`RF-201`), 0 unchecked acceptance boxes
- ADRs: 39 files, highest `ADR-040`
- Provenance: 33 records, 0 pending
- Open: 2 issues (#33 P1 pilot track, #24 RF-113 standing worker), 0 PRs
- Benchmarks: 4 result sets under `benchmarks/results/` (2026-12-19 .. 2026-12-21), none published yet
- Local metrics: `rust_loc 60667`, `test_fns 832` (RSI-003; all other frozen metrics unchanged)

## Open questions for the maintainer
- Whether kind-profile benchmark numbers (issue #24) get published under `BENCHMARK_PROTOCOL.md`; the loop only measures until then. B01 is blocked until this is answered and criterion 3 of `benchmarks/PLAN.md` is met by a dedicated-host round.
- CI metrics (`open_issues`, `open_prs`, `releases_published`) are still API-only; the script does not fetch them (no token in the repo).

## Where things live
- Baseline metrics and how to reproduce them: `RSI_BENCHMARKS.md`
- Ranked candidates: `RSI_BACKLOG.md`
- Experiments, one row each: `RSI_EXPERIMENTS.md`
- Validated lessons: `RSI_MEMORY.md`
- Accepted and rejected iterations: `RSI_CHANGELOG.md`
