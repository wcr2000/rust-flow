# RSI State
Last updated: 2026-12-30 | Protocol: `docs/sop/RSI_PROTOCOL.md` | Decision: `docs/adr/ADR-040-recursive-self-improvement-loop.md`

## Iteration status
| | |
|---|---|
| Current iteration | RSI-007 — B07 spec-to-test traceability: every `specs/RF-*.md` cites a test that exists and `--check` fails when an `implemented` spec cites none (E-007) |
| Last accepted change | RSI-007 — `scripts/spec_test_trace.py` checks spec-to-test citations and 13 implemented specs gained a `## Tests` section naming their existing test files (PR #50); RSI-006 before it (PR #49) |
| Next iteration | RSI-008 — B06 CI duration budget (record median job wall time per workflow) or B08 loop iteration efficiency; re-rank first |
| Budget | one unit per run, 100 tool iterations per loop run, one release per run |

## System snapshot (measured 2026-12-30 at the RSI-007 branch head; `python3 scripts/rsi_metrics.py`)
- Evaluate command: `python3 scripts/rsi_metrics.py` (add `--json` for a dict, `--out FILE` to save)
- Release: `v0.1.1`, published, 9 assets (v0.1.0 released earlier the same day); RSI-004, RSI-005, RSI-006 and RSI-007 are tooling/test/docs-only and the benchmark harness fix + AF-K diagnostic record (PR #46, PR #47) are docs/scripts only, so no release shipped for them
- Specs: 32 files — 31 implemented, 1 part implemented (`RF-201`), 0 unchecked acceptance boxes
- ADRs: 40 files, highest `ADR-041`
- Provenance: 33 records, 0 pending
- Open: 2 issues (#33 P1 pilot track, #24 RF-113 standing worker), 0 PRs
- Benchmarks: 5 result sets under `benchmarks/results/` (2026-12-19 .. 2026-12-30), none published yet; criterion 3 of `benchmarks/PLAN.md` still unmet
- Local metrics: `rust_loc 60806`, `test_fns 835` (unchanged by RSI-007: Python and Markdown only)
- Spec-to-test traceability (RSI-007): `specs_cited 31` of 32 (`RF-201` is `part implemented` and exempt), `test_citations 98`, `citations_missing 0`, `names_missing 0`; reproduce with `python3 scripts/spec_test_trace.py --check`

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
