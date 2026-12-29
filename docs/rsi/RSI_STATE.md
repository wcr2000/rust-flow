# RSI State
Last updated: 2026-12-30 | Protocol: `docs/sop/RSI_PROTOCOL.md` | Decision: `docs/adr/ADR-040-recursive-self-improvement-loop.md`

## Iteration status
| | |
|---|---|
| Current iteration | RSI-008 — B06 CI duration budget: `scripts/ci_duration_report.py` computes the median wall time per workflow+event from an Actions runs snapshot, a committed baseline records it, and `--check` fails on a >20% median regression of an enforced group (E-008) |
| Last accepted change | RSI-008 — `scripts/ci_duration_report.py` + `docs/rsi/ci_duration_baseline.json` (8 groups, 3 enforced) + 12 unit tests (PR #51, six checks green on `efaa34e`); RSI-007 before it (PR #50) |
| Next iteration | RSI-009 — B08 loop iteration efficiency (re-rank first); B01 stays blocked |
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
- CI duration baseline (RSI-008): `docs/rsi/ci_duration_baseline.json` at `c5c310a`, 8 `<workflow>|<event>` groups, 3 enforced (>= 5 runs): `CI|pull_request` median 212.0 s (n=30), `CI|push` 223.0 s (n=14), `Benchmark tooling|pull_request` 573.5 s (n=12); `CI|pull_request` median 212.0 s at c5c310a; reproduce with `python3 scripts/ci_duration_report.py --input runs.json --check`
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
