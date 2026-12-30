# RSI State
Last updated: 2026-12-31 | Protocol: `docs/sop/RSI_PROTOCOL.md` | Decision: `docs/adr/ADR-040-recursive-self-improvement-loop.md`

## Iteration status
| | |
|---|---|
| Current iteration | RSI-016 — V01 validation: `benchmarks/scripts/round_overlay.py` accepts a re-run directory in the `run_suite.sh` layout the `RFBench` node writes (`<workload>/<engine>/repeat-NN`) by mapping each such repeat onto the round repeat with the same workload, engine and repeat number; unknown, ambiguous and doubly-claimed repeats refused with nothing written; `overlay.json` gains `sources` (E-016) |
| Last accepted change | RSI-016 — `benchmarks/scripts/round_overlay.py` + 3 bench tooling tests in `RoundOverlayTests` + `benchmarks/README.md`; no `.rs` file touched, no release. RSI-015 before it (the round overlay, PR #58) |
| Next iteration | RSI-017 — re-rank first; the only remaining validation slice is the three `w5_cron_fleet` `airflow-k8s` kind repeats on the `RFBench` node (`desktop-vqjkhuo`, B12) — a main-session job this loop must not start. Then fold the re-run straight from the node's results directory: `python3 benchmarks/scripts/round_overlay.py benchmarks/results/2026-12-21/63319a5 <rerun-dir> <out-dir> --check` (RSI-015/RSI-016) |
| Budget | one unit per run, 100 tool iterations per loop run, one release per run |

## System snapshot (measured 2026-12-30 at the RSI-013 branch head; `python3 scripts/rsi_metrics.py`)
- Evaluate command: `python3 scripts/rsi_metrics.py` (add `--json` for a dict, `--out FILE` to save)
- Release: `v0.1.1`, published, 9 assets (v0.1.0 released earlier the same day); RSI-004, RSI-005, RSI-006 and RSI-007 are tooling/test/docs-only and the benchmark harness fix + AF-K diagnostic record (PR #46, PR #47) are docs/scripts only, so no release shipped for them
- Specs: 32 files — 31 implemented, 1 part implemented (`RF-201`), 0 unchecked acceptance boxes
- ADRs: 40 files, highest `ADR-041`
- Provenance: 33 records, 0 pending
- Open: 2 issues (#33 P1 pilot track, #24 RF-113 standing worker), 0 PRs
- Benchmarks: 5 result sets under `benchmarks/results/` (2026-12-19 .. 2026-12-30), none published yet; criterion 3 of `benchmarks/PLAN.md` still unmet. A re-run of a cell is folded into a copy of the round it replaces with `python3 benchmarks/scripts/round_overlay.py <round> <rerun-dir> <out-dir> [--json|--check]` (RSI-015), and since RSI-016 the re-run directory may be in the `run_suite.sh` layout the node writes (`<workload>/<engine>/repeat-NN`), mapped onto the unique round repeat by workload/engine/repeat: probe on the 2026-12-21 round's 3 kind w5 repeats in that layout -> 3 repeats replaced, `sources` recorded, copy 110 repeats, 2 profiles, coverage complete, `NOT MET` with the same 3 failing repeats, base untouched; `RoundOverlayTests`, 8 tests; `benchmarks/tests` 153 tests, 3 skipped
- Local metrics: `rust_loc 60806`, `test_fns 835` (unchanged by RSI-007 and RSI-013/RSI-014: Python and Markdown only)
- CI duration baseline (RSI-008): `docs/rsi/ci_duration_baseline.json` at `c5c310a`, 8 `<workflow>|<event>` groups, 3 enforced (>= 5 runs): `CI|pull_request` median 212.0 s (n=30), `CI|push` 223.0 s (n=14), `Benchmark tooling|pull_request` 573.5 s (n=12); `CI|pull_request` median 212.0 s at c5c310a; reproduce with `python3 scripts/ci_duration_report.py --input runs.json --check`
- Loop iteration budget (RSI-009): `docs/rsi/loop_iteration_baseline.json` at `7a82476`, 1 job enforced (137 runs): `rustflow-hourly-loop` median 56.0 model round-trips (min 8, max 98, p90 70), cap_hits 0 of 137, 9 runs at >= 100 tool calls; reproduce with `python3 scripts/loop_iteration_report.py --input loop_runs.json --check` (the snapshot is exported from the Hermes session store and never committed)
- Loop prompt size (RSI-010): `docs/rsi/loop_prompt_baseline.json` at `1210ae9` (2026-12-30), 1 job enforced (`rustflow-hourly-loop`, 50 runs 2026-12-25 .. 2026-12-30): latest 89,483 chars (median 60,038.0, min 55,086, max 89,483), latest split rustflow-dev 50,554 / github-pr-workflow 28,887 / loop instructions 10,018; reproduce with `python3 scripts/loop_prompt_report.py --input <cron output dir> --check` (the cron output files are local and never committed)
- Spec-to-test traceability (RSI-007): `specs_cited 31` of 32 (`RF-201` is `part implemented` and exempt), `test_citations 98`, `citations_missing 0`, `names_missing 0`; reproduce with `python3 scripts/spec_test_trace.py --check`
- Airflow cron drain (RSI-011, validation): `benchmarks/scripts/driver.py` `close_cron_window` — an `engine=airflow` cron window snapshots the pending DagRuns at window close, drains them with the DAGs still unpaused (runs created after the window are ignored; `collect.py` drops them by `run_after`) and pauses afterwards; RustFlow keeps pause-before-drain; reproduce with `python3 -m unittest discover -s benchmarks/tests -p test_bench.py` (`CronDrainOrderTests`, 8 tests). Criterion 3 of `benchmarks/PLAN.md` still needs the three kind repeats on the node (B12) RSI-012 scoped the window on the reading side: `summarize.py` `post_window` keeps only the runs due at or before `end_ms` (a drain-first close leaves post-window DagRuns in `attempts.csv` inside `collect.py`'s ±330 s margin) and reports them as `post_window_runs`/`post_window_attempts`; reproduce with `python3 -m unittest discover -s benchmarks/tests -p test_bench.py` (`SummarizePostWindowTests`, 5 tests). Criterion 3 is scored from the round directory since RSI-013: `python3 benchmarks/scripts/criterion3_gate.py <round-dir>` reads every measured repeat's `summary.json` (cells, failing repeats, lost-or-duplicated counters, w3 run-state agreement across engines), `--json` prints the dict and `--check` exits 1 when not met; the committed 2026-12-21 round reads NOT MET with the three kind `w5_cron_fleet`/`airflow-k8s` repeats and 2026-12-19 with one. Since RSI-014 the verdict also requires a complete round — `coverage()` checks both profiles, the six setups of `benchmarks/PLAN.md` and a `w3_retry_timeout` comparison in each profile — so a partial directory (only `single-host`: 79 repeats; only `kind`: 28; without the w3 cell: 64) reads NOT MET with the missing profile/setup/w3 named, where the RSI-013 gate read MET; reproduce with `python3 -m unittest discover -s benchmarks/tests -p test_bench.py` (`Criterion3GateTests`, 10 tests).

## Recorded maintainer answers
- 2026-12-29 (recorded 2026-12-30): benchmark numbers MAY be published per `docs/sop/BENCHMARK_PROTOCOL.md` once criterion 3 of `benchmarks/PLAN.md` is met on a dedicated-host round. B01 stays blocked until that round; the round runs on the RFBench WSL2 distro on `desktop-vqjkhuo` and is a main-session job (the loop only prepares scripts and packages results).

## Open questions for the maintainer
- CI metrics (`open_issues`, `open_prs`, `releases_published`) are still API-only; the script does not fetch them (no token in the repo).
- Loop prompt size: the largest block is the `rustflow-dev` skill (50,554 of 89,483 chars, 56.5%); trimming it means editing the Hermes skill store (not this repo) and would change the prompt every later run is budgeted against — RSI-010 only records and checks the size.

## Where things live
- Baseline metrics and how to reproduce them: `RSI_BENCHMARKS.md`
- Ranked candidates: `RSI_BACKLOG.md`
- Experiments, one row each: `RSI_EXPERIMENTS.md`
- Validated lessons: `RSI_MEMORY.md`
- Accepted and rejected iterations: `RSI_CHANGELOG.md`
