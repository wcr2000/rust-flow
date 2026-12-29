# RSI Experiments
One row per hypothesis, written before the code and completed after the
measurement. Columns: metric is the one from `RSI_BENCHMARKS.md`; result is
`accepted`, `rejected` or `open`. A rejected row keeps its numbers.

| ID | Iteration | Candidate | Hypothesis (measurable) | Baseline | Candidate | Decision | Evidence |
|---|---|---|---|---|---|---|---|
| E-000 | RSI-000 | Adopt RSI protocol and record the baseline | n/a — initialization; no system change claimed | baseline recorded below in `RSI_BENCHMARKS.md` | unchanged | accepted (process only) | `docs/adr/ADR-040-recursive-self-improvement-loop.md` |
| E-001 | RSI-001 | B03 — `scripts/rsi_metrics.py` prints every repository-side RSI metric in one command (taken after B01 was found blocked, see below) | one command reproduces the `RSI_BENCHMARKS.md` baseline table exactly at the bound commit, so Evaluate is one step and cannot drift; all frozen metrics unchanged | 12 hand-run commands per Evaluate (11 metric commands + `git rev-parse --short HEAD`) | 1 command `python3 scripts/rsi_metrics.py`; 12 new unit tests | accepted | output at `4491e00`: `rust_loc 60528`, `test_fns 829`, `test_files 104`, `crates 10`, `specs_total 32`, `specs_part 1`, `specs_open_boxes 0`, `adrs 39`, `provenance_records 33`, `provenance_pending 0`, `benchmark_result_sets 4` — identical to the hand-run baseline; `python3 -m unittest discover -s benchmarks/tests -p test_rsi_metrics.py` → `Ran 12 tests ... OK`; `bench.yml` runs that file on the PR (`benchmarks/**` path filter) |

## B01 evaluation (2026-12-29, RSI-001)
- B01 ("publication-ready benchmark summary") was evaluated first and **left blocked, not
  implemented**: `benchmarks/results/README.md` marks every set internal — criterion 3 of
  `benchmarks/PLAN.md` is not met (reduced repeats on a shared WSL2 host; 2026-12-21 kind
  `airflow-k8s` `w5_cron_fleet` 3 repeats did not drain), and `PLAN.md` says nothing is published
  until it is. Meeting it needs a dedicated-host measurement round (the kind profile takes the
  node's Docker Desktop out, see ADR-039) plus the maintainer's answer to the open question in
  `RSI_STATE.md` — neither fits a loop run. Backlog row B01 is now `blocked`.

## Next experiment (to be filled by RSI-002 before any code)
- Candidate: B02 — remove the wall-clock flake in `crates/rustflow-scheduler/tests/rf104_sensor.rs:547`
  (`gap >= 900 ms` sleep check) by driving the poke gap from the injected clock
- Hypothesis: the test passes/fails deterministically against the injected clock instead of
  host timing, so the `test on PostgreSQL` job stops failing at that line (flaky reruns per 20
  runs, currently intermittent)
- Expected result: accepted if a regression test fails before the change and the PR CI is green
- Rollback: revert the test commit
