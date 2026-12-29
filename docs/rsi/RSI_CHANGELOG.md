# RSI Changelog
Accepted and rejected iterations. One section per iteration; rejected
experiments keep their numbers.

## RSI-000 — 2026-12-29 — adopt the RSI protocol (process, docs only)
- Added: `docs/sop/RSI_PROTOCOL.md`, `docs/adr/ADR-040-recursive-self-improvement-loop.md`,
  `docs/rsi/RSI_STATE.md`, `RSI_BACKLOG.md`, `RSI_EXPERIMENTS.md`,
  `RSI_BENCHMARKS.md`, `RSI_MEMORY.md`, `RSI_CHANGELOG.md`; link in
  `docs/sop/MASTER_SOP.md`.
- Metrics: baseline recorded, no system metric claimed to improve.
- Decision: accepted (docs-only unit; gates = CI).
- Rejected experiments: none yet.
- Next: RSI-001 — B01 benchmark publication summary (see `RSI_EXPERIMENTS.md`).

## RSI-001 — 2026-12-29 — B03 metrics script (tooling, docs + Python only)
- Problem: Evaluate was 12 hand-run shell commands whose numbers had to be retyped into
  `RSI_EXPERIMENTS.md`/`RSI_STATE.md` every run (drift risk). B01, the intended first unit, was
  evaluated and left **blocked**: `benchmarks/results/README.md` marks all four sets internal and
  criterion 3 of `benchmarks/PLAN.md` is unmet, so nothing can be published without a
  dedicated-host rerun and the maintainer's answer.
- Change: `scripts/rsi_metrics.py` (stdlib only; text/`--json`/`--out`, `--root`),
  `benchmarks/tests/test_rsi_metrics.py` (12 tests), updates to `RSI_STATE/BACKLOG/EXPERIMENTS/MEMORY/BENCHMARKS`.
- Baseline metric: 12 manual commands per Evaluate; frozen metrics at `4491e00`: `rust_loc 60528`,
  `test_fns 829`, `test_files 104`, `crates 10`, `specs_total 32`, `specs_part 1`, `specs_open_boxes 0`,
  `adrs 39`, `provenance_records 33`, `provenance_pending 0`, `benchmark_result_sets 4`.
- Candidate metric: 1 command (`python3 scripts/rsi_metrics.py`) printing the same 11 values;
  all frozen metrics unchanged.
- Gates: `python3 -m unittest discover -s benchmarks/tests -p test_rsi_metrics.py` → `Ran 12 tests ... OK`;
  the PR CI (fmt, clippy, test, cargo-deny, bench tooling) is the authority on merge.
- Decision: accepted (tooling gain with unit tests; no frozen metric changed).
- Lesson: reproduce each `RSI_BENCHMARKS.md` recipe verbatim in Python — `grep -l '^Status: part implemented'`
  is a prefix match (`RF-201` carries a trailing description), and `ls`-based recipes see untracked
  files while `git ls-files` ones do not.
- Next: RSI-002 — B02 flake removal in `crates/rustflow-scheduler/tests/rf104_sensor.rs:547`.
