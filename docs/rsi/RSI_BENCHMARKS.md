# RSI Benchmarks and Baseline Metrics
Baseline bound to commit `ff1a820` (main, 2026-12-29). Metric definitions are
fixed: changing one is a protocol change (ADR + maintainer approval), not an
iteration. Never cherry-pick a run or quote a number that was not produced by
the command below on the recorded commit.

## Baseline (commit `ff1a820`)
| Metric | Value | Meaning |
|---|---|---|
| `rust_loc` | 60528 | lines in tracked `*.rs` files (`wc -l`) |
| `test_fns` | 829 | lines matching `#[test]` / `#[tokio::test]` in tracked `*.rs` |
| `test_files` | 104 | tracked files under `crates/*/tests/*.rs` |
| `crates` | 10 | `crates/rustflow-*` packages |
| `specs_total` | 32 | `specs/RF-*.md` |
| `specs_part` | 1 | spec files whose `Status:` is `part implemented` (currently `RF-201`) |
| `specs_open_boxes` | 0 | unchecked `- [ ]` acceptance boxes across `specs/*.md` |
| `adrs` | 38 | `docs/adr/ADR-*.md` before this iteration (39 after ADR-040) |
| `provenance_records` | 33 | `legal/provenance/*.yaml` |
| `provenance_pending` | 0 | records matching `status: pending` |
| `open_issues` | 2 | GitHub issues open at the baseline (#33, #24) |
| `open_prs` | 0 | GitHub PRs open at the baseline |
| `releases_published` | 1 | `v0.1.0`, 9 assets |
| `benchmark_result_sets` | 4 | `benchmarks/results/<DATE>/<COMMIT>/` directories |
| `benchmarks_published_sets` | 0 | published summaries under `BENCHMARK_PROTOCOL.md` |

## Reproduce (run from the repository root, bound commit checked out)
Whole local block in one command (RSI-001): `python3 scripts/rsi_metrics.py`
(`--json` for a dict, `--out FILE` to save); its output must equal the table above at `4491e00`.
The hand commands it mirrors:
```sh
git rev-parse --short HEAD
git ls-files '*.rs' | xargs wc -l | tail -1                                   # rust_loc
git ls-files '*.rs' | xargs grep -c '#\[\(tokio::\)\?test' | awk -F: '{s+=$2} END{print s}'   # test_fns
git ls-files 'crates/*/tests/*.rs' | wc -l                                    # test_files
ls -d crates/rustflow-* | wc -l                                               # crates
ls specs/RF-*.md | wc -l                                                      # specs_total
grep -l '^Status: part implemented' specs/*.md | wc -l                        # specs_part
grep -rn '^\s*- \[ \]' specs/*.md | wc -l                                     # specs_open_boxes
ls docs/adr/ADR-*.md | wc -l                                                  # adrs
ls legal/provenance/*.yaml | wc -l                                            # provenance_records
grep -l 'status: pending' legal/provenance/*.yaml | wc -l                     # provenance_pending
find benchmarks/results -mindepth 2 -maxdepth 2 -type d | wc -l               # benchmark_result_sets
```
GitHub-side metrics (`open_issues`, `open_prs`, `releases_published`) need the
API: `GET /repos/wcr2000/rust-flow/issues?state=open`,
`GET /pulls?state=open`, `GET /releases`. These are fetched with the
maintainer's token, never committed.

## RSI-002 baseline note (2026-12-29)
`python3 scripts/rsi_metrics.py` on the RSI-002 change (before its merge):

| Metric | Value |
|---|---|
| `rust_loc` | 60583 (+55: the fix and its regression test) |
| `test_fns` | 830 (+1: `a_secret_helper_open_for_writing_is_retried_until_it_starts`) |

Every other frozen metric is unchanged from the baseline table above.

## RSI-003 baseline note (2026-12-29)
`python3 scripts/rsi_metrics.py` on the RSI-003 change (before its merge), baseline at `c37b233`:

| Metric | Value |
|---|---|
| `rust_loc` | 60667 (+84: the bound helper, the checker, two tests and a sample row) |
| `test_fns` | 832 (+2: the capped-deadline sample and the tight-loop rejection) |

Every other frozen metric is unchanged from the baseline table above.

## RSI-004 note (2026-12-29)
`python3 scripts/rsi_metrics.py` on the RSI-004 change (Python-only tooling): every
frozen metric is unchanged from the baseline table above (`rust_loc 60667`,
`test_fns 832`); `benchmarks/tests` runs 63 tests (3 skipped).

## RSI-007 note (2026-12-30)
`python3 scripts/spec_test_trace.py --check` on the RSI-007 change: no `.rs` file is touched, so `python3 scripts/rsi_metrics.py` prints the same frozen metrics as RSI-006 (`rust_loc 60806`, `test_fns 835`, `test_files 104`, `specs_total 32`, `specs_part 1`, `specs_open_boxes 0`, `adrs 40`, `provenance_records 33`, `provenance_pending 0`, `benchmark_result_sets 5`). Traceability (not a frozen metric): `specs_cited` 18 -> 31 of 32, `test_citations` 45 -> 98, `citations_missing 0`, `names_missing 0`; `benchmarks/tests` runs 68 tests (3 skipped).

## RSI-008 note (2026-12-30)

New metric `ci_median_seconds` per `<workflow>|<event>` group (RSI_BACKLOG row B06):
median wall time (`run_started_at` -> `updated_at`) of completed (`success`/`failure`)
workflow runs in a snapshot of the Actions runs API; cancelled/in-flight runs are ignored.
Threshold: `--check` fails when an enforced group's median is **>20%** above its baseline;
a group is enforced only when its baseline was recorded from at least 5 runs.

Baseline `docs/rsi/ci_duration_baseline.json` recorded at `c5c310a` (2026-12-30) from
the 74-run snapshot:

| Group | Runs | Median (s) | Min (s) | Max (s) | Enforced |
|---|---|---|---|---|---|
| `CI\|pull_request` | 30 | 212.0 | 42.0 | 347.0 | yes |
| `CI\|push` | 14 | 223.0 | 131.0 | 246.0 | yes |
| `Benchmark tooling\|pull_request` | 12 | 573.5 | 490.0 | 622.0 | yes |
| `Build binaries\|push` | 2 | 690.5 | 681.0 | 700.0 | no (tag builds) |
| `Build binaries\|pull_request` | 4 | 107.0 | 90.0 | 130.0 | no |
| `Benchmark tooling\|workflow_dispatch` | 1 | 591.0 | 591.0 | 591.0 | no |
| `probe\|pull_request` | 1 | 8.0 | 8.0 | 8.0 | no |
| `probe\|push` | 1 | 12.0 | 12.0 | 12.0 | no |

Reproduce (the snapshot is API output and is never committed; the token comes from the
maintainer's env, never from the repo):

```sh
curl -s -H "Authorization: token $GITHUB_TOKEN" \
  "https://api.github.com/repos/wcr2000/rust-flow/actions/runs?per_page=100" -o runs.json
python3 scripts/ci_duration_report.py --input runs.json                    # medians vs baseline
python3 scripts/ci_duration_report.py --input runs.json --check            # exit 1 on >20% regression
python3 scripts/ci_duration_report.py --input runs.json --record docs/rsi/ci_duration_baseline.json \
  --commit <sha> --date <YYYY-MM-DD>                                        # re-record after a deliberate change
```

Job-level durations are not in the runs API (they need one `/actions/runs/<id>/jobs` call per
run), so the metric is workflow run wall time; a per-job breakdown can be added later without
changing this definition.

## RSI-009 note (2026-12-30)

New metric `loop_iterations_median` per loop job (RSI_BACKLOG row B08): the median number of
model round-trips (`api_call_count`) of the finished runs in a snapshot exported from the loop's
Hermes session store. `tool_call_count` is recorded in the snapshot but not budgeted (one turn can
call several tools, so it is never smaller than the round-trip count). Suppressed, missed and
unfinished runs are ignored. Threshold: `--check` fails when an enforced job's median is **>20%**
above its baseline median, or when the snapshot has more finished runs at the 100-iteration cap
than the baseline recorded.

Baseline `docs/rsi/loop_iteration_baseline.json` recorded at `7a82476` (2026-12-30) from the
137-run snapshot (2026-12-19 .. 2026-12-30):

| Job | Runs | Median | Min | Max | At cap (100) | Enforced |
|---|---|---|---|---|---|---|
| `rustflow-hourly-loop` | 137 | 56.0 | 8 | 98 | 0 | yes |

Reproduce (the snapshot names local sessions and is never committed):

```sh
python3 - <<'PY'
import sqlite3, json, datetime
con = sqlite3.connect("C:/Users/Administrator/AppData/Local/hermes/state.db")
iso = lambda t: datetime.datetime.fromtimestamp(t).strftime("%Y-%m-%dT%H:%M:%S") if t else None
rows = con.execute("select title, started_at, ended_at, end_reason, api_call_count, tool_call_count "
                   "from sessions where source='cron' and title like 'rustflow-hourly-loop%'").fetchall()
runs = [{"job": t.split(" \u00b7 ")[0].strip(), "started_at": iso(s), "ended_at": iso(e),
         "end_reason": r, "iterations": a, "tool_calls": c} for t, s, e, r, a, c in rows]
json.dump({"runs": runs}, open("loop_runs.json", "w", encoding="utf-8"), indent=1)
PY
python3 scripts/loop_iteration_report.py --input loop_runs.json             # medians vs baseline
python3 scripts/loop_iteration_report.py --input loop_runs.json --check     # exit 1 on a budget regression
python3 scripts/loop_iteration_report.py --input loop_runs.json --record docs/rsi/loop_iteration_baseline.json \
  --commit <sha> --date <YYYY-MM-DD>                                        # re-record after a deliberate change
```

The frozen metrics are unchanged by RSI-009 (no `.rs` file is touched): `python3 scripts/rsi_metrics.py`
prints `rust_loc 60806`, `test_fns 835`, `test_files 104`, `specs_total 32`, `specs_part 1`,
`specs_open_boxes 0`, `adrs 40`, `provenance_records 33`, `provenance_pending 0`,
`benchmark_result_sets 5`; `benchmarks/tests` runs 97 tests (3 skipped).

## RSI-010 note (2026-12-30)

New metric `loop_prompt_chars` per loop job (RSI_BACKLOG row B11): the characters the scheduler
loaded as the prompt of the newest cron fire, read from the `**Prompt Characters:**` header of the
cron output markdown files (falling back to the prompt body length when the header is absent). The
prompt is a step function — it grows whenever a skill or the loop instructions change — so the unit
budgets the **latest** run of a job, with median and max recorded for context. The prompt body is
also split into sections (one entry per invoked skill plus the loop instructions) to show where the
characters come from; only the total is budgeted. Threshold: `--check` fails when an enforced job's
latest prompt is **>20%** above the baseline character count.

Baseline `docs/rsi/loop_prompt_baseline.json` recorded at `1210ae9` (2026-12-30) from the 50-file
cron output snapshot (2026-12-25 .. 2026-12-30):

| Job | Runs | Latest | Median | Min | Max | Enforced |
|---|---|---|---|---|---|---|
| `rustflow-hourly-loop` | 50 | 89,483 | 60,038.0 | 55,086 | 89,483 | yes |

Section split of the latest prompt: `skill: rustflow-dev` 50,554 (56.5%), `skill: github-pr-workflow`
28,887 (32.3%), `loop instructions` 10,018 (11.2%). The prompt is re-sent on every model round-trip,
so at the RSI-009 baseline median of 56 iterations one run re-reads about 5.0M prompt characters
before any tool output.

Reproduce (the cron output files carry local session transcripts and are never committed):

```sh
python3 scripts/loop_prompt_report.py --input <hermes>/cron/output/a923e41d7b43          # latest vs baseline + sections
python3 scripts/loop_prompt_report.py --input <hermes>/cron/output/a923e41d7b43 --check  # exit 1 on a >20% growth
python3 scripts/loop_prompt_report.py --input <dir> --record docs/rsi/loop_prompt_baseline.json \
  --commit <sha> --date <YYYY-MM-DD>                                                     # re-record after a deliberate change
```

The frozen metrics are unchanged by RSI-010 (no `.rs` file is touched): `python3 scripts/rsi_metrics.py`
prints `rust_loc 60806`, `test_fns 835`, `test_files 104`, `specs_total 32`, `specs_part 1`,
`specs_open_boxes 0`, `adrs 40`, `provenance_records 33`, `provenance_pending 0`,
`benchmark_result_sets 5`; `benchmarks/tests` runs 122 tests (3 skipped).

## RSI-013 note (2026-12-30)

No frozen metric moved (no `.rs` file is touched); the unit adds the command that scores criterion 3
of `benchmarks/PLAN.md` from the committed round directories:

```sh
python3 benchmarks/scripts/criterion3_gate.py benchmarks/results/2026-12-21/63319a5   # NOT MET, 3 failures of 110 repeats
python3 benchmarks/scripts/criterion3_gate.py benchmarks/results/2026-12-19/fdd5f17e8f71  # NOT MET, 1 failure of 104 repeats
python3 benchmarks/scripts/criterion3_gate.py <round> --json                          # the evaluation as a dict
python3 benchmarks/scripts/criterion3_gate.py <round> --check                         # exit 1 when criterion 3 is not met
```

The frozen metrics are unchanged by RSI-013: `python3 scripts/rsi_metrics.py` prints `rust_loc 60806`,
`test_fns 835`, `test_files 104`, `specs_total 32`, `specs_part 1`, `specs_open_boxes 0`, `adrs 40`,
`provenance_records 33`, `provenance_pending 0`, `benchmark_result_sets 5`; `benchmarks/tests` runs 142
tests (3 skipped, 7 of them `Criterion3GateTests`).

## RSI-015 note (2026-12-30)

No frozen metric moved (no `.rs` file is touched); the unit adds the command that folds a re-run of a cell into a copy of the round it replaces and scores the copy:

```sh
python3 benchmarks/scripts/round_overlay.py benchmarks/results/2026-12-21/63319a5 <rerun-dir> <out-dir>
#   replaced: kind/raw/measured/w5_cron_fleet/airflow-k8s/repeat-00..02; copy 110 repeats, coverage complete
python3 benchmarks/scripts/round_overlay.py <round> <rerun-dir> <out-dir> --json   # manifest + gate result
python3 benchmarks/scripts/round_overlay.py <round> <rerun-dir> <out-dir> --check  # exit 1 when not met
python3 -m unittest discover -s benchmarks/tests -p test_bench.py -k RoundOverlayTests  # 5 tests
```

The frozen metrics are unchanged by RSI-015: `python3 scripts/rsi_metrics.py` prints `rust_loc 60806`, `test_fns 835`, `test_files 104`, `specs_total 32`, `specs_part 1`, `specs_open_boxes 0`, `adrs 40`, `provenance_records 33`, `provenance_pending 0`, `benchmark_result_sets 5`; `benchmarks/tests` runs 150 tests (3 skipped).

## RSI-019 note (2026-12-31)

No frozen metric moved (no `.rs` file is touched); the unit makes the overlaid copy record itself:

```sh
python3 benchmarks/scripts/round_overlay.py benchmarks/results/2026-12-21/63319a5 <rerun-dir> <out-dir>
#   copy's README.md gains a generated ## Re-run overlay section; overlay.json gains criterion_3
python3 -c "import json; print(json.load(open('<out-dir>/overlay.json'))['criterion_3'])"
#   {'met': False, 'reasons': ['3 repeat(s) failed the correctness gate']}   (unchanged copies)
python3 -m unittest discover -s benchmarks/tests -p test_bench.py -k RoundOverlayTests  # 21 tests
```

The copy of the 2026-12-21 round reads `Criterion 3 at overlay time: **NOT MET** — 3 repeat(s)
failed the correctness gate`; the round's original README text above it is byte-identical and the
base round untouched. The frozen metrics are unchanged by RSI-019: `python3 scripts/rsi_metrics.py`
prints `rust_loc 60806`, `test_fns 835`, `test_files 104`, `specs_total 32`, `specs_part 1`,
`specs_open_boxes 0`, `adrs 40`, `provenance_records 33`, `provenance_pending 0`,
`benchmark_result_sets 5`; `benchmarks/tests` runs 172 tests (3 skipped).

## Performance numbers
Engine and kind-profile benchmarks follow `docs/sop/BENCHMARK_PROTOCOL.md`;
raw results stay in `benchmarks/results/` and `benchmarks_publications` counts
only what is actually published. Internal runs are engineering signals, not
marketing numbers.
