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

## Performance numbers
Engine and kind-profile benchmarks follow `docs/sop/BENCHMARK_PROTOCOL.md`;
raw results stay in `benchmarks/results/` and `benchmarks_publications` counts
only what is actually published. Internal runs are engineering signals, not
marketing numbers.
