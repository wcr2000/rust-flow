# Benchmark results, 2026-12-21, commit `63319a5` — re-run on the fixed harness

Internal, reduced-scope evidence. **Not a published result**: the 2026-12-19 set does not meet
criterion 3 and [PLAN.md](../../../PLAN.md) says no number is published until it does. This folder is
the re-run of the 2026-12-19 sweep on the current `main` after the harness fixes (PR #63 / PR #64,
bugs 4/5/8/9), on the same shared WSL2 host.

Status at this commit: **single-host sweep complete** (79 windows, all pass). The **kind sweep**
(RF-K / AF-K / AF-M) and the **idle / cold-warm runs (B01/B02)** on this commit are running and will
be appended in a follow-up commit; until then the kind part of criterion 1 and criterion 4 are
**not evaluated**.

## What was measured

| | |
|---|---|
| Commit measured | `63319a5e8f6a` (`main` after PR #63 and PR #64), working tree clean (`dirty: false`) |
| `Cargo.lock` sha256 | `c76759786f136fe9f32dde2b07edc1b778665ca380fb4529417859098674d61e` |
| `benchmarks/config/workloads.json` sha256 | `5119c69e82c2f50b1dcb50a27f5764423e4c2d2b813648c62aee18cdf0978ce4` |
| RustFlow image | `rustflow-bench/rustflow:dev` id `3a6d86574122`, built from this commit |
| Airflow image | `rustflow-bench/airflow:3.1.7` id `aba1fa186116` (rebuilt with `bench_seed` DAG); previous image kept as `:3.1.7-20261219` (`1470b3a3e8f2`) |
| Postgres / Redis | `postgres:17` `6525076e7f52` / `redis:7.4` `6b645a37f49b` |
| Host | Same shared WSL2 Ubuntu 24.04 VM (Ryzen 7 5800X, 16 vCPU, 12 GiB `.wslconfig` cap, Docker Engine 29.1.3); 64 GB host. Other host containers ran during this single-host round. |
| Window | 2026-12-20T18:17Z → 19:54Z (2026-12-21 01:17–02:54 ICT) |
| Scope | single-host only: w1 (`d100ms`+`d1s`) 5 repeats × 2 runs; w2 static (`c16`) 5 × 2; w2 mapped (`c16`, Airflow only) 5 × 2; w3 5 × 2; w4 rate 30/min, 1 min, 3 repeats; w5 2 min, 3 repeats; w6 10 runs, 3 repeats (Airflow only) |
| Not run | w1 `d3s`, w2 static `c4`, w4 rate 6, B03–B10; kind workloads and B01/B02 (running, next commit) |
| Commands | seven `run_suite.sh --no-build --profile single-host ...` calls, listed in `single-host/raw/logs/sweep_single.log` (`### RC=0` for all) |

Raw files: `single-host/raw/measured/<workload>/<engine>/repeat-NN/{summary.json,window.json,attempts.csv,effects.jsonl,runs.jsonl,samples.csv,driver.log,summary.log,exit.json}` plus per-engine `results.csv` and `manifest-single-host.json`. Logs: `single-host/raw/logs/sweep_single.log`, `sweep_build.log`.
Packaging: the harness `state/` directories and Airflow `scheduler.log` files (21 MB of task logs) were left on the host; every metric file is included.

## Correctness gate — 79/79 pass

| Workload | Engines | Repeats | Attempts | Effects | Failed attempts (expected by design) |
|---|---|---|---|---|---|
| w1_sequential | RF-S, AF-L, AF-C | 5/5 each | 400 each | 400 each | 0 |
| w2_fanout_static | RF-S, AF-L, AF-C | 5/5 each | 1,020 each | 1,020 each | 0 |
| w2_fanout_mapped | AF-L, AF-C | 5/5 each | 1,020 each | 1,010 each | 0 (producer task excluded, as designed) |
| w3_retry_timeout | RF-S, AF-L, AF-C | 5/5 each | 40 each | 20 each | 10 / 20 / 20 — retry + timeout path, expected |
| w4_short_tasks_load | RF-S, AF-L, AF-C | 3/3 each | 291 each | 291 each | 0 |
| w5_cron_fleet | RF-S, AF-L, AF-C | 3/3 each | 210 / 360 / 420 | same | 0 |
| w6_notify_branches | AF-L, AF-C | 3/3 each | 150 each | 117 each | 6 each (2 per repeat) — fail branch, expected |

`bad_hash = 0`, `successful_attempts_without_effect = 0`, `duplicate_effects = 0`,
`runs_not_finished = 0`, `runs_missing_in_engine = 0` in all 79 windows. w3 run states are `failed`
2 per repeat on all three engines (same behaviour as Airflow; the run ends failed by design).

w5 details (the point bug 4/5 fixed): Airflow books pre-window catch-up runs — 20 per repeat on
`airflow-local` and `airflow-celery`, 0 on RustFlow (`pre_window_runs`); they are counted for
correctness and excluded from latency. Every w5 repeat drained (`window.json` → `drain.drained =
true`, `still_pending = 0`; waited 342–395 ms Airflow / 1,002 ms RustFlow). `runs.jsonl` is empty in
w5 on all engines by design (cron runs are scheduled by the engine, not triggered through the driver).

## Single-host results (pooled `first_user_ms`, nearest-rank percentile over all runs of all repeats)

`n` = runs; peak = median of per-repeat whole-deployment peak MiB [min–max]; CPU-s = median of
per-repeat window CPU-seconds; attempts over all repeats.

| Workload | Engine | Repeats (pass) | first_user p50 / p95 / p99 ms (n) | first_task p50 / p95 ms | peak MiB | CPU-s | attempts |
|---|---|---|---|---|---|---|---|
| w1_sequential | rustflow | 5/5 | **99 / 166 / 212** (20) | 93 / 158 | 15.0 [8.2–15.7] | 0.78 | 400 |
| | airflow-local | 5/5 | 1,183 / 2,700 / 2,891 (20) | 539 / 1,107 | 1,502.8 [1,483.9–1,542.9] | 38.43 | 400 |
| | airflow-celery | 5/5 | 1,055 / 17,129 / 20,893 (20) | 828 / 15,371 | 4,583.6 [4,446.8–4,649.1] | 64.40 | 400 |
| w2_fanout_static | rustflow | 5/5 | **165 / 209 / 209** (10) | 151 / 198 | 22.1 [14.9–22.7] | 1.33 | 1,020 |
| | airflow-local | 5/5 | 1,319 / 2,741 / 2,741 (10) | 1,032 / 1,128 | 1,904.7 [1,895.9–1,909.9] | 94.42 | 1,020 |
| | airflow-celery | 5/5 | 1,342 / 16,985 / 16,985 (10) | 1,122 / 15,004 | 5,307.5 [5,244.0–5,336.3] | 134.19 | 1,020 |
| w2_fanout_mapped | airflow-local | 5/5 | null (mapped; root is a producer) | 696 / 1,086 | 1,915.7 [1,915.2–1,942.0] | 101.37 | 1,020 |
| | airflow-celery | 5/5 | null (mapped) | 1,060 / 15,874 | 5,323.9 [5,318.4–5,336.9] | 138.17 | 1,020 |
| w3_retry_timeout | rustflow | 5/5 | null (deliberate fail first, see below) | 96 / 152 | 4.2 [4.1–4.4] | 0.13 | 40 |
| | airflow-local | 5/5 | null | 523 / 1,258 | 1,077.5 [1,076.0–1,079.2] | 5.56 | 40 |
| | airflow-celery | 5/5 | null | 1,040 / 13,510 | 4,642.5 [4,626.0–4,646.2] | 24.09 | 40 |
| w4_short_tasks_load | rustflow | 3/3 | **122 / 206 / 220** (97) | 111 / 199 | 10.5 [10.5–20.7] | 1.04 | 291 |
| | airflow-local | 3/3 | 910 / 2,150 / 2,856 (97) | 643 / 1,131 | 1,662.6 [1,645.1–1,848.9] | 39.12 | 291 |
| | airflow-celery | 3/3 | 911 / 14,568 / 15,804 (97) | 607 / 12,751 | 5,206.2 [4,979.0–5,654.9] | 70.15 | 291 |
| w5_cron_fleet | rustflow | 3/3 | **197 / 427 / 432** (70) | 172 / 274 | 18.6 [11.2–22.0] | 1.18 | 210 |
| | airflow-local | 3/3 | 877 / 1,575 / 1,585 (60) | 451 / 1,171 | 2,026.2 [2,012.3–2,028.6] | 74.54 | 360 |
| | airflow-celery | 3/3 | 1,133 / 2,896 / 2,909 (80) | 616 / 2,355 | 6,109.4 [6,008.6–6,691.6] | 141.94 | 420 |
| w6_notify_branches | airflow-local | 3/3 | 616 / 2,219 / 2,307 (30) | 403 / 908 | 1,473.4 [1,472.6–1,474.3] | 20.67 | 150 |
| | airflow-celery | 3/3 | 803 / 14,490 / 14,957 (30) | 599 / 12,668 | 4,627.7 [4,601.2–4,630.3] | 40.21 | 150 |

w3 retry/timeout detail (pooled, n=10 each): `retry_gap_ms` p50/p95 — rustflow 5,821/6,421,
airflow-local 5,634/5,766, airflow-celery 5,197/6,002; `timeout_ms` p50/p95 — rustflow 2,022/2,222,
airflow-local 2,239/3,672, airflow-celery 2,298/3,780. Same states on all engines (`failed` 2 per
repeat). `first_user_ms` is null for w3 because the run's root task deliberately fails first.

Pooled `first_user_ms` p50 ratio vs rustflow: w1 11.9× (local) / 10.6× (celery); w2 static 8.0× / 8.2×;
w4 7.5× / 7.5×; w5 4.5× / 5.8×.

## Win criteria (PLAN.md) — single-host part only

| # | Criterion | Verdict here | Evidence |
|---|---|---|---|
| 1 | single host: RF-S not worse than AF-L/AF-C by >20 %; kind part pending | **Single host met; kind not yet run** | RF-S pooled `first_user_ms` p95 is lower than both Airflow engines on every workload all three ran: w1 166 vs 2,700 / 17,129; w2 static 209 vs 2,741 / 16,985; w4 206 vs 2,150 / 14,568; w5 427 vs 1,575 / 2,896 (ms). w6 is Airflow-only by design. |
| 2 | memory/CPU per 1,000 tasks ≥50 % lower than the Airflow setup whose p95 is within 20 % of RF | **Cannot be applied as written** (no Airflow setup is within 20 % of RF's p95) — direct comparison on w4, same 97 runs: | peak MiB med 10.5 vs 1,662.6 (AF-L) / 5,206.2 (AF-C); CPU-s 1.04 vs 39.12 / 70.15. Under 1 % of memory and ≈1.5–2.7 % of CPU. |
| 3 | Every repeat passes the gate; w3 matches Airflow; no lost or duplicated runs | **Met for the single-host set (79/79)** | Table above; all counters zero; w3 states same. Kind set still to come. |
| 4 | RustFlow idle core RSS < 50 MiB, start-to-ready < 1 s | **Pending** on this commit | B01/B02 for all three engines running in the kind/idle follow-up. Earlier evidence: 2026-12-20 `efec0c2` / `17ed61a` (B02 cold 731 ms, warm 908 ms). |

## Deviations from the protocol

1. Same shared WSL2 host as the 2026-12-19 runs (not a dedicated bare-metal Linux host); 12 GiB
   `.wslconfig` cap, 16 vCPU, other host containers were running during this round.
2. Reduced scope as in 2026-12-19: 3–5 repeats (not 5×30 min everywhere), short windows (w4 1 min,
   w5 2 min), only `d100ms`/`d1s` w1 variants, w2 static `c16` only, w4 rate 30 only. Not run: B03–B10.
3. Raw `state/` and Airflow `scheduler.log` not committed (size); see "What was measured".
4. Kind sweep and B01/B02 not in this commit; they are running on the same node and will be added as
   `kind/` and `kind/raw/B01+` / `single-host/raw/B02` in the follow-up commit.

## How this was checked

- Counted 79 `summary.json` files: 79 `correctness.pass = true`; `failed_attempts` sums to 62 and all
  lie in `failures_expected_by_design` windows (w3 50, w6 12); all other failure counters zero.
- Pooled percentiles were recomputed from `attempts.csv` + `effects.jsonl` with the `summarize.py`
  helpers (`load_effects`, `match_effects`, `pct`) on this folder's raw files; per-repeat metric
  n-values add up to the pooled n (e.g. w1 5×4 = 20).
- `sweep_single.log`: all seven `run_suite.sh` calls end `### RC=0`; log ends with `SWEEP_SINGLE_DONE`
  and `results in /opt/rfbench/results/sweep-1221-single`.
