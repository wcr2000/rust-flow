# Benchmark results, 2026-12-21, commit `63319a5` — re-run on the fixed harness

Internal, reduced-scope evidence. **Not a published result**: the 2026-12-19 and this 2026-12-21 set do
not meet criterion 3 and [PLAN.md](../../../PLAN.md) says no number is published until it does. This
folder is the re-run of the 2026-12-19 sweep on the current `main` after the harness fixes (PR #63 /
PR #64, bugs 4/5/8/9), on the same shared WSL2 host.

Status at this commit: **the sweep is complete** — single-host 79 windows (all pass), kind 31 windows
(28 pass; the three `w5_cron_fleet` `airflow-k8s` repeats failed to drain), and the idle / cold-warm
runs B01/B02 for all three engines on both profiles (12/12 summaries pass).

## What was measured

| | |
|---|---|
| Commit measured | `63319a5e8f6a` (`main` after PR #63 and PR #64), working tree clean (`dirty: false`) |
| `Cargo.lock` sha256 | `c76759786f136fe9f32dde2b07edc1b778665ca380fb4529417859098674d61e` |
| `benchmarks/config/workloads.json` sha256 | `5119c69e82c2f50b1dcb50a27f5764423e4c2d2b813648c62aee18cdf0978ce4` |
| RustFlow image | `rustflow-bench/rustflow:dev` id `3a6d86574122`, built from this commit |
| Airflow image | `rustflow-bench/airflow:3.1.7` id `aba1fa186116` (rebuilt with `bench_seed` DAG); previous image kept as `:3.1.7-20261219` (`1470b3a3e8f2`) |
| Postgres / Redis | `postgres:17` `6525076e7f52` / `redis:7.4` `6b645a37f49b` |
| Host | Same shared WSL2 Ubuntu 24.04 VM (Ryzen 7 5800X, 16 vCPU, Docker Engine 29.1.3); 64 GB host. Single-host ran under the 12 GiB `.wslconfig` cap; the kind sweep raised the cap to 24 GiB (kind worker pods request 1 GiB each) and restored it to 12 GiB afterwards. Other host containers ran during the single-host round; they were stopped for the kind sweep and restored (17 containers). |
| Window | single-host sweep 2026-12-20T18:17Z → 19:54Z (2026-12-21 01:17–02:54 ICT); kind sweep 2026-12-21T05:01Z → 10:19Z (12:01–17:19 ICT); idle / B01+B02 2026-12-21T10:32Z → 12:06Z (17:32–19:06 ICT) |
| Scope, single host | w1 (`d100ms`+`d1s`) 5 repeats × 2 runs; w2 static (`c16`) 5 × 2; w2 mapped (`c16`, Airflow only) 5 × 2; w3 5 × 2; w4 rate 30/min, 1 min, 3 repeats; w5 2 min, 3 repeats; w6 10 runs, 3 repeats (Airflow only) |
| Scope, kind | RF-K / AF-K / AF-M: w1 1 repeat × 2 runs, w2 static (`c16`) 1 × 2, w2 mapped (Airflow only) 1 × 2, w3 1 × 2, w4 rate 30/min, 1 min, 3 repeats, w5 2 min, 3 repeats, w6 10 runs, 1 repeat (Airflow only) |
| Idle / start | B01 600 s idle (single host 1 s samples; kind 15 s `kubectl top` samples), B02 10 cold + 10 warm on single host and 3 cold + 3 warm on kind, each of the three engines of that profile |
| Not run | w1 `d3s`, w2 static `c4`, w4 rate 6, B03–B10 |
| Commands | seven `run_suite.sh --no-build --profile single-host ...` calls, listed in `single-host/raw/logs/sweep_single.log` (`### RC=0` for all); the kind sweep ran in the same scheduled-task runner after it (no log file was kept — its progress is evidenced by the results tree) |

Raw files: `single-host/raw/measured/<workload>/<engine>/repeat-NN/{summary.json,window.json,attempts.csv,effects.jsonl,runs.jsonl,samples.csv,driver.log,summary.log,exit.json}`
plus per-engine `results.csv` and `manifest-single-host.json`; `kind/raw/measured/...` has the same
layout (with `manifest-kind.json`); `single-host/raw/B01|B02/<engine>/` and `kind/raw/B01|B02/<engine>/`
hold `samples.csv`, `cold.csv`, `warm.csv`, `summary.json`. Logs: `single-host/raw/logs/sweep_single.log`,
`sweep_build.log`.
Packaging: the harness `state/` directories (9 on kind) and Airflow `scheduler.log` files (21 MB of task
logs) were left on the host; every metric file is included.

## Correctness gate — single host 79/79 pass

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

## Correctness gate — kind 28/31 pass

| Workload | Engines | Repeats (pass) | Attempts | Run states | Failed attempts |
|---|---|---|---|---|---|
| w1_sequential | RF-K, AF-K, AF-M | 1/1 each | 20 each | succeeded / success / success | 0 |
| w2_fanout_static | RF-K, AF-K, AF-M | 1/1 each | 102 each | succeeded / success / success | 0 |
| w2_fanout_mapped | AF-K, AF-M | 1/1 each | 102 each | success each | 0 (producer excluded) |
| w3_retry_timeout | RF-K, AF-K, AF-M | 1/1 each | 4 each | failed 1 each (by design) | 1 / 2 / 2 — retry + timeout path |
| w4_short_tasks_load | RF-K, AF-K, AF-M | 3/3 each | 291 each | succeeded 97 / success 97 / success 97 | 0 |
| w5_cron_fleet | RF-K, AF-M | 3/3 each | 180 / 360 | succeeded 60 / success 120 | 0 |
| w5_cron_fleet | AF-K | **0/3** | 210 | success 7, running 113 (38 / 35 / 40 per repeat) | 0 |
| w6_notify_branches | AF-K, AF-M | 1/1 each | 50 each | success 9, failed 1 each | 2 each (fail branch, expected) |

`bad_hash = 0`, `successful_attempts_without_effect = 0`, `duplicate_effects = 0`,
`runs_not_finished = 0`, `runs_missing_in_engine = 0` in all 31 kind windows. RF-K marks w2 mapped and
w6 `not_supported` (`na.txt` in each repeat, as designed).

The three failures are the `w5_cron_fleet` `airflow-k8s` repeats: at collection the driver judged
the window **not drained** (`window.json` → `drain.drained = false`, `still_pending` 38 / 35 / 40,
after waiting ≈3,600 s each; `waited_ms` 3,600,761 / 3,602,086 / 3,600,394). With one pod per task a
3-task chain on the kind `airflow-k8s` setup takes longer than the drain wait; the same shape as the
2026-12-19 bug 5, still open on kind for AF-K. No bad hash, no duplicate effect and no lost run is
recorded — the repeats simply did not finish inside the collection window, and they count as failed.
AF-K also booked 20 pre-window catch-up runs per repeat (60 total), counted for correctness and left
out of latency.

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

## Kind results (pooled `first_user_ms`, nearest-rank percentile over all runs of all repeats)

Same columns as the single-host table. Kind resources come from `kubectl top pods` (15 s samples) and
are null where no sample was taken for a short window (w1, w2 static, w3 on RF-K, as in the
2026-12-19 kind run — a real missing sample, not an estimate).

| Workload | Engine | Repeats (pass) | first_user p50 / p95 / p99 ms (n) | first_task p50 / p95 ms | peak MiB | CPU-s | attempts |
|---|---|---|---|---|---|---|---|
| w1_sequential | rustflow-k8s | 1/1 | **108 / 108 / 108** (1) | 99 / 99 | null | null | 20 |
| | airflow-k8s | 1/1 | 14,316 / 14,316 / 14,316 (1) | 12,351 / 12,351 | 1,337.0 | 73.01 | 20 |
| | airflow-multi | 1/1 | 2,760 / 2,760 / 2,760 (1) | 955 / 955 | 1,266.0 | 7.05 | 20 |
| w2_fanout_static | rustflow-k8s | 1/1 | **117 / 117 / 117** (1) | 100 / 100 | null | null | 102 |
| | airflow-k8s | 1/1 | 17,380 / 17,380 / 17,380 (1) | 14,970 / 14,970 | 3,742.0 | 1,712.77 | 102 |
| | airflow-multi | 1/1 | 2,009 / 2,009 / 2,009 (1) | 286 / 286 | 2,075.0 | 21.06 | 102 |
| w2_fanout_mapped | airflow-k8s | 1/1 | null (mapped; root is a producer) | 11,951 / 11,951 | 3,365.0 | 1,360.65 | 102 |
| | airflow-multi | 1/1 | null (mapped) | 534 / 534 | 1,268.0 | 8.70 | 102 |
| w3_retry_timeout | rustflow-k8s | 1/1 | null (deliberate fail first) | 149 / 149 | null | null | 4 |
| | airflow-k8s | 1/1 | null | 12,785 / 12,785 | 1,103.0 | 11.91 | 4 |
| | airflow-multi | 1/1 | null | 587 / 587 | 1,286.0 | 0.00 | 4 |
| w4_short_tasks_load | rustflow-k8s | 3/3 | **124 / 206 / 217** (97) | 117 / 196 | 7.0 [7.0–10.0] | 0.50 [0.44–0.76] | 291 |
| | airflow-k8s | 3/3 | 42,239 / 70,239 / 95,244 (97) | 38,113 / 66,539 | 4,584.0 [3,394.0–4,622.0] | 1,912.85 [710.17–2,595.91] | 291 |
| | airflow-multi | 3/3 | 866 / 2,214 / 2,921 (97) | 587 / 1,139 | 2,026.0 [1,871.0–2,309.0] | 39.29 [32.07–49.26] | 291 |
| w5_cron_fleet | rustflow-k8s | 3/3 | **156 / 245 / 248** (60) | 115 / 211 | 6.0 [3.0–7.0] | 1.44 [1.05–1.47] | 180 |
| | airflow-k8s | 0/3 (did not drain) | 66,555 / 78,950 / 85,251 (60) — invalid, see criterion 3 | 62,559 / 78,098 | 3,972.0 [3,958.0–4,080.0] | 2,980.81 [2,834.19–3,004.20] | 210 |
| | airflow-multi | 3/3 | 1,385 / 1,916 / 1,919 (60) | 950 / 1,116 | 2,237.0 [2,218.0–2,505.0] | 101.99 [94.50–106.50] | 360 |
| w6_notify_branches | airflow-k8s | 1/1 | 12,332 / 13,819 / 13,819 (10) | 11,833 / 12,752 | 1,404.0 | 154.62 | 50 |
| | airflow-multi | 1/1 | 579 / 2,785 / 2,785 (10) | 365 / 1,046 | 1,814.0 | 31.26 | 50 |

w3 retry/timeout detail (n=1 each): `retry_gap_ms` p50 — rustflow-k8s 6,037, airflow-k8s 17,160,
airflow-multi 5,513; `timeout_ms` p50 — 2,221 / 3,969 / 3,677. RF-K marks w2 mapped and w6
`not_supported`.

## Idle and cold/warm start (B01/B02)

B01 samples 600 s of idle: single host every 1 s from the container cgroup and the sum of the core
processes' `VmRSS`; kind every 15 s from `kubectl top pods` (metrics-server). `core` is the sum of the
core processes' RSS (for Airflow that is every Python process, so shared pages count more than once);
`total` is the summed container memory (single host) or summed pod working set (kind).

| Profile | Engine | Samples | core RSS p50 [min–max] MiB | total mem p50 [min–max] MiB | health |
|---|---|---|---|---|---|
| single host | rustflow | 600 × 1 s | **6.19 [6.19–6.19]** | 9.30 [9.04–9.77] | 10/10 |
| | airflow-local | 600 × 1 s | 5,127.33 [5,120.79–5,288.59] | 1,015.79 [948.07–1,056.26] | 10/10 |
| | airflow-celery | 600 × 1 s | 8,588.50 [8,582.39–8,898.20] | 4,567.71 [4,559.27–4,608.73] | 10/10 |
| kind | rustflow-k8s | 40 × 15 s | 1.00 — unusable (see below) | 1.00 — unusable | 9/9 |
| | airflow-k8s | 40 × 15 s | 1,003.00 [925.00–1,069.00] | 1,054.00 [975.00–1,120.00] | 9/9 |
| | airflow-multi | 40 × 15 s | 1,224.00 [1,221.00–1,432.00] | 1,275.00 [1,271.00–1,483.00] | 9/9 |

The RF-K kind B01 reading (1.00 MiB, every sample) is the 15 s `kubectl top` working-set sampler
rounding to 1 MiB — far below the single-host cgroup measurement and not usable evidence; criterion 4
idle memory rests on the single-host 1 s measurement. `startup_ms` in the B01 summary is the launch
call to healthy (single host rustflow 845.35 ms, airflow-local 26,897.85 ms, airflow-celery
24,054.45 ms; kind rustflow-k8s 5,506.22 ms, airflow-k8s 107,516.79 ms, airflow-multi 202,964.78 ms).

B02 records launch → validated-ready. Cold starts clean volumes (Airflow on kind: a fresh Helm
install); warm restarts the same deployment and requires the seeded `b02-seed` run to survive
(`state_before == state_after`, gate `warm_state_seeded`). Single-host warm rows split into `stop_ms`
(`docker events` die time, includes compose CLI overhead) and `start_to_ready_ms`; kind warm rows
have no split (a rolling update overlaps old and new pods) and include the `kubectl port-forward`
setup.

| Profile | Engine | Cold ok | Cold p50 (min–max) ms | Warm ok | Warm p50 (min–max) ms | Warm stop p50 | Warm start-to-ready p50 |
|---|---|---|---|---|---|---|---|
| single host | rustflow | 10/10 | **708.54** (683.49–737.64) | 10/10 | **938.89** (829.83–1,013.32) | 639.86 | 296.58 |
| | airflow-local | 10/10 | 23,527.42 (23,048.57–26,347.80) | 10/10 | 9,279.87 (9,065.93–10,784.09) | null | null |
| | airflow-celery | 10/10 | 24,115.25 (23,816.33–27,739.70) | 10/10 | 9,612.22 (9,209.88–11,194.43) | null | null |
| kind | rustflow-k8s | 3/3 | 4,483.04 (4,478.06–6,125.37) | 3/3 | 1,915.07 (1,795.54–1,917.71) | null | null |
| | airflow-k8s | 3/3 | 76,554.46 (75,550.61–76,624.62) | 3/3 | 51,559.69 (51,545.94–51,594.15) | null | null |
| | airflow-multi | 3/3 | 76,565.68 (76,427.99–77,703.96) | 3/3 | 46,276.86 (45,885.93–46,334.65) | null | null |

Every B01/B02 summary passes its correctness gate (12/12: 6 B01 + 6 B02), and the seeded run was
retained across every warm restart on all engines and both profiles.

## Win criteria (PLAN.md)

| # | Criterion | Verdict here | Evidence |
|---|---|---|---|
| 1 | kind: RF-K `first_user_ms` p95 for w4 and w5 ≤ 1/5 of AF-K and ≤ AF-M + 20 %; single host: RF-S not worse than AF-L/AF-C by >20 % | **Single host met; kind met on the numbers, with AF-K w5 invalid (criterion 3)** | Single host: RF-S pooled `first_user_ms` p95 is lower than both Airflow engines on every workload all three ran: w1 166 vs 2,700 / 17,129; w2 static 209 vs 2,741 / 16,985; w4 206 vs 2,150 / 14,568; w5 427 vs 1,575 / 2,896 (ms); w6 is Airflow-only by design. Kind w4: RF-K p95 **206** vs AF-K **70,239** (1/341) and AF-M **2,214** (RF-K 10.8× lower); p50 124 vs 42,239 and 866. Kind w5: RF-K p95 **245** vs AF-M **1,916** (7.8× lower) and AF-K 78,950 (1/322) — the AF-K w5 rows did not drain and are not a valid comparison. |
| 2 | memory/CPU per 1,000 tasks ≥50 % lower than the Airflow setup whose p95 is within 20 % of RF | **Cannot be applied as written** (no Airflow setup is within 20 % of RF's p95) — direct comparison on w4, same 97 runs: | single host: peak MiB med 10.5 vs 1,662.6 (AF-L) / 5,206.2 (AF-C); CPU-s 1.04 vs 39.12 / 70.15. Kind: RF-K peak 7.0 MiB vs AF-K 4,584 / AF-M 2,026; CPU-s 0.50 [0.44–0.76] vs 1,912.85 / 39.29. Single host: under 1 % of memory, 1.5–2.7 % of CPU. Kind: peak 0.35 % of AF-M's memory and 1.3 % of its CPU, 0.15 % / 0.03 % of AF-K's. |
| 3 | Every repeat passes the gate; w3 matches Airflow; no lost or duplicated runs | **Not met** | Single host 79/79 pass. Kind 28/31: the three `w5_cron_fleet` `airflow-k8s` repeats did not drain (38 / 35 / 40 runs still `running` at collection after ≈3,600 s; `drain.drained = false`). No bad hash, no duplicate effect, no lost or missing run — the repeats did not finish in the collection window and count as failed. Per PLAN, no performance number is published until this is fixed. |
| 4 | RustFlow idle core RSS < 50 MiB, start-to-ready < 1 s | **Met (single-host evidence)** | B01 single host (600 × 1 s samples): core RSS p50 **6.19 MiB**, whole deployment 9.30 MiB. B02 single host: cold p50 **708.54 ms**, warm p50 **938.89 ms** (stop 639.86 ms + start-to-ready 296.58 ms) — both under 1 s. Kind: RF-K cold 4,483 ms, warm 1,915 ms (port-forward included); RF-K kind idle memory from `kubectl top` (1.00 MiB) is not usable. |

## Deviations from the protocol

1. Same shared WSL2 host as the 2026-12-19 runs (not a dedicated bare-metal Linux host); single-host
   ran under the 12 GiB `.wslconfig` cap with other host containers running, the kind sweep under the
   24 GiB cap (restored to 12 GiB afterwards; the 17 host containers stopped for it were restored).
2. Reduced scope as in 2026-12-19: 3–5 repeats (not 5×30 min everywhere), short windows (w4 1 min,
   w5 2 min), only `d100ms`/`d1s` w1 variants, w2 static `c16` only, w4 rate 30 only. Not run: B03–B10.
3. Raw `state/` and Airflow `scheduler.log` not committed (size); see "What was measured".
4. Kind repeats were reduced further than single host: 1 repeat per engine for w1, w2, w3 and w6;
   w4 and w5 3 repeats. B02 kind 3 cold + 3 warm (vs 10 + 10 single host); B01 kind sampled every
   15 s (40 samples) vs 1 s (600) on single host.
5. Kind resource samples (`kubectl top`, 15 s) are null for the short RF-K windows (w1, w2 static, w3)
   and the RF-K B01 idle memory reading is unusable (1 MiB rounding); kind B02 warm rows have no
   stop/start split and include the `kubectl port-forward` setup.
6. No kind sweep log was kept (`run_remaining.log` is 0 bytes); the kind sweep is evidenced by the
   results tree (31 windows matching the block plan of 3+3+2+3+9+9+2) and `manifest-kind.json`.

## How this was checked

- Counted 79 single-host `summary.json` files: 79 `correctness.pass = true`; `failed_attempts` sums
  to 62 and all lie in `failures_expected_by_design` windows (w3 50, w6 12); all other failure
  counters zero.
- Counted 31 kind `summary.json` files: 28 pass; the 3 failures are the AF-K w5 repeats described
  above; the other 28 have all failure counters zero. Counted 12 idle `summary.json` files (B01 + B02,
  3 engines × 2 profiles): all pass, seeded run retained on every warm row.
- Pooled percentiles and the kind first-user/first-task/retry/timeout numbers were recomputed from
  `attempts.csv` + `effects.jsonl` with the `summarize.py` helpers (`load_effects`, `match_effects`,
  `pct`, `before_window`) on this folder's raw files; per-repeat metric n-values add up to the pooled
  n (e.g. w1 5×4 = 20; kind w4 3×1 run of 4 root pipelines = 97 after w4 fanout).
- Idle / B02 numbers are the `summary.json` of each engine directory (no recomputation needed).
- `sweep_single.log`: all seven `run_suite.sh` calls end `### RC=0`; log ends with `SWEEP_SINGLE_DONE`
  and `results in /opt/rfbench/results/sweep-1221-single`.
- `manifest-kind.json` records the kind profile collected at 2026-12-21T10:02:52Z with `mem_total`
  24,608,956 kB (the 24 GiB cap).
