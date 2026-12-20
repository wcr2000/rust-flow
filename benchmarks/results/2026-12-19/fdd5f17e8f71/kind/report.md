# RustFlow benchmark — kind profiles report (2026-12-19)

Internal, unpublished evidence. Hostnames, IPs, usernames and account IDs omitted.
All raw data is under `raw/`; all fixes used are in `patches/kind-fixes.diff`
(plus the carried `patches/harness-fixes.diff`). See `manifest.md` for environment and
every deviation.

## Verdicts against PLAN.md

### Win criterion 1a — at least 5x faster task start than pod-per-task Airflow

**PASS, decisively — on the primary 3-repeat workload (`w4_short_tasks_load`, rate 30/min,
1-minute windows, all correctness gates pass: 3/3 repeats per engine).**

| Metric (pooled, all 3 repeats) | RF-K | AF-K (pod-per-task KubernetesExecutor) | AF-M (multi executor) |
|---|---:|---:|---:|
| first_user p50 (ms) | 115 | 33,852 | 833 |
| first_task p50 (ms) | 108 | 32,485 | — |
| RF-K speed-up vs AF-K | **294x** | — | — |
| RF-K speed-up vs AF-M | — | — | **7.2x** |

- RF-K first_user p50 is 294x faster than AF-K (criterion requires ≥5x);
  using first_task p50 gives 301x. AF-K samples under this load are dominated by
  per-task pod scheduling/startup (~32–57 s p50/p95), while RF-K stays ~108–200 ms.
- RF-K is also ~7.2x faster than the multi-executor AF-M setup on this workload.
- One-repeat workloads point the same way (e.g. `w2_fanout_static`: RF-K 57 ms vs AF-K
  14,159 ms; `w1_sequential` d100ms: 105 ms vs 13,373 ms; `w5`: 188 ms vs 68,847 ms) but have
  n=1 and are excluded from the criterion claim; `w5` AF-K also fails the correctness gate.
- `peak MiB` / `CPU s` for RF-K are `null` in a few short windows where no metrics sample
  landed; no estimate was substituted.

### Criterion 4 — idle and start targets

**Idle memory target PASS; start-to-ready target PARTIAL/QUALIFIED (not met for warm restarts).**

- RustFlow idle core process RSS: **5.46 MiB p50** (600 samples at 1 s,
  single-host; range 5.46–5.46 MiB) — below the
  50 MiB stretch target. Whole single-host deployment cgroup memory: 8.23 MiB.
- Airflow idle footprint on the same host (whole-deployment cgroup p50, 600 samples):
  `airflow-local` **975.51 MiB**, `airflow-celery`
  **4,580.96 MiB** (core process-RSS sums are larger due to shared
  pages counted per process; see manifest caveat).
- Cold start-to-ready (B02, 10/10 cold starts, single-host RustFlow): p50 **864 ms**,
  range 852–886 ms —
  below 1 s. **Warm restart p50 1,106 ms
  (range 1,050–1,156 ms)
  exceeds 1 s**, so the stretch target is not met across all start types. B01's single cold-start
  sample was 1,257 ms (includes one `docker compose up -d`).
- kind B01/B02 values are listed below for completeness; kind Airflow warm-restart numbers are
  **invalid/lower-bound** because the harness did not wait for rolling-update completion and
  `kubectl rollout restart` was throttled in some attempts (see manifest / correctness table).

### Criterion 3 / correctness gate

**FAIL for the submitted raw set as a whole**: 24 of 25 measured-kind repeat summaries pass,
but `w5_cron_fleet/airflow-k8s/repeat-00` has `correctness.pass=false` (`failed_attempts=2`;
two attempts still `running` at collection cutoff). The failed run is retained; no performance
result is published and criterion 3 is not claimed satisfied. Single-host B01/B02: 6/6 pass;
kind B02 Airflow: correctness `pass:false` due to the warm-restart harness failures documented
in `manifest.md` (cold starts 3/3 pass for both Airflow engines).

## Measured kind workloads (raw: `raw/measured_kind`)

Pooled per engine over available repeats; `null` means not measured (never 0/estimated).
`w3_retry_timeout` intentionally has failed attempts; its correctness gate is `PASS` where
shown. N/A rows are RustFlow-unsupported workloads.

| Workload | Engine | Repeats | Correctness | Runs OK | first_task p50 ms | first_user p50 ms | first_user p95 ms | handoff_user p50 ms | Peak MiB | CPU s |
|---|---|---:|---|---:|---:|---:|---:|---:|---:|---:|
| w1_sequential | rustflow-k8s | 1 | PASS | 1 | 97 | 105 | 105 | 108 | null | null |
| w1_sequential | airflow-k8s | 1 | PASS | 1 | 11,458 | 13,373 | 13,373 | 12,627 | 1,200 | 64.69 |
| w1_sequential | airflow-multi | 1 | PASS | 1 | 249 | 1,941 | 1,941 | 963 | 1,282 | 8.32 |
| w2_fanout_static | rustflow-k8s | 1 | PASS | 1 | 46 | 57 | 57 | 1,473 | null | null |
| w2_fanout_static | airflow-k8s | 1 | PASS | 1 | 12,223 | 14,159 | 14,159 | 128,499 | 4,053 | 2,085.49 |
| w2_fanout_static | airflow-multi | 1 | PASS | 1 | 491 | 2,222 | 2,222 | 7,695 | 1,496 | 8.77 |
| w2_fanout_mapped | rustflow-k8s | 0 | N/A (RustFlow does not support this workload) | null | null | null | null | null | null | null |
| w2_fanout_mapped | airflow-k8s | 1 | PASS | 1 | 11,377 | null | null | 14,013 | 3,999 | 1,615.58 |
| w2_fanout_mapped | airflow-multi | 1 | PASS | 1 | 539 | null | null | 1,096 | 1,316 | 9.21 |
| w3_retry_timeout | rustflow-k8s | 1 | PASS | 0 | 46 | null | null | 208 | null | null |
| w3_retry_timeout | airflow-k8s | 1 | PASS | 0 | 14,377 | null | null | 14,151 | 1,114 | 7.62 |
| w3_retry_timeout | airflow-multi | 1 | PASS | 0 | 177 | null | null | 1,094 | 1,278 | 0.00 |
| w4_short_tasks_load | rustflow-k8s | 3 | PASS | 97 | 108 | 115 | 200 | 44 | 8 | 0.52 |
| w4_short_tasks_load | airflow-k8s | 3 | PASS | 97 | 32,485 | 33,852 | 56,931 | 57,841 | 4,309 | 1,791.45 |
| w4_short_tasks_load | airflow-multi | 3 | PASS | 97 | 557 | 833 | 1,800 | 761 | 1,995 | 34.41 |
| w5_cron_fleet | rustflow-k8s | 1 | PASS | 40 | 123 | 188 | 235 | 108 | 5 | 1.47 |
| w5_cron_fleet | airflow-k8s | 1 | FAIL (0/1 repeats pass) | 0 | 67,779 | 68,847 | 294,534 | 20,891 | 4,511 | 1,214.49 |
| w5_cron_fleet | airflow-multi | 1 | PASS | 4 | 1,021 | 1,436 | 272,956 | 912 | 2,523 | 107.62 |
| w6_notify_branches | rustflow-k8s | 0 | N/A (RustFlow does not support this workload) | null | null | null | null | null | null | null |
| w6_notify_branches | airflow-k8s | 1 | PASS | 9 | 13,929 | 14,479 | 21,125 | 14,410 | 1,394 | 190.33 |
| w6_notify_branches | airflow-multi | 1 | PASS | 9 | 509 | 1,116 | 2,638 | 1,092 | 1,856 | 64.16 |

## B01 — idle 10 min (raw: `raw/idle_single`, `raw/idle_kind`, `raw/idle_kind_rf`)

Warm-up 30 s, then idle 600 s sampling. Single-host interval 1 s (process RSS + cgroup
`memory.current`); kind interval 15 s via `kubectl top pods` (metrics-server working set).
`startup ms` = monotonic launch command → validated ready (health + authenticated API query).
Correctness = validated readiness checks during/after idle (count shown).

| Profile | Engine | startup ms | Samples | Interval s | Core p50 MiB [min–max] | Total p50 MiB [min–max] | Health ok | Correctness |
|---|---|---:|---:|---:|---:|---:|---:|---|
| single-host | airflow-celery | 23,956 | 600 | 1.0 | 8,628.31 [8,618.15–8,791.14] | 4,580.96 [4,569.70–4,616.35] | 10/10 | PASS |
| single-host | airflow-local | 26,751 | 600 | 1.0 | 5,121.90 [5,112.73–5,284.32] | 975.51 [887.43–1,013.15] | 10/10 | PASS |
| single-host | rustflow | 1,257 | 600 | 1.0 | 5.46 [5.46–5.46] | 8.23 [8.23–8.73] | 10/10 | PASS |
| kind | airflow-k8s | 93,798 | 40 | 15.0 | 1,021.00 [1,016.00–1,232.00] | 1,073.00 [1,067.00–1,284.00] | 9/9 | PASS |
| kind | airflow-multi | 75,611 | 40 | 15.0 | 1,231.00 [1,226.00–1,514.00] | 1,282.00 [1,276.00–1,565.00] | 9/9 | PASS |
| kind | rustflow-k8s | 2,499 | 40 | 15.0 | null [null–null] | 1.00 [1.00–1.00] | 9/9 | PASS |

## B02 — cold start and warm restart (raw: `raw/idle_single`, `raw/idle_kind`, `raw/idle_kind_rf`)

Cold = clean state (single-host compose `down -v`; kind namespace/Helm release deleted) then
launch to validated ready; warm = restart serving containers/components with DB state retained,
then validated ready + API state compare (workflows/DAG registries). Single-host cold=10/warm=10;
kind cold=3/warm=3.

| Profile | Engine | Cold ok/n | Cold p50 ms [min–max] | Warm ok/n | Warm p50 ms | Correctness |
|---|---|---|---:|---|---:|---|
| single-host | airflow-celery | 10/10 | 7,318 [7,141–8,368] | 10/10 | 11,289 | PASS |
| single-host | airflow-local | 10/10 | 6,758 [6,695–7,106] | 10/10 | 9,403 | PASS |
| single-host | rustflow | 10/10 | 864 [852–886] | 10/10 | 1,106 | PASS |
| kind | airflow-k8s | 3/3 | 74,554 [74,086–75,094] | 2/3 | 722 | FAIL |
| kind | airflow-multi | 3/3 | 75,078 [74,639–77,001] | 0/3 | null | FAIL |
| kind | rustflow-k8s | 3/3 | 2,580 [2,556–2,706] | 3/3 | 752 | PASS |

Warm-restart failures and caveats: `airflow-k8s` kind warm 2/3 ok (1 failed: `kubectl rollout
restart` throttled within 1 s); `airflow-multi` kind warm 0/3 ok (all failed: same throttle);
kind Airflow warm timing is additionally not rollout-gated (possibly served by the old pod
during rolling update), flagged invalid/lower-bound. Single-host warm restarts are valid
`docker compose restart` measurements and are the comparison for criterion 4.
Kind RF B01 memory sample is retained as `core=null` (n=0) and `total p50=1 MiB`; the
metrics-server working-set reading is implausibly low at its resolution and is flagged
unusable, so criterion 4 idle-memory evidence is the single-host 1 s cgroup sample.

## Artifacts

- `manifest.md` — environment, versions, exact fixes, host prep/restore, every deviation.
- `report.md` — this file.
- `raw/measured_kind/` — per-workload/per-engine/per-repeat `attempts.csv`, `runs.jsonl`,
  `effects.jsonl`, `samples.csv`, `window.json`, `driver.log`, `summary.json`, `exit.json`,
  `na.txt` markers where N/A, plus `manifest-kind.json`.
- `raw/idle_single/`, `raw/idle_kind/`, `raw/idle_kind_rf/` — B01/B02 `samples.csv`,
  `cold.csv`, `warm.csv`, `summary.json` per engine.
- `raw/logs/` — orchestration logs (`final_batch.sh.log`, `idle_kind_af.sh.log`,
  `idle_kind_rf.sh.log`); `raw/scripts/` holds the wrapper scripts actually run.
- `raw/aggregate.json` — pooled aggregation (same math as `benchmarks/scripts/summarize.py`).
- (host container stop record removed from this copy: it named the host's own containers)
- `patches/kind-fixes.diff` — all changes for this round (Airflow values hook fix, vendored
  metrics-server, kind sink fix in `run_suite.sh`, new `benchmarks/scripts/idle_start.py`).
- `patches/harness-fixes.diff` — prior single-host harness fixes, kept separate.
- `patches/idle_start.py` — readable copy of the new file also included in `kind-fixes.diff`.
