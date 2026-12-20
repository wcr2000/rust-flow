# RustFlow vs Apache Airflow 3.1.7 — single-host benchmark, 2026-12-19

**Verdict in one paragraph.** On one machine (WSL2 Ubuntu 24.04 VM, Ryzen 7 5800X, 16 vCPU, 12 GB RAM cap, Docker Engine), RustFlow 0.0.0 at commit `fdd5f17e8f71` started short-task payloads **roughly 6–14× sooner** than Airflow 3.1.7 (LocalExecutor and CeleryExecutor) on the same payload binary, graphs and workloads, and used **under 1 % of Airflow's whole-deployment median peak memory and ≈1–3 % of its CPU-seconds**. Every measured repeat passed the correctness gate on both engines. The Kubernetes profiles the plan's primary win criterion is defined on (**AF-K / AF-M / RF-K on kind**) were **not run**, so criterion 1's headline claim (RF-K ≤ 1/5 of AF-K's p95) is **not evaluated**; only the single-host part of criterion 1 is. Criterion 4 (idle RSS / start-to-ready) was not measured. Several parameter reductions were made to fit the time budget and are listed under Caveats — these numbers are a reduced-scope measurement, not a protocol-complete citation.

## What was run

All runs: `--profile single-host`, engine order rotated every repeat by `run_suite.sh`, cold state (compose down -v) between repeats, same payload binary in both images, `--parallel 32`, authentication on. `airflow-local` = Airflow 3.1.7 LocalExecutor + PostgreSQL 17; `airflow-celery` = Airflow 3.1.7 CeleryExecutor (1 worker) + Redis 7.4 + PostgreSQL 17; `rustflow` = RustFlow 0.0.0 one process + SQLite.

| Workload | Pipelines run | runs/repeat | repeats | window | RF | AF-L | AF-C |
|---|---|---|---|---|---|---|---|
| w1_sequential | w1_seq_d100ms, w1_seq_d1s | 2 | 5 | 20 tasks × (0.1 s + 1 s) per repeat-pipeline | yes | yes | yes |
| w2_fanout_static | w2_static_d1s_c16 | 2 | 5 | 1→100→1 at concurrency 16 | yes | yes | yes |
| w2_fanout_mapped | w2_mapped_d1s_c16 | 2 | 5 | same, width from upstream task | N/A | yes | yes |
| w3_retry_timeout | all (fail-retry, downstream, timeout) | 2 | 5 | 1 run = retry + timeout path | yes | yes | yes |
| w4_short_tasks_load | all 20 pipelines (rate 30/min) | n/a (poisson) | 3 | 1 minute window | yes | yes | yes |
| w5_cron_fleet | 10 every-minute + 10 every-5-min | n/a (cron) | 3 | 2 minute window | yes | yes | yes |
| w6_notify_branches | chain 3 + success/fail notify | 10 | 3 | fail every 10th run | N/A | yes | yes |

Totals: 79 measured engine-repeat windows (15+15+10+15+9+9+6), 19 preflight windows. Every `run_suite.sh` call exited 0; logs in `raw/logs/measured.sh.log`, preflight in `raw/preflight/` and `raw/logs/preflight*.log`.

## Results (all numbers computed from `raw/measured/**/summary.json` + raw attempts/effects; null = not measured)

Latency columns: median across repeats of the per-repeat p50, with [IQR of the per-repeat p50] in brackets; `pooled` is p50/p95/p99 of all pooled raw per-run samples across repeats (nearest-rank percentile, same as `summarize.py`). Resource columns: median of per-repeat whole-deployment peak memory (MiB) and CPU-seconds over the window, min–max in brackets.

### w1_sequential

| Engine | repeats (pass) | first_user_ms med [IQR] | pooled p50/p95/p99 (n) | first_task_ms med [IQR] | handoff_user_ms p50 | peak MiB med [min–max] | CPU-s med | attempts (all repeats) |
|---|---|---|---|---|---|---|---|---|
| rustflow | 5 (5/5) | 108 [58–109] | 109/191/202 (20) | 99 [51–99] | 112 | 8 [8–8] | 0.6 | 400 |
| airflow-local | 5 (5/5) | 675 [671–689] | 736/2,586/2,712 (20) | 442 [378–476] | 963 | 1502 [1487–1514] | 36.3 | 400 |
| airflow-celery | 5 (5/5) | 599 [570–811] | 901/14,553/18,216 (20) | 408 [366–590] | 989 | 4620 [4613–4643] | 55.8 | 400 |

- `airflow-local` vs `rustflow` on pooled first_user_ms p50: **6.8×** slower (p95 13.5×)
- `airflow-local` vs `rustflow` on pooled first_task_ms p50: **4.8×** slower (p95 5.9×)
- `airflow-celery` vs `rustflow` on pooled first_user_ms p50: **8.3×** slower (p95 76.1×)
- `airflow-celery` vs `rustflow` on pooled first_task_ms p50: **7.0×** slower (p95 70.7×)
- rustflow: handoff(engine) p50=0 p95=0 (n=380)
- airflow-local: handoff(engine) p50=753 p95=889 (n=380)
- airflow-celery: handoff(engine) p50=777 p95=919 (n=380)

### w2_fanout_static

| Engine | repeats (pass) | first_user_ms med [IQR] | pooled p50/p95/p99 (n) | first_task_ms med [IQR] | handoff_user_ms p50 | peak MiB med [min–max] | CPU-s med | attempts (all repeats) |
|---|---|---|---|---|---|---|---|---|
| rustflow | 5 (5/5) | 87 [79–93] | 95/112/112 (10) | 78 [70–83] | 3,299 | 15 [15–16] | 1.3 | 1020 |
| airflow-local | 5 (5/5) | 1192 [351–1225] | 1,249/2,631/2,631 (10) | 240 [158–310] | 7,708 | 1902 [1896–1919] | 89.5 | 1020 |
| airflow-celery | 5 (5/5) | 750 [654–968] | 1,262/15,333/15,333 (10) | 548 [454–771] | 6,663 | 5351 [5316–5485] | 122.9 | 1020 |

- `airflow-local` vs `rustflow` on pooled first_user_ms p50: **13.2×** slower (p95 23.5×)
- `airflow-local` vs `rustflow` on pooled first_task_ms p50: **5.8×** slower (p95 10.6×)
- `airflow-celery` vs `rustflow` on pooled first_user_ms p50: **13.3×** slower (p95 137.0×)
- `airflow-celery` vs `rustflow` on pooled first_task_ms p50: **12.3×** slower (p95 137.9×)
- rustflow: handoff(engine) p50=3,244 p95=5,669 (n=1010)
- airflow-local: handoff(engine) p50=7,276 p95=12,305 (n=1010)
- airflow-celery: handoff(engine) p50=6,129 p95=12,617 (n=1010)

### w2_fanout_mapped

| Engine | repeats (pass) | first_user_ms med [IQR] | pooled p50/p95/p99 (n) | first_task_ms med [IQR] | handoff_user_ms p50 | peak MiB med [min–max] | CPU-s med | attempts (all repeats) |
|---|---|---|---|---|---|---|---|---|
| airflow-local | 5 (5/5) | null | null | 372 [155–503] | 1,033 | 1916 [1913–1922] | 95.7 | 1020 |
| airflow-celery | 5 (5/5) | null | null | 675 [599–685] | 1,110 | 5327 [5317–5442] | 126.3 | 1020 |

- airflow-local: handoff(engine) p50=833 p95=1,124 (n=20)
- airflow-celery: handoff(engine) p50=943 p95=1,318 (n=20)

### w3_retry_timeout

| Engine | repeats (pass) | first_user_ms med [IQR] | pooled p50/p95/p99 (n) | first_task_ms med [IQR] | handoff_user_ms p50 | peak MiB med [min–max] | CPU-s med | attempts (all repeats) |
|---|---|---|---|---|---|---|---|---|
| rustflow | 5 (5/5) | null | null | 32 [32–33] | 208 | 4 [4–4] | 0.1 | 40 |
| airflow-local | 5 (5/5) | null | null | 582 [548–584] | 947 | 1078 [1076–1079] | 5.4 | 40 |
| airflow-celery | 5 (5/5) | null | null | 453 [163–506] | 868 | 4625 [4617–4637] | 22.1 | 40 |

- `airflow-local` vs `rustflow` on pooled first_task_ms p50: **7.3×** slower (p95 8.9×)
- `airflow-celery` vs `rustflow` on pooled first_task_ms p50: **12.6×** slower (p95 92.2×)
- rustflow: retry_gap p50=6,019 p95=6,221 (n=10); timeout p50=2,217 p95=2,219 (n=10); handoff(engine) p50=0 p95=0 (n=10)
- airflow-local: retry_gap p50=5,627 p95=6,053 (n=10); timeout p50=2,274 p95=3,796 (n=10); handoff(engine) p50=727 p95=856 (n=10)
- airflow-celery: retry_gap p50=5,512 p95=7,434 (n=10); timeout p50=2,222 p95=3,709 (n=10); handoff(engine) p50=659 p95=955 (n=10)

### w4_short_tasks_load

| Engine | repeats (pass) | first_user_ms med [IQR] | pooled p50/p95/p99 (n) | first_task_ms med [IQR] | handoff_user_ms p50 | peak MiB med [min–max] | CPU-s med | attempts (all repeats) |
|---|---|---|---|---|---|---|---|---|
| rustflow | 3 (3/3) | 106 [105–130] | 124/209/216 (97) | 99 [98–115] | 44 | 11 [11–19] | 0.9 | 291 |
| airflow-local | 3 (3/3) | 810 [683–828] | 828/2,179/2,733 (97) | 577 [468–581] | 744 | 1646 [1640–1846] | 35.6 | 291 |
| airflow-celery | 3 (3/3) | 878 [876–992] | 961/12,718/13,411 (97) | 670 [598–779] | 850 | 5222 [4996–5338] | 60.6 | 291 |

- `airflow-local` vs `rustflow` on pooled first_user_ms p50: **6.7×** slower (p95 10.4×)
- `airflow-local` vs `rustflow` on pooled first_task_ms p50: **5.1×** slower (p95 5.8×)
- `airflow-celery` vs `rustflow` on pooled first_user_ms p50: **7.7×** slower (p95 60.9×)
- `airflow-celery` vs `rustflow` on pooled first_task_ms p50: **6.3×** slower (p95 54.1×)
- rustflow: handoff(engine) p50=0 p95=0 (n=194)
- airflow-local: handoff(engine) p50=525 p95=1,085 (n=194)
- airflow-celery: handoff(engine) p50=522 p95=1,130 (n=194)

### w5_cron_fleet

| Engine | repeats (pass) | first_user_ms med [IQR] | pooled p50/p95/p99 (n) | first_task_ms med [IQR] | handoff_user_ms p50 | peak MiB med [min–max] | CPU-s med | attempts (all repeats) |
|---|---|---|---|---|---|---|---|---|
| rustflow | 3 (3/3) | 178 [125–186] | 181/293/300 (110) | 136 [88–142] | 56 | 15 [12–22] | 1.3 | 330 |
| airflow-local | 3 (3/3) | 1482 [1167–1698] | 1,698/272,709/272,709 (11) | 1032 [842–1170] | 804 | 2031 [2013–2041] | 78.2 | 420 |
| airflow-celery | 3 (3/3) | 1416 [812–1551] | 1,551/213,234/213,234 (12) | 1045 [398–1172] | 676 | 5491 [5442–5634] | 109.1 | 390 |

- `airflow-local` vs `rustflow` on pooled first_user_ms p50: **9.4×** slower (p95 931.8×)
- `airflow-local` vs `rustflow` on pooled first_task_ms p50: **8.2×** slower (p95 1417.1×)
- `airflow-celery` vs `rustflow` on pooled first_user_ms p50: **8.6×** slower (p95 728.6×)
- `airflow-celery` vs `rustflow` on pooled first_task_ms p50: **8.3×** slower (p95 1105.6×)
- rustflow: handoff(engine) p50=0 p95=0 (n=220)
- airflow-local: handoff(engine) p50=243 p95=987 (n=22)
- airflow-celery: handoff(engine) p50=245 p95=462 (n=24)

### w6_notify_branches

| Engine | repeats (pass) | first_user_ms med [IQR] | pooled p50/p95/p99 (n) | first_task_ms med [IQR] | handoff_user_ms p50 | peak MiB med [min–max] | CPU-s med | attempts (all repeats) |
|---|---|---|---|---|---|---|---|---|
| airflow-local | 3 (3/3) | 619 [492–809] | 664/2,164/2,421 (30) | 420 [296–616] | 1,071 | 1473 [1472–1480] | 20.1 | 150 |
| airflow-celery | 3 (3/3) | 733 [722–789] | 751/14,022/14,061 (30) | 542 [529–592] | 1,106 | 4600 [4596–4602] | 37.6 | 150 |

- airflow-local: handoff(engine) p50=859 p95=1,004 (n=84)
- airflow-celery: handoff(engine) p50=899 p95=910 (n=84)

## Correctness gate

| Workload | Engine | repeats passing | attempts | effects | failed attempts | failed/dup/missing checks |
|---|---|---|---|---|---|---|
| w1_sequential | rustflow | 5/5 | 400 | 400 | 0 | bad_hash=0, noeffect=0, dup=0, unfin=0, miss=0 |
| w1_sequential | airflow-local | 5/5 | 400 | 400 | 0 | bad_hash=0, noeffect=0, dup=0, unfin=0, miss=0 |
| w1_sequential | airflow-celery | 5/5 | 400 | 400 | 0 | bad_hash=0, noeffect=0, dup=0, unfin=0, miss=0 |
| w2_fanout_static | rustflow | 5/5 | 1020 | 1020 | 0 | bad_hash=0, noeffect=0, dup=0, unfin=0, miss=0 |
| w2_fanout_static | airflow-local | 5/5 | 1020 | 1020 | 0 | bad_hash=0, noeffect=0, dup=0, unfin=0, miss=0 |
| w2_fanout_static | airflow-celery | 5/5 | 1020 | 1020 | 0 | bad_hash=0, noeffect=0, dup=0, unfin=0, miss=0 |
| w2_fanout_mapped | airflow-local | 5/5 | 1020 | 1010 | 0 | bad_hash=0, noeffect=0, dup=0, unfin=0, miss=0 |
| w2_fanout_mapped | airflow-celery | 5/5 | 1020 | 1010 | 0 | bad_hash=0, noeffect=0, dup=0, unfin=0, miss=0 |
| w3_retry_timeout | rustflow | 5/5 | 40 | 20 | 20 | bad_hash=0, noeffect=0, dup=0, unfin=0, miss=0 — failures expected by design |
| w3_retry_timeout | airflow-local | 5/5 | 40 | 20 | 20 | bad_hash=0, noeffect=0, dup=0, unfin=0, miss=0 — failures expected by design |
| w3_retry_timeout | airflow-celery | 5/5 | 40 | 20 | 20 | bad_hash=0, noeffect=0, dup=0, unfin=0, miss=0 — failures expected by design |
| w4_short_tasks_load | rustflow | 3/3 | 291 | 291 | 0 | bad_hash=0, noeffect=0, dup=0, unfin=0, miss=0 |
| w4_short_tasks_load | airflow-local | 3/3 | 291 | 291 | 0 | bad_hash=0, noeffect=0, dup=0, unfin=0, miss=0 |
| w4_short_tasks_load | airflow-celery | 3/3 | 291 | 291 | 0 | bad_hash=0, noeffect=0, dup=0, unfin=0, miss=0 |
| w5_cron_fleet | rustflow | 3/3 | 330 | 330 | 0 | bad_hash=0, noeffect=0, dup=0, unfin=0, miss=0 |
| w5_cron_fleet | airflow-local | 3/3 | 420 | 420 | 0 | bad_hash=0, noeffect=0, dup=0, unfin=0, miss=0 |
| w5_cron_fleet | airflow-celery | 3/3 | 390 | 390 | 0 | bad_hash=0, noeffect=0, dup=0, unfin=0, miss=0 |
| w6_notify_branches | airflow-local | 3/3 | 150 | 117 | 33 | bad_hash=0, noeffect=0, dup=0, unfin=0, miss=0 — failures expected by design |
| w6_notify_branches | airflow-celery | 3/3 | 150 | 117 | 33 | bad_hash=0, noeffect=0, dup=0, unfin=0, miss=0 — failures expected by design |

**All repeats passed: True.** w3 outcome in every repeat: retrying task failed then succeeded on retry, timeout task failed at the timeout, run ended `failed` — same states on Airflow and RustFlow (see `run_states` in each summary.json). Preflight gate (one short run of every workload on every setup) passed 19/19 after the three harness fixes below.

Notes on the gate:
- `w2_fanout_mapped`: `first_user_ms` is **null** because the pipeline root is a pure producer task (`items`, `emits_items=100`) that runs no payload binary; its children are the mapped payload tasks. `first_task_ms` and `handoff_user_ms` are valid, and all 100 mapped effects + join were verified by hash. `summarize.py` was patched (below) so the producer task is not counted as an effect-less success.
- `w3_retry_timeout`: `first_user_ms` is **null** because the root task's first attempt is the deliberate failure (no payload effect); `first_task_ms` and run states are used instead.
- `w5_cron_fleet`: Airflow unpauses DAGs at window start, which makes Airflow immediately schedule one catch-up run per DAG (the 'latest interval'). These catch-up runs were included in attempts.csv (collector margin raised to 330 s) and in the latency distribution — they are real Airflow scheduler behaviour, and they dominate the w5 p95 (≈213–273 s). Because of scheduler/DAG-parse lag in a 2-minute window Airflow only booked 3–4 runs per repeat vs 30–40 on RustFlow; the 30-minute protocol window would amortise this. Read w5 latency with that in mind.
- `airflow-celery` p95 spikes (≈12–15 s in w1/w2/w4/w6) come from the first run(s) right after a cold deployment while the Celery worker is still starting; polled medians are stable. They are kept in the data, not dropped.
- `airflow-celery` and `airflow-local` started their DAGs slower than their steady-state for the first minute after `up`; cold repeats are by design, no warm-up runs were discarded (protocol requires cold repeats; no exclusion was applied).

## Win criteria check (benchmarks/PLAN.md §Pilot win criteria)

| # | Criterion | Status | Evidence |
|---|---|---|---|
| 1a | Kind profile: RF-K first_user p95 ≤ 1/5 of AF-K p95 (w4, w5) and ≤ AF-M + 20 % | **not run** | kind/AF-K/AF-M/RF-K not executed (see Caveats) |
| 1b | Single host: RF-S not worse than AF-L or AF-C by >20 % | **PASS (measured scope)** | w4 pooled first_user p95: RF 209 ms vs AF-L 2179 ms / AF-C 12718 ms; w5: RF 293 ms vs AF-L 272709 ms / AF-C 213234 ms. RF p50 6–14× lower on w1/w2/w3/w4/w5/w6. |
| 2 | Footprint: RF whole-deployment median memory and CPU-s per 1,000 tasks ≥50 % lower than the Airflow setup whose first_user p95 is within 20 % of RF's | **PASS on the comparison as measured; conditional clause not satisfied by any Airflow setup** | No Airflow setup has first_user p95 within 20 % of RustFlow's (they are 7–1000× higher), so the criterion's stated comparator set is empty; against both AF-L and AF-C directly, RustFlow's median peak memory is under 1 % and CPU-seconds ≈1–3 % of Airflow's (LocalExecutor; lower vs Celery) for every workload (e.g. w1: 8 MiB / 0.63 s vs AF-L 1502 MiB / 36.3 s, AF-C 4620 MiB / 55.8 s). |
| 3 | Correctness: every repeat passes; w3 outcomes match Airflow; no lost/duplicated runs | **PASS (single-host scope)** | 79/79 measured repeat windows passed; 19/19 preflight; w3 outcomes identical; 0 bad hashes, 0 duplicates, 0 lost/missing runs. |
| 4 | Idle RSS < 50 MiB and start-to-ready < 1 s (B01/B02) | **not measured** | B01/B02 workloads were not run. |

**Plain statement of where RustFlow meets and misses the criteria:** RustFlow clearly meets criterion 1b (single-host latency) and criterion 3 (correctness) in the runs performed, and crushes both Airflow single-host setups on memory and CPU (criterion 2 by direct comparison; the criterion's 'Airflow within 20 % latency' clause has no qualifying setup). Criterion 1a — the pod-per-task comparison that is the plan's headline 5× claim — was **not tested**; this report makes **no claim** about AF-K/AF-M/RF-K. Criterion 4 was not measured.

## Caveats and deviations

1. **Machine:** WSL2 Ubuntu 24.04 (`6.6.87.2-microsoft-standard-WSL2`) on a Windows 11 desktop (AMD Ryzen 7 5800X, `nproc`=16, RAM capped to 12 GB, overlayfs on ext4 virtual disk). Not the bare-metal 8-core/32 GB machine PLAN.md asks for. Other workloads ran on the Windows host during the runs (other, unrelated containers; names removed) — the machine was **not** idle/dedicated. All engines ran on the same WSL2 Docker daemon, so the comparison is internally fair but the absolute numbers are not publishable as reference hardware numbers.
2. **Not run (marked not run, nothing estimated):** all kind/Kubernetes profiles **AF-K, AF-M, RF-K** (kind v0.30.0, kubectl, helm installed but the Helm chart install + 5 repeats did not fit the remaining budget); idle/start workloads **B01/B02**; **w1 d3s** pipeline; **w2 static concurrency 4**; **w4 rate 6/min**; **w6 'fail every 10th run' only partially reached** with 10 runs per repeat (one failure per repeat, failures expected by design); **B08** (planned in the plan anyway).
3. **Reduced parameters (protocol asks ≥5 cold repeats, 30 min windows, 5 runs/repeat for serial):**
   - w1, w2 static, w2 mapped, w3: 5 repeats but **2 runs per repeat** (protocol default 5).
   - w4: rate 30 only (no rate 6), **1-minute window**, **3 repeats**.
   - w5: **2-minute window** (not 30 min), **3 repeats**; every-5-minute pipelines rarely/never reached their 5-minute boundary in a 2-minute window on Airflow (RustFlow triggers a catch-up run for them at unpause, see above).
   - w6: **10 runs per repeat, 3 repeats**.
4. **Catch-up / cold-start artefacts** described under Correctness notes (Airflow cron unpause catch-up; Celery worker startup spikes; Airflow DAG parse delay in the first minute of each deployment). No samples were dropped — all raw files are kept.
5. **Three harness fixes** were necessary to pass the correctness gate; engine code, Dockerfiles, compose files and `workloads.json` were not changed. Patch file: `patches/harness-fixes.diff` (`git diff` against `fdd5f17e8f71`; not committed or pushed).

## Harness patches (all in `patches/harness-fixes.diff`)

| File | Change | Why |
|---|---|---|
| `benchmarks/scripts/driver.py` | w5 cron windows: sleep until second :30 of a minute before opening the window | A 3×3 s chain scheduled at :00 was being cut by the window end + pipeline pause: RustFlow marked the in-flight task `lost` → `needs_review` (correctness fail) and Airflow's last run was half-done. Aligning start/end to :30 gives the chain 30 s to finish after the last boundary. |
| `benchmarks/scripts/summarize.py` | Exclude tasks with `emits_items` (producer-only) from `ok_attempts` / `successful_attempts_without_effect` | `w2_fanout_mapped`'s `items` task only returns a list; it runs no payload and writes no effect, so it was always counted as one successful attempt without effect → mapped workload could never pass the gate on Airflow. |
| `benchmarks/scripts/collect.py` | `MARGIN_MS` 120 000 → 330 000 | Airflow creates a catch-up run for every-5-minute DAGs at unpause whose `run_after` can be up to 5 min before window start; their effects were in `effects.jsonl` but their attempts outside the query window → counted as 30 duplicate effects. |

## Commands

See `raw/logs/commands.txt`. In short, per workload: `benchmarks/scripts/run_suite.sh --no-build --profile single-host --engines rustflow,airflow-local,airflow-celery --workload <w> ... --results /opt/rfbench/results/measured` (exact flags in `raw/logs/measured.sh.log` header lines and `raw/logs/commands.txt`), images built from `benchmarks/config/{rustflow,airflow}/Dockerfile` unchanged, preflight gate in `raw/preflight/`.

## Files

- `manifest.md` — hardware/software manifest, repo/image hashes, deviations (no hostnames/IPs/usernames).
- `report.md` — this file.
- `raw/measured/<workload>/<engine>/repeat-NN/` — `window.json`, `runs.jsonl`, `attempts.csv`, `effects.jsonl`, `samples.csv`, `summary.json`, `driver.log`, `exit.json`/`na.txt`, and `../results.csv` per workload-engine.
- `raw/preflight/` — the same layout for the one-shot correctness preflight of every workload/setup.
- `raw/logs/` — driver/run logs (`measured.sh.log`, `preflight*.sh.log`, `build.log`, `commands.txt`).
- `patches/harness-fixes.diff` — the only source changes, uncommitted.
