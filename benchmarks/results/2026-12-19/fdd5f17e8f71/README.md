# Benchmark results, 2026-12-19, commit `fdd5f17e8f71`

Internal, reduced-scope evidence. **Not a published result**: criterion 3 (correctness) is not met for
this set, and [PLAN.md](../../../PLAN.md) says no performance number is published until it is.

- `single-host/` — RustFlow vs Airflow 3.1.7 LocalExecutor and CeleryExecutor (Docker compose).
- `kind/` — RustFlow on kind (RF-K) vs Airflow KubernetesExecutor, pod per task (AF-K) vs Airflow
  `LocalExecutor,KubernetesExecutor` (AF-M); plus B01 idle and B02 cold/warm start for all six setups
  (`kind/raw/idle_single`, `kind/raw/idle_kind`, `kind/raw/idle_kind_rf`).

Each folder has the operator's `manifest.md` (environment, versions, every deviation) and `report.md`
(full tables), plus the raw files per repeat. Both were written by the agent that ran the suite; host
details were generalized before commit (see "Left out" below). Where this README and those reports
differ, this README is the checked version (see "Harness bugs found after the runs").

## What was measured

| | |
|---|---|
| RustFlow build | commit `fdd5f17e8f71` (merge of PR #39), `rustflow 0.0.0`. This is **before** the worker pool, Postgres store and the 0.1.0 work; rerun on a current build before relying on these numbers. |
| Airflow | 3.1.7, Helm chart 1.22.0 on kind |
| Host | WSL2 Ubuntu 24.04 VM on a Windows 11 desktop, Ryzen 7 5800X, 16 vCPU; 12 GiB RAM cap (single host workloads), 24 GiB (kind runs and the B01/B02 rerun). Not the dedicated bare-metal host the protocol asks for; other host containers ran during the single-host round and were stopped during the kind round. |
| Repeats | below protocol everywhere (protocol: ≥5 cold repeats, 30-minute windows). Single host: w1/w2/w3 5 repeats × 2 runs, w4 3 × 1 min at rate 30, w5 3 × 2 min, w6 3 × 10 runs. kind: w4 3 repeats, every other workload 1 repeat; kind B02 3 cold + 3 warm (single host 10 + 10). |
| Not run | w1 `d3s` (and `d1s` on kind), w2 static concurrency 4, w4 rate 6, B03–B10. |

## Win criteria (PLAN.md, agreed before the runs)

All numbers below were recomputed from the raw files in this folder with the fixed `summarize.py`
(see "How this was checked"). Latency is pooled `first_user_ms` over all repeats, nearest-rank
percentiles, n = runs.

| # | Criterion | Verdict | Evidence |
|---|---|---|---|
| 1 | kind: RF-K p95 ≤ 1/5 of AF-K and ≤ AF-M + 20 % (w4, w5); single host: RF-S not worse than AF-L/AF-C by >20 % | **Met for w4 on kind and for single host. w5 is not a valid result yet.** | kind w4 (3 repeats, all pass): RF-K p95 **200 ms** vs AF-K **56,931 ms** (1/285) and AF-M **1,800 ms** (RF-K 9.0× lower). p50: 115 vs 33,852 (294×) and 833 ms (7.2×). Single host w4: RF-S 209 ms vs AF-L 2,179 / AF-C 12,718 ms; RF-S p95 is lower on every workload both ran. w5 p95 (RF-K 235 ms vs AF-K 303,765 / AF-M 273,047 ms; single host RF-S 293 vs AF-L 272,718 / AF-C 213,363 ms) is dominated by pre-window catch-up runs on both engines (bug 4 below), and the AF-K w5 repeat fails the gate, so it is not counted. |
| 2 | RustFlow median memory and CPU-s per 1,000 tasks ≥ 50 % lower than the Airflow setup whose p95 is within 20 % of RustFlow's | **Cannot be applied as written; needs a maintainer reading.** | No Airflow setup came within 20 % of RustFlow's p95, so the comparator the criterion names does not exist. Against every setup directly (same tasks completed per window, so per-1,000-task ratios equal these): single host w4 peak memory median 10.8 MiB vs AF-L 1,646 / AF-C 5,222 MiB, CPU 0.91 s vs 35.6 / 60.6 s; kind w4 RF-K 8 MiB vs AF-M 1,995 / AF-K 4,309 MiB, CPU 0.52 s vs 34.4 / 1,791 s. |
| 3 | Every repeat passes the gate; w3 matches Airflow; no lost or duplicated runs | **Not met.** | 103 of 104 measured windows pass. The failure, `kind/.../w5_cron_fleet/airflow-k8s/repeat-00`, has all 40 Airflow runs still `running` at collection: the harness collects 30 s after the last tick, and a 3-task chain with one pod per task takes longer (bug 5). No bad hash, duplicate or lost run. It still counts as a failed repeat until w5 is rerun with a collection that waits. All 28 RustFlow windows pass (21 single host, 7 kind); w3 states match Airflow in every repeat. |
| 4 | RustFlow idle core RSS < 50 MiB and start-to-ready < 1 s | **Idle met; cold start met; warm restart not met as measured.** | Single host B01 (600 × 1 s samples): RustFlow core RSS p50 **5.46 MiB**, whole deployment 8.23 MiB. B02 single host: RustFlow cold start p50 **864 ms** (852–886, 10/10); warm restart p50 **1,106 ms** (1,050–1,156, 10/10), over 1 s, but this time includes the graceful stop of the old container (`docker compose restart`), which cold start does not (bug 8). Airflow's single-host B01/B02 numbers are not comparable (bug 1). **Re-measured 2026-12-20** with the split harness and the interruptible serve sleep: cold p50 **710.69 ms**, warm p50 **957.25 ms** (stop 651.28 ms + start-to-ready 305.67 ms), 10/10 both — under 1 s; see [the 2026-12-20 results](../2026-12-20/efec0c2/README.md). |

## Harness bugs found after the runs

A review of the harness against the raw data found these. Fixed in this PR unless marked open.

1. **Airflow single-host teardown never ran** (`idle_start.py`): `down()` passed `--profile`, `local`,
   `--profile`, `celery` as four separate commands, which all failed silently. Airflow "cold" starts in
   single-host B02 therefore started on running containers with retained volumes, and Airflow's
   single-host B01 measured an instance that was already up. Those Airflow numbers (AF-L 975.5 MiB /
   AF-C 4,581 MiB idle, 6.8 / 7.3 s cold start) are not valid. RustFlow's teardown was a separate,
   working call, so its numbers stand. **Fixed**; down failures now raise.
2. **Airflow scheduled runs merged across DAGs** (`summarize.py`): runs were grouped by `run_id`
   alone, and Airflow names scheduled runs `scheduled__<logical date>`, so every DAG firing on the same
   tick became one run. Only w5 on Airflow is affected (8 windows). The reports' statement that Airflow
   booked only 3–4 w5 runs is wrong: it booked 40–50 per window, all successful on single host and
   AF-M. **Fixed** (key is now pipeline + run). Each affected window has a `summary.recomputed.json`
   beside the operator's `summary.json`; the numbers in this README use the recomputed ones.
3. **kind RF-K B01 core memory was null** (`idle_start.py`): `core_components()` matched only
   `rustflow`, so `rustflow-k8s` got Airflow's component list. **Fixed.** The 1 MiB whole-pod reading
   is metrics-server's own and stays unusable.
4. **Pre-window runs in w5 latency** (**Fixed**): `driver.py` keeps the DAGs and pipelines paused
   until the window opens (pause before the `:30` alignment sleep, resume at the window start), and
   `summarize.py` now counts a cron run whose due time is before the window start for correctness
   only, leaving it out of the latency metrics (`pre_window_runs` in the summary).
5. **w5 collects before in-flight runs finish** (**Fixed**): the driver pauses, then waits (up to
   `--run-timeout`) for every run of the window to reach a terminal state
   (`driver.wait_drained`, recorded as `window.json` → `drain`), and `failed_attempts` now counts only
   `failed` / `upstream_failed` attempts, not `running` or `queued` ones. The re-run on the fixed
   harness is the 2026-12-21 sweep (see `benchmarks/PLAN.md`).
6. **kind warm restarts did not wait for the rollout** (`idle_start.py`): readiness could be answered by
   the old pod, and back-to-back restarts within one second were refused by kubectl. RF-K's 752 ms and
   AF-K's 722 ms are lower bounds. **Fixed** (waits for each rollout).
7. **AF-M warm restart targeted a Deployment that does not exist** (`idle_start.py`): with LocalExecutor
   in the list, the chart runs the scheduler as a StatefulSet, so all 3 AF-M warm restarts failed.
   **Fixed.**
8. **Warm restart timing includes the stop** (**Fixed**): `idle_start.py` now records the old
   container's death from `docker events` and reports `stop_ms` and `start_to_ready_ms` beside the
   total, polls readiness every 0.05 s on single-host, and the serve loop's sleep is interruptible so a
   stop no longer waits out the 200 ms step interval. Re-measured on 2026-12-20 (`efec0c2`): warm p50
   957 ms (stop 651 ms, start-to-ready 306 ms) — see
   [the 2026-12-20 results](../2026-12-20/efec0c2/README.md).
9. **Warm "state retained" check proves little** (**Fixed**): `idle_start.py` now runs one empty seed
   workflow to completion before the warm restarts (`b02-seed` on RustFlow, the `bench_seed` DAG on
   Airflow), snapshots that run's state before and after every restart, and the warm gate fails when
   no seeded run exists; RF-K state moved from an `emptyDir` to a `rustflow-state` PVC. Re-measured on
   2026-12-20 (`17ed61a`): 10/10 warm restarts on rustflow, airflow-local and airflow-celery kept the
   finished run, and RF-K kept it across 3 rollout restarts on kind — see
   [the 2026-12-20 `17ed61a` results](../2026-12-20/17ed61a/README.md).
10. **kind sink cleanup could abort a second repeat** (`run_suite.sh`): the payload writes `counters/`
    as the container user. **Fixed** with the same root-container fallback as `cleanup()`.

Other known limits: RF-K peak memory / CPU are null in short kind windows (w1, w2 static, w3) where no
15 s metrics-server sample landed; Celery shows ≈12–15 s p95 spikes from the first runs after a cold
deploy; Airflow core RSS sums in B01 add `VmRSS` over forked processes that share pages.

## Harness changes in this PR

Made during the runs (shipped as patches with the results):

- `scripts/driver.py`: cron windows (w5) open at second :30 so the last scheduled 3 × 3 s chain is not
  cut by the window end.
- `scripts/summarize.py`: the w2 mapped producer task (`emits_items`) runs no payload, so it no longer
  counts as a successful attempt without effect.
- `scripts/collect.py`: collection margin 120 s → 330 s so Airflow catch-up runs of every-5-minute DAGs
  land in `attempts.csv` instead of showing up as duplicate effects.
- `config/airflow/kind/values-kubernetes.yaml`: `migrateDatabaseJob.useHelmHooks: false` (chart 1.22
  deadlocks with `helm --wait` otherwise).
- `config/airflow/kind/metrics-server.yaml` (new, vendored v0.9.2 with `--kubelet-insecure-tls`) and
  `scripts/run_suite.sh` applying it; kind repeats use one fixed sink at the hostPath the pods mount.
- `scripts/idle_start.py` (new): B01 and B02 for single host and kind.

Added after the runs: fixes for bugs 1, 2, 3, 6, 7 and 10 above, `helm uninstall` in place of a
non-existent `kubectl uninstall`, and unit tests for the producer exclusion, the run grouping and the
`idle_start.py` helpers. None of these has been run on a real host yet.

## How this was checked

- `summarize.py` was re-run on a copy of every one of the 104 measured windows. With the run-grouping
  fix, 96 reproduce the operator's `summary.json` exactly; the 8 Airflow w5 windows differ only through
  that fix and have `summary.recomputed.json`.
- Pooled percentiles in the table above were recomputed from `attempts.csv` + `effects.jsonl`.
- B01/B02 figures were recomputed from `samples.csv`, `cold.csv` and `warm.csv`.

## Left out of this copy

- Engine state databases (`repeat-*/state/rustflow.db*`, 99 files, 29 MiB) and Airflow
  `scheduler.log` files (72 files, 23 MiB): size. The maintainer has the original archives.
- The host container stop/restore record, and host container names, a host drive path and the host
  time zone in the manifests and command log: host details, generalized or removed.
- `patches/`: applied to the repository in this PR.
