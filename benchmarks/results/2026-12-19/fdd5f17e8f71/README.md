# Benchmark results, 2026-12-19, commit `fdd5f17e8f71`

Internal, reduced-scope evidence. **Not a published result**: criterion 3 (correctness) is not met for
this set, and [PLAN.md](../../../PLAN.md) says no performance number is published until it is.

- `single-host/` — RustFlow vs Airflow 3.1.7 LocalExecutor and CeleryExecutor (Docker compose).
- `kind/` — RustFlow on kind (RF-K) vs Airflow KubernetesExecutor, pod per task (AF-K) vs Airflow
  `LocalExecutor,KubernetesExecutor` (AF-M); plus B01 idle and B02 cold/warm start for all six setups
  (`kind/raw/idle_single`, `kind/raw/idle_kind`, `kind/raw/idle_kind_rf`).

Each folder has the operator's `manifest.md` (environment, versions, every deviation) and `report.md`
(full tables), plus the raw files per repeat. Both were written by the agent that ran the suite; host
details were generalized before commit (see "Left out" below).

## What was measured

| | |
|---|---|
| RustFlow build | commit `fdd5f17e8f71` (merge of PR #39), `rustflow 0.0.0`. This is **before** the worker pool, Postgres store and the 0.1.0 work; rerun on a current build before relying on these numbers. |
| Airflow | 3.1.7, Helm chart 1.22.0 on kind |
| Host | WSL2 Ubuntu 24.04 VM on a Windows 11 desktop, Ryzen 7 5800X, 16 vCPU; 12 GiB RAM cap (single host workloads), 24 GiB (kind runs and the B01/B02 rerun). Not the dedicated bare-metal host the protocol asks for; other host containers ran during the single-host round and were stopped during the kind round. |
| Repeats | below protocol everywhere (protocol: ≥5 cold repeats, 30-minute windows). Single host: w1/w2/w3 5 repeats × 2 runs, w4 3 × 1 min at rate 30, w5 3 × 2 min, w6 3 × 10 runs. kind: w4 3 repeats, every other workload 1 repeat; kind B02 3 cold + 3 warm (single host 10 + 10). |
| Not run | w1 `d3s` (and `d1s` on kind), w2 static concurrency 4, w4 rate 6, B03–B10. |

## Win criteria (PLAN.md, agreed before the runs)

All numbers below were recomputed from the raw files in this folder (see "How this was checked").
Latency is pooled `first_user_ms` over all repeats, nearest-rank percentiles, n = runs.

| # | Criterion | Verdict | Evidence |
|---|---|---|---|
| 1 | kind: RF-K p95 ≤ 1/5 of AF-K and ≤ AF-M + 20 % (w4, w5); single host: RF-S not worse than AF-L/AF-C by >20 % | **Met for w4 on kind and for single host. w5 on kind is not a valid result yet.** | kind w4 (3 repeats, all pass): RF-K p95 **200 ms** vs AF-K **56,931 ms** (1/285) and AF-M **1,800 ms** (RF-K 9.0× lower). p50: 115 vs 33,852 (294×) and 833 ms (7.2×). kind w5 (1 repeat): RF-K 235 ms (n=40) vs AF-K 294,534 ms (n=3, repeat failed the gate) and AF-M 272,956 ms (n=4, Airflow catch-up run dominates), so it is not counted. Single host w4: RF-S 209 ms vs AF-L 2,179 / AF-C 12,718 ms; w5: 293 vs 272,709 / 213,234 ms; RF-S p95 is lower on every workload both ran. |
| 2 | RustFlow median memory and CPU-s per 1,000 tasks ≥ 50 % lower than the Airflow setup whose p95 is within 20 % of RustFlow's | **Cannot be applied as written; needs a maintainer reading.** | No Airflow setup came within 20 % of RustFlow's p95, so the comparator the criterion names does not exist. Against every setup directly (same tasks completed per window, so per-1,000-task ratios equal these): single host w4 peak memory median 10.8 MiB vs AF-L 1,646 / AF-C 5,222 MiB, CPU 0.91 s vs 35.6 / 60.6 s; kind w4 RF-K 8 MiB vs AF-M 1,995 / AF-K 4,309 MiB, CPU 0.52 s vs 34.4 / 1,791 s. |
| 3 | Every repeat passes the gate; w3 matches Airflow; no lost or duplicated runs | **Not met.** | 103 of 104 measured windows pass. The failure is Airflow's: `kind/raw/measured_kind/w5_cron_fleet/airflow-k8s/repeat-00` has `failed_attempts=2` (two attempts still running at collection cutoff). All 28 RustFlow windows pass (21 single host, 7 kind); w3 states match Airflow in every repeat; 0 bad hashes, 0 duplicate effects, 0 missing runs. kind B02 warm restarts for AF-K (2/3) and AF-M (0/3) also fail, from a harness bug (below). |
| 4 | RustFlow idle core RSS < 50 MiB and start-to-ready < 1 s | **Idle met; start-to-ready met for cold start, not for warm restart.** | Single host B01 (600 × 1 s samples): RustFlow core RSS p50 **5.46 MiB**, whole deployment 8.23 MiB, next to AF-L 975.5 MiB and AF-C 4,581 MiB (whole deployment). B02 single host: cold start p50 **864 ms** (852–886, 10/10); warm restart p50 **1,106 ms** (1,050–1,156, 10/10), over 1 s. Timings include the `docker compose up`/`restart` command. B01's own launch sample was 1,257 ms. |

## Known problems in this data

- **kind warm restarts are not valid timings for any engine.** `idle_start.py` issued
  `kubectl rollout restart` and reconnected without waiting for the rollout, so readiness could be
  answered by the old pod, and back-to-back restarts inside one second were refused by kubectl (the
  AF-K and AF-M failures). The operator's report flags this for Airflow; RF-K's 752 ms went through
  the same path and is a lower bound too. Fixed in this PR (the script now waits for each rollout).
- **kind RF-K B01 memory is unusable**: metrics-server returned no core sample and a 1 MiB pod working
  set. Criterion 4 uses the single-host 1 s cgroup sample instead.
- **RF-K peak memory / CPU are null** in short kind windows (w1, w2 static, w3) where no 15 s
  metrics-server sample landed. Left null, not estimated.
- **w5 on Airflow** books a catch-up run per DAG at unpause; in a 2-minute window those dominate p95
  (≈213–295 s) and Airflow books only 3–4 runs vs 30–40 for RustFlow. The 30-minute protocol window is
  needed for a fair w5.
- **Celery cold-start spikes** (≈12–15 s p95 on single host) come from the first runs while the worker
  starts; kept in the data.
- **Airflow core RSS sums** in B01 add `VmRSS` over forked processes that share pages, so they can
  exceed the cgroup total. The whole-deployment cgroup number is the footprint figure.

## Harness changes

Made during the runs (shipped as patches with the results, applied in this PR):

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

Added in this PR after the runs (not used for the data above): `idle_start.py` waits for each
rollout after a kind warm restart, uses `helm uninstall` (it called a non-existent `kubectl
uninstall`), drops unused imports; `run_suite.sh` guards the kind sink path; unit tests for the producer
exclusion and the `idle_start.py` helpers.

## How this was checked

- `summarize.py` (with the fixes above) was re-run on a copy of every one of the 104 measured windows;
  every `summary.json` here reproduces exactly (metrics, correctness, counts, resources).
- Pooled percentiles in the table above were recomputed from `attempts.csv` + `effects.jsonl`.
- B01/B02 figures were recomputed from `samples.csv`, `cold.csv` and `warm.csv`.

## Left out of this copy

- Engine state databases (`repeat-*/state/rustflow.db*`, 99 files, 29 MiB) and Airflow
  `scheduler.log` files (72 files, 23 MiB): size. The maintainer has the original archives.
- The host container stop/restore record, and host container names, a host drive path and the host
  time zone in the manifests and command log: host details, generalized or removed.
- `patches/`: applied to the repository in this PR.
