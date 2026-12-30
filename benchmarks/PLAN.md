# Comparison plan: RustFlow vs Apache Airflow

Airflow version: 3.1.7. The project's upstream baseline is newer
([upstream/BASELINE.md](../upstream/BASELINE.md), 3.4.1), but `scripts/collect.py` reads
Airflow 3.1's metadata tables, which changed by 3.4.1. Move the suite to the baseline once the
collector reads the newer tables.

Status: **plan; nothing has been run.** Every result cell in this document is "not run" until a run
under [BENCHMARK_PROTOCOL](../docs/sop/BENCHMARK_PROTOCOL.md) fills it with data, versions and raw files.

## The question

Typical Airflow deployments on Kubernetes start one pod per task. For short tasks, pod start-up
(placement, image checks, code sync, interpreter start, imports) can be several times the task itself.

RustFlow is Rust-only: its tasks are executables or containers. So the payload in this suite is a
small native binary (`payload/`, Rust, std only), and Airflow runs **the same binary** from its tasks
(a TaskFlow task that starts it as a subprocess with the same argv). Airflow's own per-task Python
start-up stays in Airflow's numbers, because that is how Airflow runs any task.
The comparison has to answer three things honestly:

1. How much of the delay between "a run is due" and "user code runs" does RustFlow remove for short
   tasks, compared with Airflow's KubernetesExecutor?
2. Does RustFlow still win when Airflow is configured *not* to start a pod per short task (LocalExecutor,
   CeleryExecutor, or Airflow 3's multiple-executor setup)?
3. What does each setup cost in memory and CPU for the same work, with the same correctness?

If question 2 comes out "no", that is reported plainly and the case for RustFlow rests on footprint and
operations (question 3), not latency.

## Setups compared

| ID | Engine and setup | Profile | Config |
|---|---|---|---|
| RF-S | RustFlow, one process (scheduler, API, executor), SQLite | single host | `config/rustflow/compose.yaml` |
| AF-L | Airflow 3.1.7, LocalExecutor, PostgreSQL 17 | single host | `config/airflow/compose.yaml --profile local` |
| AF-C | Airflow 3.1.7, CeleryExecutor (1 worker, Redis), PostgreSQL 17 | single host | `config/airflow/compose.yaml --profile celery` |
| AF-K | Airflow 3.1.7, KubernetesExecutor (pod per task), DAGs baked into the image | kind | `config/airflow/kind/values-kubernetes.yaml` |
| AF-M | Airflow 3.1.7, `executor = LocalExecutor,KubernetesExecutor` (short tasks local, isolation per task on request) | kind | `values-kubernetes.yaml` + `values-multi.yaml` |
| RF-K | RustFlow in one pod on the same kind cluster | kind | `config/rustflow/k8s.yaml` |

Matched across all setups: the same payload binary (`payload/`, built from the same source in both
images), the same graphs, durations, retries and timeouts (`config/workloads.json`), engine-wide task
concurrency 32 (Airflow's default `core.parallelism`), authentication on, default log handling, no metrics exporters.

Disclosed differences (not hidden by the setup):

- RustFlow stores state in SQLite; Airflow requires PostgreSQL, whose memory and CPU count in Airflow's
  totals. A RustFlow + PostgreSQL setup is added when RF-101 exists.
- Airflow stores every task's return value (XCom; here the payload's one-line JSON); RustFlow stores
  no task outputs until RF-111 (#23).
- RustFlow adds 0–25 % deterministic jitter to retry delays (RF-005); Airflow's delay is fixed.
- Each Airflow task also starts Airflow's Python task runner before it starts the payload binary;
  each RustFlow task starts the binary directly. That difference is the comparison, not a flaw in it.
- RustFlow runs everything in one process today; separate standing workers (RF-113, #25) are not
  built. When they are, the comparisons are run again and reported separately.
- kind runs on one host with images already loaded, so AF-K's pod start here is a **lower bound**: a
  cloud cluster that must add nodes, pull images or sync code per pod is slower. An optional cloud
  profile (managed Kubernetes with an autoscaling node pool) can be added only with the maintainer's
  account and approval.

## Hardware

One dedicated machine for both profiles, recorded by `scripts/env_manifest.sh`:

- x86_64, 8 physical cores or vCPUs, 32 GiB RAM, local NVMe SSD, Ubuntu 24.04 LTS, cgroup v2.
- CPU governor `performance`; swap off; no other jobs during a run; the same machine for every setup.
- Shared CI runners are only used for the smoke job (`.github/workflows/bench.yml`); their numbers are
  never results.

## Workloads

| ID | Shape | Protocol | Setups | RustFlow today |
|---|---|---|---|---|
| w1 | chain of 20 tasks, 0.1 s / 1 s / 3 s | B03 | all | supported |
| w2 static | 1 → 100 parallel → 1, 1 s, concurrency 4 and 16 | B04 | all | supported |
| w2 mapped | same, width from the first task's output; fan-in runs even after failures | B04 | all | supported (RF-117 `map.over`/`map.path`; not measured yet) |
| w3 | fail-then-retry task, downstream task, task that exceeds a 2 s timeout | B07 | all | supported |
| w4 | 20 pipelines × 3 tasks × 3 s, random arrivals at 6 and 30 runs/min for 30 min | B06 | all | supported |
| w5 | 10 pipelines every minute + 10 every 5 minutes, 3 × 3 s, 30 min, engine's own scheduler | B06 | all | supported |
| w6 | 3-task chain + success and failure notification tasks (trigger rules) | B07 | all | supported (RF-112 `trigger_rule`; not measured yet) |
| B01 | idle 10 min after start | B01 | all | supported |
| B02 | cold start to ready; warm restart | B02 | all | supported |
| B08 | kill the scheduler / worker mid-run, restart | B08 | later | planned after RF-101 |

N/A workloads are run on Airflow only, to record what RustFlow must match later; they are never put
side by side with a different RustFlow graph.

## What is measured

Per task attempt (from each engine's own state, `scripts/collect.py`) and per payload call (the payload's
own clock, engine-neutral):

| Metric | Definition | Why |
|---|---|---|
| `first_user_ms` | run due → first payload line of user code runs | the headline: what a short pipeline waits |
| `first_task_ms` | run due → first attempt start, engine timestamps | cross-check |
| `handoff_user_ms` | upstream payload end → downstream payload start | cost per dependency step |
| `dispatch_ms` | task ready → attempt start | queue time inside the engine |
| `overhead_ms` | run elapsed − payload time on the longest path | total orchestration cost per run |
| `retry_gap_ms`, `timeout_ms` | retry delay and timeout enforcement as observed | semantics check |
| memory, CPU | per component, 1 s cgroup samples (single host); metrics-server, about 15 s (kind) | footprint |
| correctness | result hashes, no duplicate or missing effects, expected run states, no lost runs | gate: a run that fails it is not a result |

RustFlow stamps task transitions with the time of its scheduler step (every 200 ms in `serve`), so an
attempt that starts in the same step its upstream finished reads `handoff_ms = 0`. The payload-clock
metrics (`first_user_ms`, `handoff_user_ms`) do not have that granularity and are the ones to compare.

For each metric: median and IQR across repeats of the per-repeat p50/p95/p99, plus the pooled raw
distribution with n. Bootstrap 95 % intervals when there are at least 10 repeats.

## Procedure

1. Freeze sources and images; record the manifest.
2. Correctness preflight: one short run of every workload on every setup; a failure stops the run.
3. Each workload: at least 5 cold repeats per setup (10 preferred), engine order rotated each repeat
   (`run_suite.sh` does this), state wiped between repeats.
4. Keep every raw file; exclusions only for documented invalid runs, with both raw and excluded data
   published.
5. A second person reproduces at least w1 and w4 on one setup before anything is shared.

## Win criteria (agreed by the maintainer on 2026-12-19, before any run)

Fixed in advance so they can't be tuned after seeing results. Changing them needs a recorded maintainer
decision made before the run it applies to.

1. **Short-task latency.** On the kind profile, RF-K's `first_user_ms` p95 for w4 and w5 is at most one
   fifth of AF-K's, **and** not worse than AF-M's by more than 20 %. On the single-host profile, RF-S is
   not worse than AF-L or AF-C by more than 20 %.
2. **Footprint.** For the same workload, RustFlow's whole-deployment median memory and CPU-seconds per
   1,000 completed tasks are at least 50 % lower than the Airflow setup whose `first_user_ms` p95 is
   within 20 % of RustFlow's.
3. **Correctness.** Every repeat passes the correctness gate; w3 outcomes match Airflow's (retry then
   success, timeout ends the task as failed, run failed); no lost or duplicated runs.
4. **Idle and start.** RustFlow core idle RSS below 50 MiB and start-to-ready below 1 s (PRD stretch
   targets), reported next to Airflow's idle footprint.

Reading the result: if criterion 1 fails only against AF-M, the latency argument goes to Airflow's
multiple-executor setup and the case for RustFlow is criterion 2 plus operational simplicity. If criterion 3
fails anywhere, no performance number is published until it is fixed.

## Results

First reduced-scope run: 2026-12-19 at commit `fdd5f17e8f71`, on a non-dedicated WSL2 host, below the
protocol's repeat counts. Cells are repeats passing the correctness gate / repeats run. Criterion 3 is
not met (one AF-K w5 repeat, collected while its runs were still in flight), so nothing here is
published. Harness bugs found afterwards are listed in that run's README. Verdicts per criterion and caveats:
[results/2026-12-19/fdd5f17e8f71/README.md](results/2026-12-19/fdd5f17e8f71/README.md).

Re-measured 2026-12-20 (`efec0c2`, single-host RustFlow B02 only, 10 cold + 10 warm) after the serve
sleep became interruptible and the harness split a warm restart into stop and start-to-ready: cold
p50 **710.69 ms**, warm p50 **957.25 ms** (stop 651.28 ms + start-to-ready 305.67 ms), 10/10 both —
criterion 4's start-to-ready is under 1 s on both readings. See
[results/2026-12-20/efec0c2/README.md](results/2026-12-20/efec0c2/README.md).

Closes bug 9 on 2026-12-20 (`17ed61a`): the harness finishes one seed run before the warm restarts
and the warm gate fails unless a seeded run survives the restart, and RF-K state is now a PVC on kind.
Single-host B02, 10 cold + 10 warm: rustflow cold p50 **731.06 ms**, warm p50 **907.94 ms** (stop
607.57 ms + start-to-ready 289.80 ms), 10/10 both; airflow-local 25.62 s cold / 9.96 s warm;
airflow-celery 25.98 s / 11.87 s — all 10/10, seeded run retained every time. RF-K on kind (2 cold +
3 warm, reduced): 6.29 s cold, 1.89 s warm, seeded run retained across all 3 rollout restarts. See
[results/2026-12-20/17ed61a/README.md](results/2026-12-20/17ed61a/README.md).

Re-measured 2026-12-21 (`63319a5`), same shared host, complete sweep: single-host 79/79 windows pass,
kind 28/31 (the three `w5_cron_fleet` `airflow-k8s` repeats did not drain — 38 / 35 / 40 runs still
`running` at collection after ≈3,600 s), idle / cold-warm B01+B02 12/12 pass. Criterion 4 met on the
single-host evidence: idle core RSS p50 **6.19 MiB**, cold p50 **708.54 ms**, warm p50 **938.89 ms**
(stop 639.86 ms + start-to-ready 296.58 ms). Criterion 1 met on single host and on the kind numbers
(RF-K w4 `first_user_ms` p95 **206 ms** vs AF-K 70,239 / AF-M 2,214; w5 245 ms vs AF-M 1,916, AF-K
invalid); criterion 3 still not met because of AF-K w5, so nothing is published. See
[results/2026-12-21/63319a5/README.md](results/2026-12-21/63319a5/README.md).

Why the three `w5_cron_fleet` `airflow-k8s` repeats did not drain is settled in
[ADR-039](../docs/adr/ADR-039-benchmark-afk-w5-drain.md) from the committed raw
files: all task activity and the last task-pod sample end ~172–182 s after the
window start, the deployment stays sampled through the 3,600 s drain wait, and
nothing progresses afterwards — an engine stall on kind, not a short drain
wait; criterion 3 stays not met. Evidence:
[results/2026-12-21/63319a5/w5-afk-drain.md](results/2026-12-21/63319a5/w5-afk-drain.md).

The diagnostic kind repeat asked for there ran 2026-12-30 (`bed8b18a79dd`, PR #46) and
reproduced the stall with the scheduler log and Kubernetes events recorded: the driver pauses
the 20 DAGs at window close before it drains, and a paused Airflow DAG leaves ready task
instances in `scheduled` until unpaused — 19 task instances ready before the pause never
queued, no task pod was created after 16:16:52Z, and the node stayed at 6.7 GB of 32 GB with
no scheduling, memory or eviction warning. The stall is harness-side; ADR-039's engine-side
diagnosis is superseded by [ADR-041](../docs/adr/ADR-041-benchmark-afk-w5-drain-harness-side.md).
The fix is the `driver.py` cron drain (do not pause before draining, or use Airflow's
draining state ≥ 3.4) followed by a re-run of the three kind repeats; criterion 3 stays not
met until then. The driver side landed with RSI-011: for `engine=airflow` cron windows
`driver.py` snapshots the pending DagRuns at window close, drains them with the DAGs still
unpaused and pauses afterwards (`collect.py` already drops DagRuns whose `run_after` is
outside the window). The re-run of the three kind repeats is still owed. Evidence:
[results/2026-12-30/816ad82d/w5-afk-drain-diag.md](results/2026-12-30/816ad82d/w5-afk-drain-diag.md).

Newest run (2026-12-21, `63319a5`), cells are repeats passing the correctness gate / repeats run:

| Workload | RF-S | AF-L | AF-C | AF-K | AF-M | RF-K |
|---|---|---|---|---|---|---|
| w1 | 5/5 | 5/5 | 5/5 | 1/1 | 1/1 | 1/1 |
| w2 static | 5/5 | 5/5 | 5/5 | 1/1 | 1/1 | 1/1 |
| w2 mapped | N/A | 5/5 | 5/5 | 1/1 | 1/1 | N/A |
| w3 | 5/5 | 5/5 | 5/5 | 1/1 | 1/1 | 1/1 |
| w4 | 3/3 | 3/3 | 3/3 | 3/3 | 3/3 | 3/3 |
| w5 | 3/3 | 3/3 | 3/3 | **0/3** | 3/3 | 3/3 |
| w6 | N/A | 3/3 | 3/3 | 1/1 | 1/1 | N/A |
| B01 | pass | pass | pass | pass | pass | pass (memory sample unusable) |
| B02 cold / warm | 10/10, 10/10 | 10/10, 10/10 | 10/10, 10/10 | 3/3, 3/3 | 3/3, 3/3 | 3/3, 3/3 |

## Order of work

1. This PR: suite, configs, unit tests and a CI smoke job (shared runner; smoke output only).
2. Single-host runs on the dedicated machine. (A reduced first run on a non-dedicated host: 2026-12-19.)
3. kind runs. (A reduced first run: 2026-12-19; kind warm-restart timing fixed afterwards.)
4. Re-run after RF-113 (#25), and add w2 mapped / w6 after #29, #23 and #24. (Harness side done: 2026-12-26, `gen_rustflow.py` generates w2 mapped with `map.over`/`map.path`, `max_concurrency` and the item list in `$RUSTFLOW_OUTPUT_FILE`, and w6 with `trigger_rule`; `collect.py` splits a RustFlow copy ID `work[i]` into task plus map index. CI smoke covers both; a measured sweep has not been run.)
