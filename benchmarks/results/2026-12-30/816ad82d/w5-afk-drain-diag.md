# AF-K `w5_cron_fleet` drain stall — one diagnostic kind repeat (2026-12-30, `816ad82d`)

Open item on #24 (numbered #25 before the repository migration) and ADR-039: why the three `w5_cron_fleet` `airflow-k8s` kind
repeats did not drain. This is the diagnostic repeat ADR-039 decision 4 asked
for: one repeat of `w5_cron_fleet` on `airflow-k8s` on kind, while a sampler
recorded the Kubernetes pod phases, events and the scheduler log every ~16 s.
It is **not** a scored sweep and publishes nothing; criterion 3 stays not met
until a full sweep passes.

Supersedes the diagnosis in ADR-039 (see ADR-041). Raw evidence is in `raw/`.

## Setup

| | |
|---|---|
| Repo commit | `bed8b18a79dd` (branch `fix/rfbench-kind-chart-fetch`, PR #46 — the pre-fetched chart + `env_manifest.sh` exec bit that made this repeat start at all) |
| Harness | `benchmarks/scripts/run_suite.sh --no-build --profile kind --engines airflow-k8s --workload w5_cron_fleet --minutes 2 --repeats 1 --run-timeout 900` |
| Host | `desktop-vqjkhuo`, WSL2 distro `RFBench` (Ubuntu 24.04), kind `rfbench` cluster, 16 vCPU; Docker Desktop and its 27 containers stopped for the run |
| Memory | 32,036 MB in the VM — `.wslconfig` lost its `[wsl2]` header, so the 24 GB cap was **not** applied (disclosed deviation; the kind sweep's 24 GB cap was the intent) |
| Run window | `2026-12-29T16:09:19Z` → `16:31:26Z` (`run_suite` rc=0); measurement window `16:13:30Z`–`16:15:30Z` |
| Airflow | image `rustflow-bench/airflow:3.1.7` (chart from the pre-fetched tarball), KubernetesExecutor |
| Sampler | 83 samples, `16:09:24Z` → `16:31:15Z`, every ~16 s: node mem, pod phases in namespace `airflow`, non-Running pods, events table, scheduler log tail (each line capped at 300 chars) |

## What the files show

`raw/summary.json` / `raw/window.json`:

- 50 runs seen (20 pre-window catch-up + 30 in-window), 150 task instances,
  66 `success`, 19 `scheduled` (ready, never queued), 65 never started at all
  → `correctness.tasks_not_started: 84`, `correctness.pass: false`.
- `drain.drained: false`, `waited_ms: 900405`, `still_pending: 49`
  (`run_states`: 1 `success`, 49 `running`).

`raw/attempts.csv` + `raw/sampler-timeline.txt` give the timeline (UTC):

| time | event |
|---|---|
| 16:13:30.27 | window opens, 20 DAGs unpaused (`window.start_ms`) |
| 16:13:35 | first task pods appear; peak **27 pods Running** in `airflow` at 16:15:39 (23 task pods + 4 deployment pods) |
| 16:15:30.27 | window closes; `driver.py` `finally:` pauses all 20 DAGs, then calls `wait_drained` (900 s) |
| 16:15:34.83 | **last task instance ever queued** (`w5_f10.t01`, `w5_f09.t03`) — 4.6 s after the pause call |
| 16:16:00 | the cron tick that should have created the 16:16 DagRuns creates none (`max(run_created_ms)` = 16:15:04) |
| 16:16:12 → 16:16:34 | the pods already queued at 16:15:34 start and finish (queue → pod start median **56 s**, max 74 s); last executor `success` event 16:16:38 |
| 16:16:52 | namespace `airflow` reads `4 Running` — the api-server, dag-processor, postgresql and scheduler pods only; **no task pod is ever created again** |
| 16:16:58 / 16:21:58 / 16:26:58 | scheduler logs `Adopting or resetting orphaned tasks for active dag runs` every 300 s — the process is alive and looping |
| 16:17:03 | the only run that finishes: `w5_f09 @ 16:10` → `success` (its `t03` was the 16:16:30 pod) |
| 16:30:43 | sampler's last sample before the cluster is deleted; namespace still at the 4 deployment pods |

The 19 `scheduled` task instances were all **ready between 16:14:59 and
16:15:34** and have no `queued_ms` at all; the 65 empty rows are their
downstream `t02`/`t03` successors (and whole chains) that never became ready.
For the following ~840 s the scheduler queued nothing, the executor created no
pod, and no run changed state.

## What the Kubernetes events and scheduler log say

- **Nothing is wrong with the cluster.** Peak node memory 6,665 MB of 32,036 MB
  (`avail=25370`), node CPU ~2%. No `FailedScheduling`, no `Insufficient
  memory`, no `OOMKilling`, no quota event in 83 samples
  (`raw/sampler-warning-events.txt` — the only `Warning` entries are
  `Unhealthy` readiness/startup probes of coredns at 16:10:11–16:10:59 and of
  the airflow api-server and scheduler at 16:12:01–16:14:28, i.e. during
  startup; none after 16:14:28).
- **No task pod was left behind or stuck.** Pod phases go `26 Running` →
  `4 Running` at 16:16:52 and stay there; after 16:16 no task pod ever appears
  in the non-Running list again, and the scheduler-tail extract shows the
  executor's own `Deleting pod` lines (14 distinct pods) and `success`
  executor events (13 task instances) for the last wave. The stall is *before*
  the pod: the task instances never left `scheduled`, so the executor was never
  asked for a pod.
- **The scheduler is not dead or hung.** It restarts its Kubernetes job watch
  every ~30 s (`Kubernetes watch timed out waiting for events. Restarting
  watch` … `watch begins starting at resource_version: 0`, its normal idle
  loop) and runs the orphaned-task pass exactly every 300 s. After 16:16:38 it
  logs no scheduling activity at all and no warning or error.
- **The stop coincides with the pause.** The last queue event is 4.6 s after
  the driver's `set_paused(p, True)` loop, and the 16:16 cron tick produced no
  DagRun.

## Verdict: harness-side, not an engine stall

`benchmarks/scripts/driver.py` (cron branch, `finally:` block) pauses every DAG
and then drains, with the comment *"Paused only stops new runs; the last chains
are still in flight"*. That is RustFlow's pause semantics, not Airflow's:
Airflow documents that *"paused Dags do not schedule task instances … running
tasks are allowed to complete and downstream tasks remain in the `scheduled`
state until the Dag is unpaused"* (Apache Airflow docs, DAG pausing; upstream
issue #71381 describes exactly this stall, and Airflow 3.4 added a separate
**draining** state — `drain_dag: true` — for "stop new runs, let in-flight
runs finish"). Airflow **3.1.7** has no draining state.

So the 19 ready task instances and the 65 unstarted successors can never move
while the DAG is paused: `wait_drained` waits the full 900 s and reports 49
runs still `running`. No engine defect is shown by this evidence; the earlier
"all task activity ends ~180 s in, nothing progresses → engine stall" reading
(ADR-039) is the same pause effect seen through the raw files. In the
2026-12-21 files the `t.start_date IS NOT NULL` filter in `collect.py` hid the
unstarted task instances that make it obvious (ADR-039 decision 5 — already
fixed in PR #3, `710afb3`; this run's `attempts.csv` lists all 150 task
instances with their state).

It also explains the shape of the failure: the kind pod start latency is ~56 s,
so at the end of a 2-minute cron window 19 ready task instances (with 65
successors behind them) are still waiting when the driver pauses; the
single-host repeats (pod-less, faster) had almost nothing in flight at pause
time and drained.

## Recommended next step for criterion 3

1. Fix the cron drain in `benchmarks/scripts/driver.py` for Airflow: do not
   pause the DAGs before draining. Either drain first and pause afterwards
   while excluding the DagRuns created after the window from the results, or —
   with Airflow ≥ 3.4 — use the draining state (`is_paused` + `drain_dag`),
   which is the semantics the current comment assumes. Keep the RustFlow path
   as it is (its pause already means "no new runs"). The unstarted task
   instances are already exported since PR #3 (`710afb3`), so the
   `scheduled`-with-no-queue rows are the signal to gate on: a cron drain that
   leaves any of them behind should be a failure, not a 900 s wait.
2. Re-run the three `w5_cron_fleet` `airflow-k8s` kind repeats on the node with
   the fixed driver, then the sweep. Criterion 3 needs every cell green before
   anything is published.

This run's VM had 32 GB rather than the intended 24 GB cap, and the host is
still the shared node (Docker Desktop stopped, no CI runner active during the
run); a sweep that meets criterion 3 still has to state those host facts.
