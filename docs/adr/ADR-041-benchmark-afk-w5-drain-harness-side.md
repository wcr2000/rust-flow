# ADR-041 — Benchmark cron-window drain: the AF-K w5 stall on kind is harness-side (paused DAG)

Status: accepted
Date: 2026-12-30
Tickets: #24 (RF-113 benchmark measurements; the `w5_cron_fleet` `airflow-k8s`
drain item — numbered #25 in ADR-039 before the repository migration)
Supersedes: decision 1 of ADR-039 (`docs/adr/ADR-039-benchmark-afk-w5-drain.md`)
Builds on: `benchmarks/PLAN.md` (criteria 1–4), ADR-039,
`benchmarks/results/2026-12-21/63319a5/w5-afk-drain.md`,
`benchmarks/results/2026-12-30/816ad82d/w5-afk-drain-diag.md` (the diagnostic
repeat ADR-039 decision 4 asked for), `benchmarks/scripts/driver.py`
(`set_paused`, `wait_drained`), `benchmarks/scripts/collect.py`

## Context

ADR-039 recorded the three `w5_cron_fleet` `airflow-k8s` kind repeats that did
not drain (`63319a5`) as an engine finding and asked for one diagnostic kind
repeat that captures the scheduler log and the Kubernetes pod/event state
during the stall — "a harness change ships only if that evidence names a
harness cause".

That repeat ran on 2026-12-30 on the `desktop-vqjkhuo` `RFBench` node at
`bed8b18a79dd`, one `w5_cron_fleet` `airflow-k8s` repeat (`--minutes 2
--run-timeout 900`), while a sampler recorded node memory, pod phases,
Kubernetes events and the scheduler log tail every ~16 s. It reproduces the
stall (`drained: false`, `still_pending: 49` after 900.4 s, 1 of 50 runs
`success`) and names the cause:

- The driver pauses all 20 DAGs at the close of the measurement window
  (`driver.py` cron branch, `finally:` block) and then calls `wait_drained`,
  with the comment "Paused only stops new runs; the last chains are still in
  flight". The last task instance is queued 4.6 s after that pause
  (16:15:34.83Z); the 16:16 cron tick creates no DagRun; the pods already
  queued finish by 16:16:34Z; from 16:16:52Z the namespace holds only the four
  deployment pods and nothing is ever scheduled again for 840 s.
- 19 task instances were ready before the pause and stay in `scheduled` with no
  `queued_ms`; 65 successors never start. Peak node memory is 6,665 MB of
  32,036 MB, no `FailedScheduling` / `Insufficient memory` / `Evicted` /
  `OOMKilling` event, node CPU ~2 %, and the scheduler process is alive (its
  Kubernetes watch loop ticks every ~30 s and the orphaned-task pass runs every
  300 s).
- Airflow documents that a paused DAG does not schedule task instances:
  running tasks may finish, "downstream tasks remain in the `scheduled` state
  until the Dag is unpaused" (DAG pausing, Apache Airflow docs; upstream issue
  #71381 describes the same stall). Airflow 3.4 added a separate **draining**
  state (`drain_dag: true`) to stop new runs while letting queued and running
  runs continue; the image measured here is Airflow 3.1.7, which has no such
  state.

The stall is therefore the harness assuming RustFlow's pause semantics
(pause = stop new runs) for Airflow, where pause also freezes scheduling of
existing runs. Kind pod startup (~56 s queue-to-start) leaves task instances in
flight at the end of a 2-minute cron window, which is why the single-host
repeats drained and the kind repeats did not.

## Decisions

1. **The AF-K w5 kind non-drain is a harness-side stall, not an engine defect.**
   ADR-039 decision 1 is superseded: the absence of progress after ~180 s is
   what a paused DAG looks like. Evidence:
   `benchmarks/results/2026-12-30/816ad82d/w5-afk-drain-diag.md` and its
   `raw/` extracts.

2. **Correctness criterion 3 stays not met and nothing is published.** The gate
   is unchanged; the three `63319a5` windows stay failed. A diagnostic repeat
   that reproduces the stall is not a pass.

3. **The fix belongs in `driver.py`'s cron drain, not in the Airflow setup.**
   For Airflow the driver must not pause the DAGs before draining: either drain
   first and pause afterwards while excluding DagRuns created after the window
   from the results, or use the draining state on Airflow ≥ 3.4. RustFlow's
   cron path keeps its current pause-before-drain behaviour, which matches that
   engine's pause semantics. The fix ships with bench tooling tests
   (`benchmarks/tests/test_bench.py`) in its own change.

4. **A non-drained cron window is detected from the task rows, not only from
   `drain.drained`.** `collect.py` has exported unstarted task instances since
   PR #3 (`710afb3`), so a `scheduled` row with no `queued_ms` is visible
   evidence; a drain that leaves ready task instances behind must not be
   reported as merely a timeout.

5. **Re-measure after the harness fix.** Criterion 3 needs the three
   `w5_cron_fleet` `airflow-k8s` kind repeats green again on the node (and any
   sweep that follows must state the host facts: shared node with Docker
   Desktop stopped, and this repeat's VM at 32 GB because the `.wslconfig`
   header was lost rather than the intended 24 GB cap).

## Consequences

- ADR-039 stays in the record as the earlier, incorrect reading; its decisions
  2, 3 and 5 (gate not relaxed, drain wait unchanged, unstarted task instances
  recorded — done in PR #3) still stand.
- Issue #24's "AF-K w5 drain on kind — harness or protocol" question is
  answered: harness. The remaining work is the `driver.py` change and a re-run
  of the three repeats.
- No benchmark number is published from `63319a5` or from this diagnostic
  repeat; `benchmarks_published_sets` stays 0.
- The diagnostic repeat's evidence directory adds one result set
  (`benchmark_result_sets` 4 → 5) and is marked internal/diagnostic, like the
  other run folders.
