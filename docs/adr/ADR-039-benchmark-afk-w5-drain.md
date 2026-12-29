# ADR-039 — Benchmark cron-window drain: the AF-K w5 stall on kind is an engine finding

Status: accepted
Date: 2026-12-27
Superseded diagnosis: ADR-041 (2026-12-30) — the non-drain is harness-side (the driver pauses the DAGs before draining; a paused Airflow DAG leaves ready task instances in `scheduled`)
Tickets: #25 (RF-113 benchmark measurements; the `w5_cron_fleet` `airflow-k8s`
drain item)
Builds on: `benchmarks/PLAN.md` (criteria 1–4), `benchmarks/results/2026-12-21/63319a5/README.md`,
`benchmarks/results/2026-12-21/63319a5/w5-afk-drain.md`
(`driver.wait_drained`, `benchmarks/scripts/driver.py`, `benchmarks/scripts/collect.py`)

## Context

The 2026-12-21 kind sweep (`63319a5`) passed 28 of 31 windows. The three
`w5_cron_fleet` `airflow-k8s` repeats were collected with runs still in flight:
`drain.drained = false`, `still_pending` 38 / 35 / 40 after the 3,600 s drain
wait. That leaves correctness criterion 3 not met, so no performance number is
published. Issue #25 listed the item as a harness/protocol question: was the
drain wait too short, or did the engine stop?

The raw artifacts answer it. In all three repeats every task start, every task
end and the last task-pod sample fall inside the first ~180 s of the 2-minute
window (last task end 176 / 182 / 180 s; last task-pod sample 172 / 176 /
179 s); the api-server, dag-processor, postgresql and scheduler sample series
continue to ~3,727 s with the scheduler alive and consuming CPU; and no task
instance started in the remaining ~3,400 s of the wait. The 48 / 47 / 55 task
instances that never started are absent from `attempts.csv` because the
collector keeps only task instances with a start time.

## Decisions

1. **The non-drain is recorded as an engine finding, not a harness timeout.**
   All task activity and the last task pod end ~172–182 s after the window
   start; the deployment stays sampled for the full drain wait; nothing
   progresses after the stall. Evidence: `benchmarks/results/2026-12-21/63319a5/w5-afk-drain.md`.

2. **Correctness criterion 3 stays not met; the three windows stay failed and
   nothing is published.** The gate in `benchmarks/PLAN.md` is not relaxed, the
   repeats are not re-run to green, and the drain wait is not raised to
   `--run-timeout` values large enough to look like progress.

3. **The drain wait stays as it is.** `driver.wait_drained` keeps waiting for
   `--run-timeout` (default 3,600 s) after the DAGs are paused; it closed the
   collection race (2026-12-19 bug 5) and is not the limiting factor here.

4. **The next attempt is a diagnostic kind repeat, not another scored sweep.**
   Before any full-scope run, one `w5_cron_fleet` `airflow-k8s` repeat captures
   the Airflow scheduler log, the Kubernetes pod-creation events and the
   node's pod count / capacity over the stall. A harness change ships only if
   that evidence names a harness cause; otherwise the finding is reported as
   the engine's.

5. **Unstarted task instances are a reporting gap in the harness.** The
   collector's `t.start_date IS NOT NULL` filter hides task instances that
   never started, so a non-drained window reads as an all-`success`
   `attempts.csv`. Recording them (with their queued/scheduled state) is a
   follow-up change in `benchmarks/scripts/collect.py` with bench tooling
   tests, not part of this record.

## Consequences

- Issue #25 stays open: this closes its "AF-K w5 drain on kind (harness or
  protocol)" question with "engine, on the evidence" but not the drain itself.
- No benchmark number is published from `63319a5`, as before.
- The diagnostic kind repeat needs the kind node and is a separate unit; it
  cannot be run from this host.
- The kind-sweep README and the 2026-12-19 results are historical records and
  are left untouched; this record and the analysis note are additive.
