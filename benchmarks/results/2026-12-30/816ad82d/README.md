# Diagnostic kind repeat, 2026-12-30, commit `816ad82d` — AF-K `w5_cron_fleet` drain stall

Internal, diagnostic only. **Not a published result** and not a scored sweep: one
`w5_cron_fleet` `airflow-k8s` kind repeat run at `bed8b18a79dd` (PR #46) on the
shared `desktop-vqjkhuo` WSL2 `RFBench` node, with a sampler capturing pod
phases, Kubernetes events and the scheduler log while the 900 s drain wait ran.
Criterion 3 stays not met and no benchmark number is published.

- Findings and verdict: [w5-afk-drain-diag.md](w5-afk-drain-diag.md)
  (harness-side: `driver.py` pauses the DAGs before draining, and a paused
  Airflow DAG leaves ready task instances in `scheduled` until it is unpaused).
- Decision record: [ADR-041](../../../../docs/adr/ADR-041-benchmark-afk-w5-drain-harness-side.md),
  which supersedes the engine-side diagnosis of
  [ADR-039](../../../../docs/adr/ADR-039-benchmark-afk-w5-drain.md).

This directory adds one `benchmarks/results/<date>/<commit>/` set, so the RSI
metric `benchmark_result_sets` moves from 4 to 5; `benchmarks_published_sets`
stays 0.

## Raw evidence (`raw/`)

| file | what it is |
|---|---|
| `window.json`, `summary.json`, `exit.json`, `summary.log`, `driver.log` | the repeat's own artifacts, the only repeat in this run (`run/w5_cron_fleet/airflow-k8s/repeat-00/` on the node) |
| `attempts.csv` | all 150 task-instance rows of the 50 runs, including the 19 `scheduled` rows (ready, never queued) and 65 rows whose task instance never got ready or never started |
| `run_suite.log` | cluster creation, image load, `repeat 0` lines |
| `sampler-timeline.txt` | one line per ~16 s sample: node memory, pod phases in namespace `airflow`, non-Running pods (83 samples, 16:09:24Z–16:31:15Z) |
| `sampler-scheduler-tail.txt` | every distinct scheduler-container log line the sampler captured (1210 distinct lines; each capped at 300 chars by the sampler). The sampler reads `kubectl logs --tail`, so this is the tail window of each sample, not the whole log — pod deletions and executor events are visible but not complete |
| `sampler-warning-events.txt` | every `Warning` event in the sampler's events table, with the first sample timestamp at which it appeared |

Not kept: `sampler.log` (542 KB, the same content as the extracts plus the
events table repeated in every sample), the Airflow state database and the raw
scheduler log (size).
