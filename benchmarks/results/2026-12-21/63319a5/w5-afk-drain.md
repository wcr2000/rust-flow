# Why the `w5_cron_fleet` `airflow-k8s` repeats did not drain (kind, 2026-12-21, `63319a5`)

Open item on #25: is the non-drain of the three `w5_cron_fleet` `airflow-k8s`
repeats a harness question (the drain wait too short) or the engine? This
note reads the committed raw artifacts of those repeats — no new run:

- `kind/raw/measured/w5_cron_fleet/airflow-k8s/repeat-00/`, `repeat-01/`, `repeat-02/`
  (`window.json`, `summary.json`, `attempts.csv`, `samples.csv`).

## What the files show

Each repeat ran the reduced 2-minute cron window (`window.json` → `minutes: 2.0`)
over the 20 w5 pipelines and then waited for the drain (`driver.wait_drained`,
`--run-timeout` default 3600 s, after the DAGs were paused).

| | repeat-00 | repeat-01 | repeat-02 |
|---|---|---|---|
| runs seen (of which pre-window catch-up) | 40 (20) | 40 (20) | 40 (20) |
| task instances with a start time (`attempts.csv` rows) | 72 | 73 | 65 |
| — `t01` / `t02` / `t03` | 40 / 30 / 2 | 40 / 28 / 5 | 40 / 25 / 0 |
| task states recorded | 72 success | 73 success | 65 success |
| run states at collection (`summary.json`) | 38 running, 2 success | 35 running, 5 success | 40 running, 0 success |
| first task start after window start | 19 s | 19 s | 31 s |
| **last task end** | **176 s** | **182 s** | **180 s** |
| drain waited | 3,600.8 s | 3,602.1 s | 3,600.4 s |
| `drain.still_pending` | 38 | 35 | 40 |

A 3-task chain over 40 runs is 120 task instances. `attempts.csv` holds only
72 / 73 / 65 of them because `collect.py`'s query keeps task instances with
`t.start_date IS NOT NULL` — the 48 / 47 / 55 task instances that never started
are not in the file. That is why the attempts file reads all `success` while
38 / 35 / 40 runs are still `running`.

The resource sampler says the deployment stayed up through the drain:

| component | samples | first → last (relative to window start) |
|---|---|---|
| api-server, dag-processor, postgresql, scheduler | 254 / 255 / 253 each | −68 s → 3,727 s (rep-00), −79 s → 3,731 s (rep-01), −61 s → 3,719 s (rep-02) |
| task-pods | 11 each | 22 s → **172 s** (rep-00), 26 s → **176 s** (rep-01), 29 s → **179 s** (rep-02) |

The scheduler's `cpu_seconds_total` rose 267.3 / 294.5 / 285.9 cpu-s across
the drain and its memory stayed at 371 → 487 MiB, so the process was alive
and working; no task pod was observed after 172 / 176 / 179 s.

`ready_ms → start_ms` (task queued to task pod starting) had a median of
59.5 / 56.5 / 63.3 s, so the pods that did start were slow but progressing.

## Conclusion

The drain wait is not the limiting factor. All task starts, all task ends and
the last task-pod sample fall inside the first ~180 s of the window; for the
following ~3,400 s no task started, no task ended and no task pod appeared,
while 38 / 35 / 40 runs stayed `running`. That is an engine-side stall of the
`airflow-k8s` (KubernetesExecutor) setup on kind, the same family as the
2026-12-19 bug 5 (a cron window collected with runs in flight) — the drain
wait closed the collection race, not the stall.

Criterion 3 therefore stays **not met** and nothing is published. A longer
drain wait, a retry of the three repeats or a reclassification of the windows
would not be honest fixes; the next attempt is a diagnostic repeat that
captures the Airflow scheduler log, the Kubernetes events for pod creation and
the node's pod count / capacity during the stall, and a harness change only if
that names a harness cause.
