# Running RustFlow next to Airflow

This guide is for a trial where RustFlow runs a few pipelines that already
run in Airflow, at the same time, on the same inputs, so the two can be
compared on real work. Airflow stays the system of record for the whole
trial: nothing here changes Airflow, its database or its DAGs.

## 1. Pick the pipelines

Pick three to five pipelines that together cover the shapes you run most:

- **A chain on a clock**: extract, transform, load, then a check, hourly or
  daily, with retries. Example: `deploy/kubernetes/pipelines/hourly-etl.yaml`.
- **Many short tasks from one list**: a mapped step over partitions,
  customers or files, then a combining step. This is where a persistent
  worker pool should differ most from a pod per task. Example:
  `deploy/kubernetes/pipelines/fan-out.yaml`.
- **A pipeline started by data**: runs when an upstream pipeline has updated
  a dataset. Example: `deploy/kubernetes/pipelines/on-new-data.yaml`.

Good candidates are pipelines whose tasks call programs or scripts that can
run outside Airflow, write to a place you can point at a trial copy, and
fail in ways you already recognise. Leave out pipelines whose task code is
mostly Python inside the DAG file using Airflow hooks: RustFlow runs
commands, not Python callables, so those need their logic moved into a
program first (see `rewriting-airflow-dags.md`).

## 2. Keep the two runs apart

The two systems must not write to the same tables or files.

- Point the RustFlow copy at a separate target: a trial schema, a suffixed
  table name, a separate bucket prefix. Pass it as a pipeline `param` or an
  `env` value so the same command serves both.
- Read the same inputs. Reading twice is usually safe; check that a source
  does not move or delete what it hands out (queues, "process once" folders).
- Give RustFlow its own credentials, read-only on the source where you can.
- Do not let RustFlow trigger anything Airflow listens to, and the other way
  round.

## 3. Deploy

Use the Kubernetes kit in `deploy/kubernetes/` (or a single host for a first
look); see `deploy/README.md`. Size the workers for the pipelines you picked:
the kit starts 2 workers × 8 slots.

Before you add a pipeline to the trial, check it on your own machine with
the `rustflow` binary:

```sh
rustflow validate my-pipeline.yaml
rustflow run my-pipeline.yaml --param window_minutes=60
```

`rustflow run` executes the run in the foreground of that one command, with
a local store, so it only shows that the file and its commands work.
`${run.logical_start}` and `${run.logical_end}` are empty in a manual run;
if a program needs an interval, give it as a parameter too.

Once the pipeline is in the deployment, start a run on the workers through
the API, then read it back:

```sh
curl -sS -X POST -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -d '{"params":{"window_minutes":60}}' \
  https://rustflow.example.internal/api/v1/workflows/hourly_etl/runs
curl -sS -H "Authorization: Bearer $TOKEN" \
  https://rustflow.example.internal/api/v1/runs/RUN_ID/tasks
```

A run that succeeds and produces a dataset starts the pipelines that wait on
it, as a scheduled run would.

## 4. What to compare

Collect the same numbers from both systems over the same window, at least a
full week so daily and weekly peaks are in it.

| Question | RustFlow | Airflow |
|---|---|---|
| Did the runs succeed? | `GET /api/v1/runs?workflow=NAME`, `rustflow_runs{state=...}` | DAG run states |
| Did the outputs match? | your row counts and checksums on the trial target | the same on the production target |
| How long did tasks take? | per attempt: `started_at` and `ended_at` from `GET /api/v1/runs/RUN_ID/tasks` | task instance durations |
| How long did ready tasks wait to start? | no per-task figure yet; `rustflow_ready_oldest_age_seconds` shows the oldest waiting task at each scrape | time from queued to running |
| How long from schedule to finish? | `ended_at` minus `logical_end`, from the API | DAG run end minus data interval end |
| What did it cost to run? | CPU and memory of the `serve` and `worker` pods from the cluster's container metrics | the same for scheduler, webserver, triggerer, workers and task pods |
| What happened on failure? | retries, `allow_failure`, scheduler failover (delete the leading `serve` pod once) | the same events |

For durations, export the per-attempt times from the API and work out the
median and the 95th percentile over the window; the metrics give only
5-minute totals (`rustflow_attempts_ended_recent_seconds` over
`rustflow_attempts_ended_recent` is a mean). Write the numbers down with the
date, the pipeline versions and anything unusual (a source outage, a
deploy). Compare medians and the 95th percentile, not single runs.

## 5. When the trial is done

Decide on criteria before you start, for example:

- every trial pipeline matched Airflow's output on every run, or each
  difference is explained;
- no run was lost or ran twice, including across a scheduler failover and a
  worker restart;
- schedule-to-start latency and resource use are at or below Airflow's for
  the same pipelines;
- the team that owns each pipeline can read a failure in RustFlow's logs and
  re-run it.

## 6. Stopping or rolling back

RustFlow only ever wrote to its own trial targets and its own store, so
stopping the trial is:

```sh
kubectl delete -k deploy/kubernetes
kubectl delete -k deploy/kubernetes/upgrade
kubectl -n rustflow delete secret rustflow
```

then dropping the trial targets and the RustFlow database. The namespace is
left for whoever owns it. Airflow carries on
unchanged throughout.
