# Rewriting an Airflow DAG as a RustFlow pipeline

RustFlow pipelines are YAML files. Each task runs a command (a process on a
worker, or a container with `runtime: container`); there is no Python inside
the scheduler. Rewriting a DAG means moving each task's work into a program
that can run on its own, then describing the order and policies in YAML.

## Concepts side by side

| Airflow | RustFlow |
|---|---|
| DAG | pipeline file (`name`, `version: 1`) |
| `schedule` (cron) | `schedule` (5-field cron) and `timezone` |
| `catchup`, `max_active_runs` | the same keys |
| `params` | `params` with a type, default and limits, used as `${params.NAME}` |
| `data_interval_start` / `_end` | `${run.logical_start}` / `${run.logical_end}` (Unix milliseconds) |
| `BashOperator` | a task with `command: [sh, -c, '...']` |
| `PythonOperator` | a task whose `command` runs your script, e.g. `[python3, jobs/load.py]`, in an image that has Python and the script |
| `KubernetesPodOperator` | `runtime: container` with `image`, `resources`, `node_selector` (RF-120) |
| `>>` dependencies | `depends_on: [...]` |
| `trigger_rule` | `trigger_rule`: `all_success`, `all_done`, `one_failed`, `all_failed`, `none_failed`, `one_success` |
| `retries`, `retry_delay` | `max_attempts` (counts the first try), `retry_delay_seconds` |
| `execution_timeout` | `timeout_seconds` |
| `default_args` | `defaults` |
| pools, queues | worker `pool` names; a worker serves the pools given by `--pool` (RF-113) |
| `max_active_tis_per_dag` | `max_concurrency` on a task |
| XCom | a task writes JSON to `$RUSTFLOW_OUTPUT_FILE`; later tasks read it as `${output.TASK}` or `${output.TASK.field}` (RF-111) |
| dynamic task mapping (`expand`) | `map: { over: TASK, path: KEY }` with `${map.item}` (RF-117) |
| Datasets / Assets | `produces: [...]` on a task and `trigger: { datasets: [...] }` on a pipeline (RF-121) |
| Connections, Variables | `env` values; secrets come from the worker's environment with `from_env` (add the variables to the worker Deployment's `env`) |

The specs in `specs/` give the exact rules for each key.

## Steps for one DAG

1. List the tasks, their order, retries, timeouts and trigger rules.
2. For each task, find the code it runs. Shell commands carry over as they
   are. Python callables and hook calls move into a script or program with
   arguments for the interval and parameters.
3. Write the pipeline file, starting from the closest example in
   `deploy/kubernetes/pipelines/`.
4. `rustflow validate FILE` until it passes.
5. `rustflow run FILE --param ...` on your machine against the trial target
   and compare the output with Airflow's. A manual run has no logical
   interval, so pass the interval as a parameter when the program needs one.
6. Add it to the trial's pipeline directory (the ConfigMap in Kubernetes).

## What does not carry over

- Sensors. Use `trigger: { datasets: [...] }` when the upstream is another
  RustFlow pipeline; otherwise a task that checks and fails, with retries,
  waits in the same way.
- Callbacks (`on_failure_callback` and the like). Use `allow_failure` and a
  final task with `trigger_rule: one_failed` that sends the alert.
- Branching operators. Use `trigger_rule` and tasks that exit 0 when there is
  nothing to do.
- Code that reads Airflow's own metadata database or its REST API.
