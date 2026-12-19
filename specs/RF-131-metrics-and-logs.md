# RF-131 — Metrics and structured logs

Status: implemented
Upstream reference: none. Behavior comes from RustFlow's own requirements
(pilot hardening); no Airflow code was consulted.
Builds on: RF-007 (API, token), RF-130 (scheduler lease).

## Metrics

`GET /metrics` on every `serve` returns the Prometheus text format
(`text/plain; version=0.0.4`). It needs the API token, like every API
call except the health checks:

```yaml
# prometheus.yml
scrape_configs:
  - job_name: rustflow
    authorization:
      credentials_file: /etc/prometheus/rustflow-token
    static_configs:
      - targets: ["rustflow:8080"]
```

Series (all gauges unless noted):

| Series | Meaning |
|---|---|
| `rustflow_build_info{version}` | always 1 |
| `rustflow_store_up` | 1 if the store answers and has this build's schema |
| `rustflow_runs{state}` | runs in the store by state |
| `rustflow_task_instances{state}` | task instances by state |
| `rustflow_attempts{state}` | attempts by state |
| `rustflow_ready_oldest_age_seconds` | how long the longest-waiting `ready` task has waited to start (tasks in retry backoff are not `ready`); a sign of too few workers in a pool, or of a concurrency limit holding tasks back |
| `rustflow_attempts_ended_recent{state}` | attempts that ended in the last 5 minutes |
| `rustflow_attempts_ended_recent_seconds{state}` | their total running time (divide by the count for the mean) |
| `rustflow_schedules{paused}` | cron schedules |
| `rustflow_dataset_triggers{paused}` | dataset triggers |
| `rustflow_scheduler_leader{holder}` | 1 for the `serve` holding a current scheduler lease (RF-130) |
| `rustflow_scheduler_lease_expires_timestamp_seconds` | when that lease runs out unless renewed |
| `process_resident_memory_bytes` | this process's resident memory (Linux) |
| `process_cpu_seconds_total` (counter) | this process's CPU time (Linux) |

Every state is listed, with 0 when no row has it, so a series drops to 0
instead of disappearing.

The store's counts are read at each scrape: the counts by state scan the
`state` indexes of the run, task and attempt tables, so their cost grows
with those tables (keep history retention on, RF-118); the recent-attempt
and oldest-ready readings use indexes added for them (schema version 9).
A scrape holds the API's store connection while it runs, so scrape every
15 to 60 seconds, not more often. The readings are separate statements,
not one snapshot, so they can differ slightly from each other.

Every `serve` reports the same store-wide numbers; aggregate them with
`max` (or scrape one `serve`), not `sum`. The `process_*` series are per
process. Counts shrink when retention deletes old runs, which is why they
are gauges, not counters. Workers
have no HTTP port; their resource use is visible to the container runtime
(cgroup metrics) rather than here.

Alert suggestions: `rustflow_store_up == 0`;
`max(rustflow_ready_oldest_age_seconds) > 60` for several minutes (not
enough workers, or a limit holding tasks back); no
`rustflow_scheduler_leader` series for more than 30 seconds (no `serve` is
scheduling).

## Structured logs

`serve` and `worker` print plain lines by default. With
`RUSTFLOW_LOG_FORMAT=json` every line is one JSON object:

```json
{"ts":"2026-12-19T07:40:01.123Z","level":"info","pid":7,"msg":"scheduling: this serve (serve-host-7-a1b2c3) leads"}
```

- Each line keeps its stream (progress on stdout, notices and problems on
  stderr). `level` is `warn` for a stderr line that reports a problem (it
  says something failed, could not be done, was skipped or ignored, or is
  the final error), else `info`.
- `msg` is exactly the plain line, so searches work in both formats.
- The command's final error, if it ends with one, is a JSON line too.
  Panics are not (there should be none; Rust prints them as text).
- `text` or an empty value means plain lines; any other value is a usage
  error (exit 2).
- Other commands (`status`, `run`, `logs`, ...) always print plain output.
- Task output is not part of these logs; it is stored per attempt
  (RF-008) and read with `rustflow logs` or the API.

It is an environment variable rather than a flag so that a deployment can
set it once for every process.

## Tests

- `crates/rustflow-api/tests/rf131_metrics.rs`: token required, GET only,
  no query; counts by state after a claimed and finished attempt; ready
  wait time; the 5-minute window; leader series only while the lease is
  current; label escaping (unit test). Runs on SQLite and, with
  `RUSTFLOW_TEST_POSTGRES_URL`, PostgreSQL.
- `crates/rustflow-cli/tests/rf131_cli.rs`: a real `serve` with JSON logs
  (first line parsed for the address), `/metrics` over HTTP with and
  without the token, and an unknown log format refused.
