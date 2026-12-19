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
| `rustflow_ready_oldest_age_seconds` | how long the longest-waiting `ready` task has waited for a worker; the main sign of too few workers |
| `rustflow_attempts_ended_recent{state}` | attempts that ended in the last 5 minutes |
| `rustflow_attempts_ended_recent_seconds{state}` | their total running time (divide by the count for the mean) |
| `rustflow_schedules{paused}` | cron schedules |
| `rustflow_dataset_triggers{paused}` | dataset triggers |
| `rustflow_scheduler_leader{holder}` | 1 for the `serve` holding a current scheduler lease (RF-130) |
| `rustflow_scheduler_lease_expires_timestamp_seconds` | when that lease runs out unless renewed |
| `process_resident_memory_bytes` | this process's resident memory (Linux) |
| `process_cpu_seconds_total` (counter) | this process's CPU time (Linux) |

The store's counts are read at each scrape with a handful of indexed
`COUNT` queries, so every `serve` reports the same store-wide numbers; the
`process_*` series are per process. Counts shrink when retention deletes
old runs (RF-118), which is why they are gauges, not counters. Workers
have no HTTP port; their resource use is visible to the container runtime
(cgroup metrics) rather than here.

Alert suggestions: `rustflow_store_up == 0`;
`rustflow_ready_oldest_age_seconds > 60` for several minutes (not enough
workers in a pool); no `rustflow_scheduler_leader` series for more than
30 seconds (no `serve` is scheduling).

## Structured logs

`serve` and `worker` print plain lines by default. With
`RUSTFLOW_LOG_FORMAT=json` every line is one JSON object:

```json
{"ts":"2026-12-19T07:40:01.123Z","level":"info","pid":7,"msg":"scheduling: this serve (serve-host-7-a1b2c3) leads"}
```

- `level` is `info` for progress (what plain mode prints on stdout) and
  `warn` for problems and notices (stderr); each keeps its stream.
- `msg` is exactly the plain line, so searches work in both formats.
- Any other value of `RUSTFLOW_LOG_FORMAT` is a usage error (exit 2).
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
