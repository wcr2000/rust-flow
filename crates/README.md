# Crates

| Crate | Responsibility | Roadmap |
|---|---|---|
| rustflow-core | IDs, clock, task/run/attempt state machines | RF-003 |
| rustflow-dag | schema, validation, topological plan, cron expression parsing | RF-001, RF-002, RF-006 |
| rustflow-storage | SQLite store: migrations, runs, tasks, attempts, claims, events, schedule state | RF-003, RF-006 |
| rustflow-scheduler | retry policy and backoff, lease reconciliation, failure propagation, run aggregation, TZif timezones, cron fire times, schedule evaluation, pause/resume, manual runs | RF-005, RF-006 |
| rustflow-executor | local subprocess lifecycle: spawn, timeout, cancel, group kill, output capture, slots | RF-004 |
| rustflow-api | versioned HTTP endpoints, auth | RF-007 |
| rustflow-cli | `rustflow` binary | RF-007 |
| rustflow-observability | tracing, metrics, redacted logs | RF-008 |

`rustflow-worker` and `rustflow-compat` from the architecture document are P1/P2
and will be added when that work starts.
