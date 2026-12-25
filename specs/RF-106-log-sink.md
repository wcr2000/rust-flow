# RF-106 — Log sink

Status: implemented — the log sink ships here
(`docs/adr/ADR-025-log-sink.md`); structured logs and `/metrics` per
`specs/RF-131-metrics-and-logs.md`, log retention and export per
`specs/RF-008-logs-and-dashboard.md`, and run history retention per
`specs/RF-118-history-retention.md`.
Upstream reference: none. Behavior comes from RustFlow's own requirements
(PRD RF-106, architecture log-sink note); no Airflow code was consulted.
Builds on: RF-131 (log lines), RF-007 (`serve`, `worker`).
Design record: `docs/adr/ADR-025-log-sink.md`.

## Why

`serve` and `worker` print one line per event to stdout or stderr, which a
container runtime or systemd collects. On a host without a node-level
collector those lines stay there. The log sink sends a copy of every such
line to a UDP syslog collector.

## Configuration

`RUSTFLOW_LOG_SINK` is read once at startup by `serve` and `worker`, next
to `RUSTFLOW_LOG_FORMAT`:

```sh
RUSTFLOW_LOG_SINK=udp://127.0.0.1:5140 rustflow serve --pipelines dags
RUSTFLOW_LOG_SINK=udp://logs.internal:5514 RUSTFLOW_LOG_FORMAT=json rustflow worker
```

| Value | What happens |
|---|---|
| unset or empty | no sink; nothing is sent |
| `udp://HOST:PORT` | every printed line is also sent to that address; HOST is a name or an address, resolved once at startup, first address used |
| anything else | the command refuses to start: usage error (exit 2) naming `RUSTFLOW_LOG_SINK` |

The setting is not a flag and not part of a pipeline file: a deployment
sets it once for the process, like the log format. Other commands (`run`,
`status`, `logs`, ...) ignore it and send nothing — their output is plain
and not a process log.

## What is sent

Each line is one UDP datagram: an RFC 5424 syslog message whose MSG is the
same text as the printed line.

```
<14>1 2026-12-22T18:00:00.000Z - rustflow 7 - - {"ts":"2026-12-22T18:00:00.000Z","level":"info","pid":7,"msg":"listening on 127.0.0.1:8080"}
<12>1 2026-12-22T18:00:01.500Z - rustflow 7 - - step failed
```

| Field | Value |
|---|---|
| PRI | facility 1 (user) × 8 + severity: 14 for informational, 12 for warning |
| VERSION | 1 |
| TIMESTAMP | the line's own time (`ts`), RFC 3339 in UTC |
| HOSTNAME | `-` (nil) |
| APP-NAME | `rustflow` |
| PROCID | the process id |
| MSGID, STRUCTURED-DATA | `-` (nil) |
| MSG | the line as printed: the JSON object with `RUSTFLOW_LOG_FORMAT=json`, else the plain line |

A line is a warning (`warn`) when it is the same line the JSON format
marks `"level":"warn"`: a stderr line that reports a problem. All other
lines are informational. The content is exactly what stdout/stderr got —
the sink adds no fields and no labels (RF-131).

The sink does not carry task output: that is stored per attempt and read
with `rustflow logs`, the API or the dashboard (RF-008).

## Failure cases

| Case | What happens |
|---|---|
| `RUSTFLOW_LOG_SINK` is not `udp://HOST:PORT` | startup fails with a usage error (exit 2) naming the variable; nothing runs |
| HOST has no port or does not resolve | startup fails with a usage error naming `RUSTFLOW_LOG_SINK` |
| the UDP socket cannot be opened | startup fails with a usage error naming `RUSTFLOW_LOG_SINK` |
| the sink is down or unreachable | datagrams are dropped; the command and its printed lines are unaffected |
| the socket's send buffer is full | that datagram is dropped (non-blocking send); the line is still printed |
| the message would exceed 65,507 octets | it is not sent; the line is still printed |
| UDP loss, duplication or reordering | possible; the sink is best effort and promises no delivery |

## Not in this change

- Task output in the sink, and a sink for commands other than `serve` and
  `worker`.
- TCP, TLS, syslog over TCP, batching, retries or a local spool; a
  hostname in the syslog header; choosing the facility or format.
- A flag or pipeline field for the sink, or reading the sink from the
  store.

## Tests

- `crates/rustflow-observability/src/sink.rs`: unit tests of the syslog
  header (facility, severity, NILVALUE fields) and of refused sink values.
- `crates/rustflow-observability/tests/rf106_log_sink.rs`: a real UDP
  collector on the loopback interface receives the info and warning
  datagrams with the exact text; an oversized line is dropped; a sink
  whose port nobody listens on never panics.
- `crates/rustflow-cli/tests/rf106_cli.rs`: a real `serve` with
  `RUSTFLOW_LOG_FORMAT=json` and a loopback sink still prints the JSON
  line on stdout, and the same text arrives as a syslog datagram; a bad
  `RUSTFLOW_LOG_SINK` on `worker` exits 2 and names the variable.
