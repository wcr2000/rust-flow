# ADR-025 — Ship the processes' log lines to a UDP syslog sink

Status: accepted (RF-106 log sink)
Date: 2026-12-22
Tickets: RF-106 (PRD P1)
Builds on: `specs/RF-131-metrics-and-logs.md` (JSON log lines),
`docs/adr/ADR-005-log-retention-and-redaction.md`

## Context

`serve` and `worker` print one line per event (RF-131): a plain line, or a
JSON object carrying `ts`, `level`, `pid` and `msg`. A container runtime or
systemd reads those streams, so a deployment with a node-level collector
already has them. PRD RF-106 also lists *log sinks* — and RF-008 left "log
shipping to external sinks" out of scope — so on a host without such a
collector an operator has no way to move these lines to a central place.

Task output is different: it is stored per attempt (RF-008), redacted and
bounded, and read with `rustflow logs`, the API or the dashboard. Only the
processes' own short event lines are at stake here.

## Decisions

1. **One environment variable, `RUSTFLOW_LOG_SINK`, read at startup.**
   `serve` and `worker` read it in the same place as `RUSTFLOW_LOG_FORMAT`
   (RF-131). The value is `udp://HOST:PORT`: HOST is a name or an address,
   resolved once at startup (first address used), PORT is 1–65535. Unset
   or empty means no sink. Any other value is a usage error (exit 2)
   naming `RUSTFLOW_LOG_SINK`, like an unknown log format.

2. **Every line, sent once, in RFC 5424 form.** Each line `serve` or
   `worker` prints is also sent as one UDP datagram:

   ```
   <14>1 2026-12-22T18:00:00.000Z - rustflow 7 - - {"ts":"2026-12-22T18:00:00.000Z","level":"info","pid":7,"msg":"listening on 127.0.0.1:8080"}
   ```

   PRI is facility 1 (user) times 8 plus the severity: 4 (warning) for a
   line whose JSON `level` is `warn`, 6 (informational) for every other
   line. HOSTNAME, MSGID and STRUCTURED-DATA are the NILVALUE `-`,
   APP-NAME is `rustflow`, PROCID is the process id. MSG is the same text
   as the printed line: the JSON object in JSON mode, the plain line
   otherwise. TIMESTAMP is the line's own `ts`. One format, chosen once.

3. **Best effort: never block, never fail the command.** The socket is
   non-blocking and connected; a send error (socket buffer full, sink
   down, no route) is ignored here, not printed. Nothing is queued or
   retried, so a slow or dead sink cannot stall `serve` or `worker`.
   Delivery is not promised: UDP may drop, duplicate or reorder datagrams.
   A message longer than 65,507 octets (the IPv4 UDP payload limit)
   including its header is not sent; the local line is still printed.

4. **The formatting and the socket live in `rustflow-observability`.**
   `rustflow_observability::sink` holds `syslog_message` (pure) and
   `LogSink::open`/`line`; `rustflow-cli`'s `log` module only opens the
   sink in `configure` and calls `line` for each printed line. The crate
   has no dependencies and its tests run on any OS, so the format and the
   real UDP datagrams are tested without a Unix-only crate; `rustflow-cli`
   gains an internal workspace dependency on it.

5. **Out of scope.** Task output in the sink; TCP, TLS, syslog over TCP,
   batching or spooling; any sink for commands other than `serve` and
   `worker` (`run`, `status`, `logs` keep plain output and send nothing);
   configuring the sink from a flag or the pipeline files; a hostname in
   the syslog header.

## Consequences

- An operator on a host without a log collector can ship `serve` and
  `worker` event lines to any syslog-capable collector by setting one
  variable; nothing changes when it is unset.
- A misconfigured value fails at startup (exit 2) instead of silently
  shipping nothing; after startup the sink is invisible to the command.
- The sink carries the same text as stdout/stderr, including the JSON
  object in JSON mode; it does not add fields or new labels, so the
  existing rules about no secrets in these lines still hold (RF-131).
- Every printed line costs one non-blocking `send` when a sink is set.
- No new dependency and no schema change.
