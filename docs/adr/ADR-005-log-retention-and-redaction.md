# ADR-005 — Log redaction, retention and the dashboard

Status: accepted for P0 (RF-008)

## Context

RF-007 stores task output in SQLite as captured. The PRD asks for best-effort
secret redaction, configurable retention and local export, and an original
dashboard. The architecture document says secrets are stored by reference
only (`from_env` variables in RF-001), env must not be logged, and log
storage should not lose data silently. P0 is a trusted operator on a private
host; there is no TLS or per-user access yet (RF-105).

## Decision

- **Redact before storing.** Output is redacted in the runner, line by line
  per stream, before it reaches the store. Every reader (CLI, API,
  dashboard, export) then sees the same redacted bytes, and nothing needs a
  second filter. The cost: the original output is gone, and a partial line
  is stored only when it ends.
- **Known values plus four ASCII patterns, no regex crate.** The task's
  resolved `from_env` values are the only values RustFlow knows are
  secret. The patterns (bearer credentials, URL passwords, sensitive
  `key=value` forms) are hand-written scanners in `rustflow-observability`,
  so no new dependency is needed. Values under 4 bytes are not matched.
- **Retention by run end time, marker instead of migration.** Pruning
  deletes an attempt's chunks and leaves one `system` chunk that says when.
  No schema change, so a rollback to RF-007 still opens the database.
  Retention is off unless `--log-retention-days` is given, so no output is
  removed by surprise; runs that need review are never pruned.
- **Export to plain files.** One JSON file and one log file per attempt,
  written with private permissions and never over an existing export.
- **Dashboard as static files embedded in the binary.** Plain HTML, CSS and
  JavaScript modules with no build step and no third-party code, served by
  the RF-007 server. The page holds no data; it calls the existing API with
  the bearer token kept in `sessionStorage`. A strict Content-Security-
  Policy allows only the server's own scripts, styles and API.

## Alternatives considered

- Redacting on read: keeps originals, but every reader must filter and an
  export or a direct database read leaks. Rejected for P0.
- A regex crate for patterns: more flexible, but a new dependency and harder
  to bound on hostile input. Rejected; patterns can be extended later.
- A `log_pruned` table: cleaner to query, but needs migration 4 and breaks
  rollback. Rejected.
- A JavaScript framework or bundler for the dashboard: faster to grow, but a
  build step, third-party code in the binary and licence review. Rejected
  for the current scope (a handful of views).
- Cookie sessions for the dashboard: would need CSRF protection and a login
  endpoint. Rejected; the bearer token keeps one auth path.

## Consequences

- Redaction is best-effort and documented as such in
  `specs/RF-008-logs-and-dashboard.md`, with its gaps listed.
- A token kept in `sessionStorage` is readable by script on the page; the
  CSP and the absence of third-party code are what protect it.
- The dashboard is unauthenticated to load but shows nothing without the
  token.
