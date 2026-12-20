# ADR-012 — Secrets and variables resolved at task start

Status: accepted (RF-116)
Date: 2026-12-20
Tickets: #28 (RF-116)
Builds on: `docs/adr/ADR-002-sqlite-state-and-claims.md`,
`docs/adr/ADR-004-local-process-execution.md`,
`docs/adr/ADR-005-log-retention-and-redaction.md`,
`docs/adr/ADR-006-api-and-auth.md`

## Context

Pipelines need credentials and non-secret configuration (DB passwords,
webhook URLs, thresholds), and today `env` offers only literals and
`{from_env: NAME}` from the runner's own environment. Reading a secret at
pipeline load or schedule time would make parsing depend on the secret
source and spread values into long-lived processes and the store. Issue #28
asks for secret references resolved by the worker when the task starts,
pluggable providers configured outside pipelines, stored non-secret
variables, and redaction of every resolved secret.

## Decisions

1. **Two new `env` reference forms, same place as `from_env`.**
   `{secret: "provider:name"}` / `{secret: "provider:name#field"}` and
   `{variable: NAME}`. A reference mapping holds exactly one of `from_env`,
   `secret`, `variable`. The schema validates only the reference grammar
   (`provider` 1–32 of `[a-z][a-z0-9_-]*`, `name` 1–256 of
   `[A-Za-z0-9_./-]`, optional `field` 1–64 of `[A-Za-z0-9_.-]`; variable
   names 1–64 of `[A-Za-z0-9_-]`); nothing is looked up at validate or
   schedule time. Placeholders are not substituted inside references.
2. **Three providers, configured only in server configuration.**
   `env` is built in and reads the worker's own environment. `file` reads a
   file under `RUSTFLOW_SECRETS_DIR`. `command` runs the executable named by
   `RUSTFLOW_SECRET_COMMAND` with the secret name as its only argument and
   no shell. Both settings are read by the process that runs tasks (`serve`,
   `worker`, `run`); an invalid setting refuses to start. The provider
   trait stays internal; more providers can be added without changing
   pipeline syntax.
3. **One value rule for `#field`.** Without a field the resolved text is the
   value; with a field the text must be a JSON object and the named string
   member is the value. File content is used verbatim; command stdout loses
   trailing line breaks. Command helpers are bounded (30 s, 64 KiB stdout,
   nonzero exit/signal fails). `env:RUSTFLOW_DATABASE_URL` always fails, as
   `from_env` does.
4. **Resolution belongs to the worker and the attempt, never the
   scheduler.** After claim, before process start, the worker resolves each
   reference. Failure fails the attempt before any process starts and follows
   RF-005; the message names the task variable and the reference, never a
   value. Nothing resolved is stored, snapshotted, returned by the API or
   logged. Values are resolved again on every attempt.
5. **Resolved secrets join the attempt's redaction set.** Every resolved
   secret value at least 4 bytes long (RF-008 threshold) is added before the
   process starts, including the whole resolved text when a field was
   selected. Variables are non-secret and are not added.
6. **Variables live in the store, not in pipelines.** A new `variable` table
   holds name/value; a `variable_audit` table records each set or delete
   (name, time, actor, old and new value — variables are non-secret).
   Authenticated mutation endpoints and `rustflow variable` commands manage
   them. `{variable: NAME}` is read at task start; a missing variable fails
   the attempt.
7. **Increments ship separately.** Part 1 (schema and diagnostics; a task
   using either reference fails before starting, so nothing is silently
   skipped) is this change. Part 2 adds providers, resolution and
   redaction. Part 3 adds the variable store, audit, API and CLI. Until
   parts 2–3 ship, the pipeline reference says the references are accepted
   but not yet resolved.

## Consequences

- Pipeline files carry references only; rotation happens in the provider or
  the variable store without editing pipelines or recreating schedules.
- Secret values exist only in the task process environment and the
  attempt's redaction rules; store backups and the API never hold them.
- A bad provider configuration or missing secret fails attempts visibly
  rather than at validate time; `validate` stays offline and deterministic.
- `from_env` is unchanged; pipelines using it keep working. The empty
  reference mapping diagnostic moves from `<path>.from_env` to `<path>`
  because there are now three possible keys (one existing test updated).
- Part 2 adds no schema migration; part 3 adds one.
