# RF-001 — YAML v1 pipeline schema

Status: specified, implementation in progress
Upstream reference: none. This is RustFlow's own format; it is not the
Airflow DAG file format and Airflow code was not consulted.

## Scope

A pipeline document is decoded in two layers:

1. **Syntax layer:** YAML text is parsed into a neutral document tree
   (`rustflow_dag::Value`: null, bool, integer, float, string, sequence, and
   mapping with entries kept in source order, duplicates included).
2. **Schema layer (`rustflow_dag::decode`):** the tree is checked against the
   v1 schema below and turned into a typed `PipelineSpec`. All problems are
   collected and returned together as diagnostics; decoding never stops at the
   first error and never panics.

Keeping duplicates in the tree means duplicate keys are reported by the schema
layer no matter which YAML library is used.

## Schema v1

Top level (mapping, unknown keys rejected):

| Key | Required | Type | Rules |
|---|---|---|---|
| `version` | yes | integer | must be `1`; other integers are `unsupported-version` |
| `name` | yes | string | identifier: 1–128 chars of `A-Z a-z 0-9 _ - .`, starting with a letter, digit or `_` |
| `schedule` | no | string | non-blank; cron semantics are RF-006 |
| `timezone` | no | string | non-blank; IANA validation is RF-006 |
| `tasks` | yes | mapping | at least one task; keys are task IDs (identifier rules) |

Task (mapping, unknown keys rejected):

| Key | Required | Type | Rules |
|---|---|---|---|
| `command` | yes | sequence of strings | argv, never a shell string; at least one element; program (first element) non-empty; no NUL bytes; numbers or booleans are type errors, not coerced |
| `depends_on` | no | sequence of strings | each must name a task in the same pipeline; no repeats |
| `timeout_seconds` | no | integer | ≥ 1 |
| `max_attempts` | no | integer | 1–100 |
| `env` | no | mapping | keys are env var names `[A-Za-z_][A-Za-z0-9_]*`; value is a string literal or `{from_env: NAME}` |

Secrets must not be written as literals; use `from_env` so the value is read
from the runner's environment at execution time (RF-004).

## Diagnostics

Each diagnostic has a stable kind code, a path (for example
`tasks.load.depends_on[0]`) and a human message. Kinds used by RF-001:
`unsupported-version`, `missing-field`, `unknown-field`, `invalid-type`,
`invalid-value`, `duplicate-key`, `duplicate-task-id`,
`dangling-dependency`, `duplicate-dependency`.

## Acceptance (from the PRD)

- A valid fixture is decoded (`specs/fixtures/rf001/daily_etl.yaml`).
- Invalid fields, duplicate task IDs and dangling dependencies are rejected
  with diagnostics that name the path.

## Not in this ticket

Cron and timezone semantics (RF-006), executing commands (RF-004), cycle
detection (RF-002).
