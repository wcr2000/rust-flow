# RF-001 — YAML v1 pipeline schema

Status: implemented
Upstream reference: none. This is RustFlow's own format; it is not the
Airflow DAG file format and Airflow code was not consulted.

## Scope

A pipeline document is decoded in two layers:

1. **Syntax layer (`rustflow_dag::parse_yaml`):** YAML text is parsed into a
   neutral document tree (`rustflow_dag::Value`: null, bool, integer, float,
   string, sequence, and mapping with entries kept in source order, duplicates
   included). `rustflow_dag::load_pipeline` runs both layers.
2. **Schema layer (`rustflow_dag::decode`):** the tree is checked against the
   v1 schema below and turned into a typed `PipelineSpec`. All problems are
   collected and returned together as diagnostics; decoding never stops at the
   first error and never panics.

Keeping duplicates in the tree means duplicate keys are reported by the schema
layer no matter which YAML library is used.

## YAML syntax rules

The syntax layer uses the `yaml-rust2` event parser (MIT OR Apache-2.0) and
builds the tree itself, so these rules are RustFlow's, not the library's:

- Exactly one document. An empty document, a null document and a second
  document are syntax errors.
- Untagged plain scalars resolve with the YAML 1.2 core schema: `null`, `~`
  and empty are null; `true`/`false` (three spellings each) are booleans;
  decimal, `0o` and `0x` integers are integers (a decimal too large for i64 is
  a float); decimal and exponent forms, `.inf` and `.nan` are floats.
  Everything else, including `yes`, `no`, `on` and `off`, is a string.
  Quoted and block scalars are always strings.
- Only standard `!!` tags are accepted (`str`, `int`, `float`, `bool`, `null`,
  `seq`, `map`), and a tagged scalar must match its tag.
- Mapping keys are taken as written, so `1:` is the key `"1"`. A collection
  used as a key is an error.
- Anchors and aliases are rejected, so one value can never appear twice by
  reference and a small file can never expand into a large tree.
- Input is limited to 1 MiB (`MAX_YAML_BYTES`) and nesting to 64 levels
  (`MAX_YAML_DEPTH`).

Because numbers stay numbers, `command: [sleep, 5]` is an `invalid-type` error
at `command[1]`; argv entries must be quoted when they look like numbers.

## Schema v1

Top level (mapping, unknown keys rejected):

| Key | Required | Type | Rules |
|---|---|---|---|
| `version` | yes | integer | must be `1`; other integers are `unsupported-version` |
| `name` | yes | string | identifier: 1–128 chars of `A-Z a-z 0-9 _ - .`, starting with a letter, digit or `_` |
| `schedule` | no | string | non-blank cron expression (RF-006) |
| `timezone` | no | string | IANA name, needs `schedule`; default UTC (RF-006) |
| `catchup` | no | boolean | needs `schedule`; default false (RF-006) |
| `tasks` | yes | mapping | at least one task; keys are task IDs (identifier rules) |

Task (mapping, unknown keys rejected):

| Key | Required | Type | Rules |
|---|---|---|---|
| `command` | yes | sequence of strings | argv, never a shell string; at least one element; program (first element) non-empty; no NUL bytes; numbers or booleans are type errors, not coerced |
| `depends_on` | no | sequence of strings | each must name a task in the same pipeline; no repeats |
| `timeout_seconds` | no | integer | ≥ 1 |
| `max_attempts` | no | integer | 1–100 |
| `retry_delay_seconds` | no | integer | 0–86400; base delay before the first retry (added by RF-005) |
| `idempotent` | no | boolean | default `false`; whether running the task twice is harmless (added by RF-005) |
| `env` | no | mapping | keys are env var names `[A-Za-z_][A-Za-z0-9_]*`; value is a string literal or `{from_env: NAME}` |

Secrets must not be written as literals; use `from_env` so the value is read
from the runner's environment at execution time (RF-004).

## Diagnostics

Each diagnostic has a stable kind code, a path (for example
`tasks.load.depends_on[0]`) and a human message. Kinds used by RF-001:
`unsupported-version`, `missing-field`, `unknown-field`, `invalid-type`,
`invalid-value`, `duplicate-key`, `duplicate-task-id`,
`dangling-dependency`, `duplicate-dependency`, and `syntax` for YAML text
problems. A `syntax` diagnostic has an empty path and a message that starts
with the line and column.

## Tests

- `crates/rustflow-dag/tests/rf001_schema.rs`
- `crates/rustflow-dag/tests/rf001_yaml.rs`

## Acceptance (from the PRD)

- A valid fixture is decoded (`specs/fixtures/rf001/daily_etl.yaml`).
- Invalid fields, duplicate task IDs and dangling dependencies are rejected
  with diagnostics that name the path.

## Not in this ticket

Cron and timezone semantics (RF-006), executing commands (RF-004), cycle
detection (RF-002).
