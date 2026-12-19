# RF-150 — User documentation and examples

Status: implemented
Upstream reference: none. Written from RustFlow's own specs and code; no
Airflow documentation was copied.
Builds on: every feature spec from RF-001 to RF-140.

## Why

The specs describe behaviour precisely, one feature at a time. A new user
needs a path through them: how to start, what every pipeline key means, how
to run RustFlow for real, and examples to copy.

## What is added

- `docs/getting-started.md`: build, write, run, schedule, separate workers.
- `docs/pipeline-reference.md`: every pipeline key with type, default,
  limits and the spec that defines it; placeholders; outputs; trigger rules;
  retries; schedules; dataset triggers; pools; container tasks.
- `docs/operations.md`: processes and options, SQLite and PostgreSQL,
  backups, failover, access, monitoring, logs, upgrades, retention.
- `examples/`: eight pipelines with an index; all but the container example
  run with plain `rustflow run`.
- `README.md`: the feature table now lists what is implemented (it still
  said most of it was planned), the pipeline example no longer suggests
  Python scripts, and the docs are linked.

Two spec sentences were corrected to match the code: RF-111 now lists the
`map.` placeholders and the `dataset` trigger value, and RF-120 says that
placeholders are substituted only in `command` and literal `env` values.

## Acceptance

`crates/rustflow-cli/tests/rf150_docs.rs` checks on every CI run that:

1. every pipeline in `examples/` validates and is listed in its index;
2. every YAML pipeline in a fenced block of the user docs validates;
3. every `rustflow` command line in a fenced shell block of the user docs
   parses as an invocation;
4. the reference has a table row for every key in the schema's field lists.

Not checked automatically: prose accuracy beyond these, and the `curl`
examples.
