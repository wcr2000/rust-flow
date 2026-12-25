# RF-201 — Providers, dynamic mapping, datasets/events and the API adapter

Status: part implemented — dynamic mapping (RF-117), datasets and events
(RF-121), container and Kubernetes task mode (RF-120) and the secret
providers (RF-116) ship in their own specs; no provider framework is
planned and the Airflow REST API adapter is deferred per
`docs/adr/ADR-038-rf201-scope-providers-and-api-adapter.md`.
Upstream reference: none. Behavior comes from RustFlow's own requirements
(the PRD RF-201 row and the architecture note on `rustflow-compat`); no
Airflow code, docs, issues or tests were consulted.
Builds on: RF-004 (executor), RF-116 (secrets), RF-117 (mapping),
RF-120 (containers), RF-121 (datasets).
Design record: `docs/adr/ADR-038-rf201-scope-providers-and-api-adapter.md`.

## The PRD row, part by part

| Part of the row | What RustFlow has | Where it is specified |
|---|---|---|
| Dynamic mapping | a task maps over a list produced at run time, with a level of nesting and a cap on concurrent mapped tasks | RF-117, ADR-018 |
| Datasets and events | a run starts when another pipeline updates a dataset (the event from inside RustFlow) or when an external system posts one; a run records the events that started it | RF-121, ADR-017, ADR-030 |
| "Providers" (integrations) | a task is any executable, or a container or Kubernetes pod with its own image, memory limit and node placement; credentials come from the `env`, `file` and `command` secret providers or Kubernetes Secret references, resolved in the worker at task start | RF-004, RF-120, RF-116, ADR-012, ADR-019 |
| API adapter (Airflow REST API) | not provided; deferred until a pilot names the endpoints and Airflow version it calls (P2 in the compatibility matrix) | ADR-038, decision 2 |

There is no provider framework: no plugin ABI, no `rustflow provider`
command, no Python import path. An integration that is more than a command
belongs in the task's image.

## What the deferred adapter would be

- A separate versioned surface that names the pinned Airflow version and
  the exact endpoints it serves, with per-endpoint contract tests against
  that version — the PRD gate ("per-capability contract tests and explicit
  version support").
- Each endpoint maps onto the same operations as `/api/v1` and obeys the
  same token, role, scope, project and audit rules (RF-105); it is not a
  bypass of them.
- An endpoint outside the named set answers with a typed error naming the
  gap, not an approximation.
- It does not translate Airflow connection or provider concepts into
  RustFlow configuration.

## Failure cases

| Case | What happens |
|---|---|
| a task needs an integration that Airflow would ship as a provider | it is written into the task's program or image; the control plane holds no credentials and loads no third-party code |
| a caller sends a request to an Airflow REST path | `404` from the API — no Airflow path is aliased, emulated or answered by approximation (ADR-038, decision 2) |
| a pilot names the Airflow endpoints and version it calls | the deferral is revisited; a new ADR supersedes decision 2 of ADR-038 before any endpoint is served |
| the adapter is later built and an endpoint is not in its named set | a typed error naming the gap; no silent partial answer (ADR-038, decision 3) |

## Not in this change

- No code, schema, migration, API route or test: this file and ADR-038
  record scope only.
- No change to the PRD compatibility matrix: the API adapter keeps its P2
  marking.
- No Airflow endpoint, connection type or provider name is introduced
  anywhere in RustFlow.

## Acceptance

- [x] Every part of the PRD RF-201 row points to a spec that ships it or to
  an explicit deferral — the table above and ADR-038, decision 2.
- [x] The "providers" part is recorded as no provider framework, with the
  integration and credential mechanisms that stand in for it — ADR-038,
  decision 1, and the RF-116 / RF-120 / RF-004 specs it names.
- [x] No Airflow REST API endpoint is aliased and the README keeps its
  "does not claim drop-in Airflow compatibility" statement — this file,
  ADR-038 and `README.md`.
- [x] `legal/provenance/RF-201.yaml` records that nothing upstream was
  consulted and no code was derived.
