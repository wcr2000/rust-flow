# ADR-038 — RF-201 scope: no provider framework, the Airflow REST API adapter stays deferred

Status: accepted
Date: 2026-12-26
Tickets: RF-201 (PRD P1/P2 row "Providers, dynamic mapping, datasets/events,
API adapter", gate "per-capability contract tests and explicit version support")
Builds on: `docs/adr/ADR-006-api-and-auth.md`,
`docs/adr/ADR-008-tls-at-the-edge.md`,
`docs/adr/ADR-012-secrets-and-variables.md`,
`docs/adr/ADR-017-external-dataset-events.md`,
`docs/adr/ADR-018-mapping-over-a-mapped-task.md`,
`docs/adr/ADR-019-kubernetes-secret-references.md`,
`docs/adr/ADR-030-run-dataset-events.md`,
`docs/adr/ADR-035-project-permissions.md`

## Context

The PRD row RF-201 names four capabilities and one gate. Three of the four
already ship under their own requirements, and this record only points at
them:

- **Dynamic mapping** — RF-117 (`specs/RF-117-dynamic-mapping.md`,
  ADR-018).
- **Datasets and events** — RF-121 (`specs/RF-121-dataset-triggers.md`,
  ADR-017 for events from outside RustFlow, ADR-030 for the events a run
  records).
- **The integration side the PRD calls "providers"** — a task is any
  executable (RF-004) or a container or Kubernetes pod with its own image,
  memory limit and node placement (RF-120, ADR-019); credentials are
  resolved in the worker at task start from the `env`, `file` and
  `command` secret providers and from Kubernetes Secret references
  (RF-116, ADR-012, ADR-019).

"Providers" in Airflow means importable Python packages carrying hooks
and operators. RustFlow has no Python runtime — the maintainer's scope
decision on issue #34 keeps the project Rust-only, pipelines are YAML and
tasks are commands — so that meaning has nothing to attach to here.

The fourth part, an **Airflow REST API adapter**, is named as P2 in the
PRD compatibility matrix ("adapter; own API v1 initially") and as P2 work
in `specs/RF-007-cli-and-api.md`. Nothing has specified it. RustFlow's own
interface is the versioned API v1 (ADR-006) with named tokens, roles,
scopes and project allowlists (RF-105, ADR-034, ADR-035) and TLS ending
at a proxy (ADR-008). No pilot workload calls the Airflow API, and the
PRD is explicit that RustFlow does not claim drop-in Airflow
compatibility.

## Decisions

1. **No provider framework is built.** Integrations are the task's program
   or its container image; credentials come from the RF-116 secret
   providers or Kubernetes Secret references. There is no plugin ABI, no
   `rustflow provider` command and no Python import path. A future
   integration that needs more than a command belongs in the task's image,
   not in the control plane.
2. **The Airflow REST API adapter is deferred, not rejected.** It is
   picked up when a named pilot consumer lists the exact Airflow API
   endpoints and the Airflow version it calls. Until then the
   compatibility statement is: RustFlow provides its own versioned API v1
   and no Airflow REST API surface — no Airflow endpoint is aliased,
   emulated or answered by approximation.
3. **If picked up, the adapter is a separate versioned surface.** It names
   the pinned Airflow version and the exact endpoints, carries
   per-endpoint contract tests against that version (the PRD gate), and
   maps onto the same operations as `/api/v1` with the same role, scope,
   project and audit rules — never a bypass of them. An unsupported
   endpoint answers with a typed error naming the gap. It does not
   translate Airflow connection or provider concepts into RustFlow
   configuration.
4. **RF-201 is recorded as part implemented.** The row's three shipped
   parts stay owned by the specs named above; the compatibility matrix
   keeps its P2 marking for the API adapter; nothing of the row is claimed
   beyond them.

## Consequences

- The PRD row is accounted for end to end: three parts implemented under
  their own specs, one part deferred with a stated trigger. No code,
  schema, test or provenance change beyond the new spec and record.
- Compatibility claims stay truthful: the README keeps "does not claim
  drop-in Airflow compatibility" and names no Airflow endpoint.
- A pilot that needs the Airflow API has to name its endpoints first; the
  design then starts from that list instead of a speculative full-surface
  spec that would need its own versioned contract tests to mean anything.
- Deferring costs nothing today: no user, test or document refers to an
  adapter endpoint.
- Decision 2 is revisited at the next release or when a pilot asks; it is
  superseded by a new ADR, never rewritten here.
