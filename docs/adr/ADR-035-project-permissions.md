# ADR-035 — Per-project permissions and token project allowlists

Status: accepted (RF-105 part 8)
Date: 2026-12-24
Tickets: RF-105 (PRD P1, pilot track issue #34)
Builds on: `docs/adr/ADR-013-auth-roles-and-tokens.md`,
`docs/adr/ADR-034-token-scopes.md`, `docs/adr/ADR-006-api-and-auth.md`,
`docs/adr/ADR-008-tls-at-the-edge.md`

## Context

RF-105's last deferred line reads "users and per-project permissions".
Before part 7 the three roles were global; part 7 (ADR-034) added
route-group scopes, which are global too: a `workflows` scope reaches
every workflow and a `runs` scope every run. Nothing groups workflows for
one team, environment or tenant, so a pilot team sharing one `serve` and
state directory between two teams or two environments (production and
staging) cannot give a CI token for one of them without also letting it
trigger, pause, backfill or cancel the other's workflows.

User accounts are the other half of that line. RustFlow has no login,
session or password surface: identity is the named token, ADR-013 built
that on purpose, and the PRD row RF-105 asks for "per-project permissions"
and role boundaries, not user management. TLS and rate limiting already
sit at the proxy (ADR-008); an identity provider belongs beside them.

Pipelines are files loaded by `serve` from one directory, and the store
keys every row by the workflow name alone (`run` by `(workflow, run_key)`
and `(workflow, logical_start)`, `schedule`, `schedule`-adjacent tables,
`dataset_trigger`). Namespacing workflows inside the store would touch
every table, every key and every stored run.

## Decisions

1. **No user accounts; named tokens stay the only identity.** No user
   table, password, session or SSO login is added. A person or service
   creates one named token per device or purpose (`rustflow token create`),
   each with its own role, expiry and scopes; revoking or renaming a
   person's access is revoking or renaming those tokens. The token audit
   trail keeps `actor` as `api` or `cli` and the token `name` in the row;
   user accounts and SSO are removed from RF-105's deferred list, and an
   SSO front end would sit at the proxy beside TLS (ADR-008).

2. **A project is an optional label on a pipeline; workflow names stay
   globally unique.** The v1 pipeline schema gains an optional top-level
   key `project`: a string of 1–64 characters of `A-Z`, `a-z`, `0-9`, `_`
   or `-` (the token-name rule, `MAX_PROJECT_NAME_LEN = 64`); absent means
   `default`. Anything else is a schema diagnostic at `project` and the
   pipeline does not load, as with other schema errors (RF-001). The value
   is stored on the workflow version (`workflow_version.project`), so the
   project a run belongs to is the project of the version it ran: editing
   the YAML to another project mints a new version and the old runs keep
   theirs. There is no `project` table and no create or delete call — the
   projects that exist are the labels stored pipeline versions carry, and
   a token may allow a name before any pipeline uses it. A workflow's name
   is unchanged and still unique across all projects.

3. **A named token carries an optional `projects` allowlist.** Like
   `scopes` (ADR-034), it is fixed at creation: `POST /api/v1/tokens` takes
   an optional `projects` array of distinct project names and `rustflow
   token create` takes `--project NAME` once per name. Absent or `null`
   (API) or no `--project` (CLI) means every project; every token created
   before migration 24 and the bootstrap token is unrestricted. An empty
   array, a duplicate name, a non-string element or a name outside the rule
   is `400 invalid_request` naming `projects` (CLI exit 2); no token is
   stored and no audit row is written. Names are stored sorted, joined with
   commas in a nullable `api_token.projects` column (the rule has no
   commas), and returned as `"projects": null` or the sorted array by `GET
   /api/v1/tokens`, creation, role-change/rename responses and rotation.
   `rustflow token list` prints ` projects=A,B` after the scopes segment
   only when set; `token create` prints `, projects A,B` after any scopes
   segment and before any expiry segment. Rotation, role change, rename
   and the scopes keep the projects; changing the project list means
   issuing a new token and revoking the old one.

4. **Checks run authentication, role, scope, then project.** The first
   three are unchanged (ADR-013, ADR-034): `401`, role `403`, scope `403`,
   the scope check before routing's method and query validation. The
   project check needs the record a route names, so it runs where a handler
   has resolved it. A route that names a workflow (`/api/v1/workflows/<name>`
   and its `runs`, `pause`, `resume`, `backfill`) looks up the loaded
   pipeline; a route that names a run, task or attempt (`/api/v1/runs/<id>...`,
   `GET /api/v1/attempts/<id>/logs`) looks up the run and its workflow
   version's project. An unknown name or id stays `404` as today; a known
   record outside the token's allowlist is `403 forbidden` with the
   message `this token's projects do not allow PROJECT`, and nothing is
   performed. Listing routes filter instead of refusing: `GET
   /api/v1/workflows` returns only workflows in the allowed projects
   (possibly none) and each item carries `"project"` after `"name"`;
   `GET /api/v1/runs` without a workflow filter returns only runs of
   allowed projects, while `?workflow=NAME` naming a workflow outside the
   allowlist is `403 forbidden` naming its project.

5. **Projects bound workflows and runs; datasets, variables, workers,
   tokens and metrics stay global.** `GET /api/v1/datasets` returns only
   the triggers of allowed projects and the dataset events they produced or
   that were recorded externally (event `workflow` null); `POST
   /api/v1/datasets/events` is `403 forbidden` for a project-restricted
   token, because one event can start dataset-triggered workflows in any
   project (RF-121) and the event row records no project. An unrestricted
   token posts external events as today. Variables, worker endpoints, token
   management, the audit trail, the dashboard assets and `/metrics` are not
   project-scoped: a `variables` scope still reaches every variable.
   Per-project variables, datasets and per-object permissions are later
   work.

6. **One migration, nullable columns, no new tables. Migration 24** adds
   `project TEXT NOT NULL DEFAULT 'default'` to `workflow_version` and
   `projects TEXT` (nullable, sorted names joined with commas) to
   `api_token` on SQLite and PostgreSQL, and sets
   `LATEST_SCHEMA_VERSION = 24`. Rows written before it read `default` and
   "all projects". The token audit trail does not record projects yet, as
   it does not record scopes.

7. **The local CLI keeps reading the store directly.** `rustflow run FILE`,
   `status`, `cancel` and `logs` need no token and are not project-scoped
   (the state directory's permissions bound them, RF-007); a run created by
   `rustflow run` records its version's `project` like a `serve` run.

## Consequences

- Two teams or two environments can share one `serve` and state directory:
  each workflow YAML names its project, each automation gets a token whose
  `projects` list holds only its own, and a leaked CI token can no longer
  trigger, backfill, pause, resume or cancel another project's workflows,
  read or decide their runs, or post external dataset events.
- A project is a label on a pipeline, not a namespace: workflow names stay
  unique across projects and run, schedule and dataset-trigger keys do not
  change. Moving a pipeline between projects is editing its YAML, which
  mints a new version as any edit does (RF-001).
- External dataset events need a token unrestricted on projects.
  Variables stay shared across projects, so a project boundary does not
  separate variable values (RF-116) or the `/metrics` and worker surfaces.
- Two tokens with the same role and scopes can differ in which projects
  they reach; the role and scope tables in
  `specs/RF-105-auth-and-roles.md` remain the ceiling and the spec's
  failure table gains the project cases.
- No new dependency and no network change; the store gains two columns and
  the project check reuses the lookups handlers already do.
