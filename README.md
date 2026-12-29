# RustFlow

RustFlow is an independent workflow orchestrator written in Rust. It is one
binary that runs dependency graphs of tasks (any program with a command
line) on schedules, by hand, or when another pipeline updates a dataset,
with retries, logs, an API and a dashboard, on SQLite for one host or
PostgreSQL for many, using far less infrastructure than a typical Apache
Airflow deployment.

> **Status: 0.1.1, a patch release of the 0.1 pilot** ([notes](docs/releases/v0.1.1.md)).
> The rows in the table below are implemented and covered by automated tests
> (container and Kubernetes tasks against stand-in `docker` and `kubectl`
> programs; the deployment files by static checks), but none of it has run
> in production yet. RustFlow does not claim drop-in Airflow compatibility,
> and it does not run Python DAG files: pipelines are YAML, and tasks are
> commands.

RustFlow is an independent workflow orchestration project. It is not
affiliated with or endorsed by the Apache Software Foundation. Relevant
upstream material is attributed under its applicable license.

## What works today

| Area | Spec |
|---|---|
| YAML pipelines: tasks as argv commands, dependencies, validation with precise diagnostics, deterministic plans | RF-001, RF-002 |
| Durable runs, claims with fences, retries with backoff, lost-lease recovery, failure propagation | RF-003, RF-005 |
| Local process executor: no shell, clean environment, timeouts, cancel, process-group kill, output cap | RF-004 |
| Cron schedules with IANA time zones, DST policy, catchup, pause and resume; manual runs with idempotency keys | RF-006 |
| Start dates, logical intervals and explicit backfill of past fire times (`rustflow backfill`, `POST /api/v1/workflows/{name}/backfill`) | RF-102 |
| CLI (`validate`, `run`, `serve`, `worker`, `status`, `cancel`, `logs`, `export`, `prune-logs`, `prune-history`, `backfill`, `variable`, `dataset`, `token`, `db`) and a versioned HTTP API with bearer-token auth | RF-007 |
| Stored task logs with best-effort redaction and retention, run export, graph endpoints, dashboard at `/ui/` | RF-008 |
| PostgreSQL store for many hosts, next to the SQLite default | RF-101 |
| Task outputs passed between tasks as JSON; typed run parameters | RF-103, RF-111, RF-119 |
| Trigger rules, a `skipped` state, tasks allowed to fail | RF-112 |
| Standing workers with pools and draining; a crate for tasks written in Rust | RF-113 |
| Run and task concurrency limits, pipeline-level defaults | RF-115 |
| Secrets and variables resolved at task start: `env`, `file` and `command` secret providers; stored variables (`rustflow variable`, `/api/v1/variables`) | RF-116 |
| Named API tokens with roles (`viewer`, `operator`, `admin`), an optional expiry, in-place rotation, in-place role changes and renames, token scopes, per-project allowlists, immediate revocation and an audit trail (`rustflow token`, `/api/v1/tokens`, `/api/v1/audit/tokens`) | RF-105 (part 1; expiry part 2; audit part 3; rotation part 4; role change part 5; rename part 6; scopes part 7; project allowlists part 8) |
| Dynamic task mapping | RF-117 |
| Run history retention | RF-118 |
| Tasks in containers (Docker, Podman) or Kubernetes pods | RF-120 |
| Runs started when another pipeline updates a dataset, or when an external system does (`rustflow dataset update`, `/api/v1/datasets/events`) | RF-121 |
| Scheduler failover between `serve` processes | RF-130 |
| Prometheus `/metrics`, health checks, JSON logs | RF-131 |
| `rustflow db status` and `db upgrade` | RF-132 |
| Deployment files (Kubernetes, single host) and a side-by-side trial kit | RF-140 |
| Benchmark suite against Airflow (`benchmarks/`) | tooling in place; internal runs under `benchmarks/results/`, not published |

Not done yet: TLS in RustFlow itself (it ends at a proxy, ADR-008), TLS to
PostgreSQL, Kubernetes Secret volume mounts (env references ship as
`{k8s_secret: ...}`, ADR-019), an Airflow REST API adapter (deferred,
ADR-038), and published benchmark results (internal runs are kept under
`benchmarks/results/`). User accounts and SSO are out of scope: named API
tokens, with roles, scopes and per-project allowlists, are the identity
(ADRs 013, 034, 035).

See [docs/sop/RUSTFLOW_PRD.md](docs/sop/RUSTFLOW_PRD.md) for scope and
[docs/sop/RUSTFLOW_ARCHITECTURE.md](docs/sop/RUSTFLOW_ARCHITECTURE.md) for
the design.

## Documentation

- [Getting started](docs/getting-started.md)
- [Pipeline YAML reference](docs/pipeline-reference.md)
- [Operations guide](docs/operations.md)
- [Examples](examples/)
- [Deployment files](deploy/README.md)
- [Trying RustFlow next to Airflow](docs/trial/side-by-side.md)
- Behaviour specifications per feature: [`specs/`](specs/)
- [Changelog](CHANGELOG.md)

## Pipeline format

```yaml
version: 1
name: daily_etl
schedule: "0 2 * * *"
timezone: Asia/Bangkok
defaults:
  max_attempts: 3
  retry_delay_seconds: 60
tasks:
  extract:
    command: [./bin/extract, --since, "${run.logical_start}"]
    timeout_seconds: 300
  transform:
    command: [./bin/transform]
    depends_on: [extract]
  load:
    command: [./bin/load]
    depends_on: [transform]
    produces: [warehouse.orders]
```

## Quick start

```sh
cargo build --release --locked
./target/release/rustflow validate examples/daily-etl.yaml
./target/release/rustflow run examples/daily-etl.yaml      # one run in the foreground
./target/release/rustflow serve --pipelines examples       # schedules, API and dashboard on 127.0.0.1:8080
./target/release/rustflow status                            # recent runs
./target/release/rustflow logs RUN_ID
```

State lives in `--state-dir` (default `$RUSTFLOW_HOME` or `./.rustflow`).
`serve` creates an API token in `STATE_DIR/api-token` unless one is given;
every API endpoint except the health checks needs `Authorization: Bearer
TOKEN`, and the dashboard at `http://ADDR/ui/` asks for the same token. The
[getting started guide](docs/getting-started.md) goes further.

## Upstream baseline

Behavior comparisons target a pinned Apache Airflow release, recorded in
[upstream/BASELINE.md](upstream/BASELINE.md).

## Repository layout

```text
crates/          Rust workspace members (rustflow-*)
docs/            User guides; docs/trial/ for the side-by-side trial
docs/sop/        Engineering SOP, PRD, architecture, policies
docs/adr/        Architecture decision records
specs/           Behavior specifications per feature ID
legal/provenance Provenance records per feature ID
upstream/        Pinned baseline and upstream triage records
benchmarks/      Benchmark scripts and raw results
deploy/          Container image, Kubernetes and single-host files
examples/        Example pipelines
tests/           Cross-crate test suites
```

## Contributing

Read [CONTRIBUTING.md](CONTRIBUTING.md) and, if you are an AI agent,
[AGENTS.md](AGENTS.md). Security reports go through [SECURITY.md](SECURITY.md).

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
