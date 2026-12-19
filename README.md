# RustFlow

RustFlow is an independent workflow orchestrator written in Rust. The goal is a
single binary with durable local state that runs dependency graphs of tasks
(Python, SQL, shell, anything with a command line) with retries, schedules,
logs and an original dashboard, using far less infrastructure than a typical
Apache Airflow deployment.

> **Status: pre-alpha.** Nothing here is released or production-ready. The
> features below are *planned* unless a row in the compatibility matrix says
> otherwise. RustFlow does not claim drop-in Airflow compatibility.

RustFlow is an independent workflow orchestration project. It is not
affiliated with or endorsed by the Apache Software Foundation. Relevant
upstream material is attributed under its applicable license.

## What works today

| Area | Status |
|---|---|
| Cargo workspace, CI (fmt, clippy, test, cargo-deny) | in place |
| RF-001 YAML v1 pipeline schema | YAML loader, schema decoder and diagnostics implemented and tested |
| RF-002 DAG validation and deterministic plan | implemented and tested |
| RF-003 run persistence (SQLite state, run keys, claims with fences) | implemented and tested |
| RF-004 local process executor (no shell, clean env, timeout, cancel, group kill, output cap, slots; Linux/macOS) | implemented and tested |
| RF-005 retries with backoff, lost-lease recovery, failure propagation (scheduler tick) | implemented and tested |
| RF-006 cron schedules (IANA timezones, DST policy, catchup, pause/resume) and manual runs with idempotency tokens | implemented and tested |
| RF-007 CLI (`validate`, `run`, `serve`, `status`, `cancel`, `logs`) and versioned HTTP API with bearer-token auth, loopback-only by default; stored task logs | implemented and tested |
| Benchmark suite vs Airflow 3.1.7 (`benchmarks/`) | tooling, configs and CI smoke in place; **no results yet** |
| RF-008 best-effort log redaction, log retention (`serve --log-retention-days`, `prune-logs`), run export, graph endpoints and an original dashboard at `/ui/` | implemented and tested |

See [docs/sop/RUSTFLOW_PRD.md](docs/sop/RUSTFLOW_PRD.md) for scope and
acceptance criteria, and [docs/sop/RUSTFLOW_ARCHITECTURE.md](docs/sop/RUSTFLOW_ARCHITECTURE.md)
for the design.

## Pipeline format

```yaml
version: 1
name: daily_etl
schedule: "0 8 * * *"
timezone: Asia/Bangkok
tasks:
  extract:
    command: ["python", "extract.py"]
    timeout_seconds: 300
    max_attempts: 3
  transform:
    command: ["python", "transform.py"]
    depends_on: [extract]
  load:
    command: ["python", "load.py"]
    depends_on: [transform]
```

## Quick start (pre-alpha)

```sh
cargo build --release
./target/release/rustflow validate dags/daily_etl.yaml
./target/release/rustflow run dags/daily_etl.yaml          # one run in the foreground
./target/release/rustflow serve --pipelines dags           # schedules and API on 127.0.0.1:8080
./target/release/rustflow status                            # recent runs
./target/release/rustflow logs RUN_ID
./target/release/rustflow export RUN_ID --out exports      # run record and logs as files
./target/release/rustflow prune-logs --older-than-days 30  # drop old stored output
```

State lives in `--state-dir` (default `$RUSTFLOW_HOME` or `./.rustflow`).
`serve` creates an API token in `STATE_DIR/api-token` unless one is given;
every API endpoint except the health checks needs `Authorization: Bearer
TOKEN`. See [specs/RF-007-cli-and-api.md](specs/RF-007-cli-and-api.md).

`serve` also serves a dashboard at `http://ADDR/ui/` (it asks for the same
token). Task output is redacted best-effort before it is stored; see
[specs/RF-008-logs-and-dashboard.md](specs/RF-008-logs-and-dashboard.md) for
what is and is not caught.

## Upstream baseline

Behavior comparisons target a pinned Apache Airflow release, recorded in
[upstream/BASELINE.md](upstream/BASELINE.md).

## Repository layout

```text
crates/          Rust workspace members (rustflow-*)
docs/sop/        Engineering SOP, PRD, architecture, policies
docs/adr/        Architecture decision records
specs/           Behavior specifications per feature ID
legal/provenance Provenance records per feature ID
upstream/        Pinned baseline and upstream triage records
benchmarks/      Benchmark scripts and raw results
tests/           Cross-crate test suites
```

## Contributing

Read [CONTRIBUTING.md](CONTRIBUTING.md) and, if you are an AI agent,
[AGENTS.md](AGENTS.md). Security reports go through [SECURITY.md](SECURITY.md).

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
