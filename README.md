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
| RF-007 and RF-008 (API/CLI, logs and dashboard) | planned |

See [docs/sop/RUSTFLOW_PRD.md](docs/sop/RUSTFLOW_PRD.md) for scope and
acceptance criteria, and [docs/sop/RUSTFLOW_ARCHITECTURE.md](docs/sop/RUSTFLOW_ARCHITECTURE.md)
for the design.

## Proposed pipeline format (not runnable yet)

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
