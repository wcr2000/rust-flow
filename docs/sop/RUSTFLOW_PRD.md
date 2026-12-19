# RustFlow — Product Requirements Document
Version 1.0.0 | Status: proposed | Project name subject to clearance

## Problem and mission
Apache Airflow deployments can be resource-intensive and operationally complex, depending on executor and workload. Build an independent Rust-native workflow orchestrator to reduce infrastructure demands and simplify deployment while preserving clearly defined workflow behaviors. Do not assume Rust alone reduces task runtime. No enterprise feature gating; Apache-2.0 for original core, subject to LICENSE_POLICY.

## Personas / jobs to be done
- Data engineer: schedule Python/SQL/CLI ETL, dependencies, retries and logs, rerun safely.
- Platform engineer: operate small deployments, monitor failure, upgrade and recover.
- AI engineer: orchestrate model/API jobs with bounded concurrency and observable cost/time; no model framework required.
- Migration owner: assess DAG compatibility, shadow-run and switch without data loss.

## MVP target and non-goals
Local single-node execution, single Rust binary plus SQLite state and original lightweight dashboard, no mandatory Redis/Celery/Python core. Task-specific runtimes still required. Trusted operator on private host; no anonymous public API or multi-tenant untrusted workloads. No claim of drop-in Airflow compatibility, arbitrary DAG import, full provider parity, HA, exactly-once side effects or universal performance wins. Pin target Airflow version during Phase 0. Full ecosystem interoperability is long-term.

## P0 functional requirements
| ID | Requirement | Acceptance (minimum) |
|---|---|---|
| RF-001 | YAML v1 pipeline schema, commands as argv, optional env refs | valid fixture parsed; invalid fields, duplicate task IDs, dangling dependencies rejected with diagnostics |
| RF-002 | DAG validation and planning | deterministic topological plan; reject cycles incl self-loop; independent branches eligible concurrently; downstream waits for all prerequisites |
| RF-003 | Run persistence and state transitions | SQLite migrations; unique run key; restart retains config snapshot, task state and attempt IDs; conflicting claims rejected |
| RF-004 | Local executor | direct subprocess (no implicit shell), bounded parallelism, exit status, timeout, process cleanup, structured stdout/stderr; documented OS scope |
| RF-005 | Retry and recovery | bounded attempts/backoff, nonzero exit triggers retry, final failure propagates upstream_failed, crash reconciles lease with fencing; unknown external effect flagged |
| RF-006 | Cron/manual runs | UTC default, explicit IANA timezone, documented DST policy and no silent duplicate schedule, manual idempotency token; pause/resume prevents new schedules |
| RF-007 | CLI + minimal API | validate, serve, run, status, cancel, logs; API versioned with typed errors; safe loopback binding and authenticated mutation |
| RF-008 | Logs and dashboard | original UI shows DAG list, graph/state, attempts, timing, failure, paged logs; secrets redacted best-effort; retention and local export configurable |

Acceptance uses real tests, not checklist declarations. P0 UI must not clone Airflow branding/layout. Scheduler uses durable timestamps; cron default catchup off, missing intervals reported. Command arguments must be explicit; bash available only via explicit configured shell invocation.

## P1 / P2
| ID | Feature | Gate |
|---|---|---|
| RF-101 | PostgreSQL storage & separate workers | concurrent claims/fencing, heartbeat, crash and network partition tests |
| RF-102 | Backfill, catchup, logical date/data interval | pinned upstream fixture semantics incl DST, unique historical keys, dry-run, bounded parallelism |
| RF-103 | XCom-like small task outputs | bounded size, per-attempt, readable by declared downstream tasks only. (Python SDK/importer dropped 2026-12-19: RustFlow is Rust-only, see #34) |
| RF-104 | Sensors, branching/trigger rules | versioned semantics, timeout/retry, no busy looping |
| RF-105 | Auth, RBAC, secrets, audit | per-project permissions, secret redaction, session/token revocation, test role boundaries |
| RF-106 | Observability, log sinks and retention | structured logs, metrics, configurable retention and export, no sensitive labels |
| RF-107 | HA/failover | fencing/lease and database failure trials; no duplicate committed state |
| RF-201 | Providers, dynamic mapping, datasets/events, API adapter | per-capability contract tests and explicit version support |
| RF-202 | Autoscaling and advanced deployment | backlog/worker metrics, safe scale down/drain, cost controls |

## Compatibility matrix (initial)
All statuses below are planned, not implemented. Record exact version and test per feature as work progresses.
| Capability | Initial target | Limitation |
|---|---|---|
| DAG dependencies | P0 | YAML own schema, all-success initially |
| PythonOperator-like scripts | P0 | subprocess not native operator |
| Bash scripts | P0 | explicit executable and argv |
| Cron & manual runs | P0 | compare logical semantics later |
| Retry / timeout | P0 | documented behavior, not all trigger rules |
| XCom / task outputs | P1 | bounded metadata, object refs for large data |
| Backfill / catchup | P1 | explicit versioned interval rules |
| Sensors / providers / dynamic task mapping | P1–P2 | subset only |
| Airflow REST API | P2 | adapter; own API v1 initially |

## Proposed user experience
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
```sh
rustflow validate daily_etl.yaml
rustflow serve --config rustflow.toml
rustflow run daily_etl.yaml
rustflow status <run-id>
rustflow logs <run-id> --task extract
```
CLI/schema examples are proposed, not runnable until built. Python dependencies belong in task runtime.

## Nonfunctional acceptance
- Core idle RSS <50 MiB and startup <1 second are stretch design targets measured using BENCHMARK_PROTOCOL. Also publish total deployment memory, actual install size, latency and recovery. Do not block solely on unattainable target without reviewing value.
- Configurable global concurrency; no unbounded queue, log, retry, output capture; enforce task timeout and cancellation.
- Durable metadata, no silently lost accepted runs, fenced stale completions; at-least-once task attempts under documented retries, idempotency guidance.
- Loopback default, credentials never embedded in pipeline/repo, authenticated API; remote/multi-user access requires hardened Phase 3/4 controls.
- Accessible own dashboard, readable status, no telemetry by default.
- Install and operate from documented supported OS using signed releases, clear error messages, upgrade/restore instructions.

## User acceptance and success
At least 3 representative pilot workflows, one with parallel branches, one with retries/failure, one historical replay by P1. Compare output hashes and intervals vs pinned Airflow. Test cold restart mid-run and failure modes. Shadow then opt-in cutover using MASTER_PLAN. Measure time to first workflow, total RAM/CPU, operator effort, verified feature coverage and reported adoption. Release only scoped claims (e.g. supports tested common ETL subset). Review user feedback before broadening.
