# RustFlow — Technical Architecture
Version 1.0.0 | Proposed; decisions to confirm through ADRs
Companion: [RUSTFLOW_PRD.md](RUSTFLOW_PRD.md)

## Design overview
Rust control plane with durable orchestration state, separate task runtime. Start local-first, optional distributed later. Core does not depend on Python, Redis or Kubernetes. Python/SQL/etc tasks can use their own runtime. Own CLI/API/dashboard, no visually identical upstream UI.
```mermaid
flowchart TD
  U[CLI / Original Web UI] --> A[API and auth]
  A --> S[Scheduler]
  D[Versioned DAG definitions] --> S
  S --> DB[(SQLite local / PostgreSQL distributed)]
  DB --> W[Executor / Worker]
  W --> P[Isolated task subprocess or container]
  W --> DB
  W --> L[Log sink / Artifact store]
  S --> M[Metrics]
  L --> A
```
Local: scheduler/API/executor in one process, persistent volume for DB/logs. Distributed: API/scheduler replica roles, PostgreSQL durable queue and leasing, workers with authenticated identity; optional object storage for artifacts. Use DB polling with backoff first; notifications are optimization, not sole source of truth.

## Proposed crates/stack
| Crate | Responsibility |
|---|---|
| rustflow-core | IDs, typed errors, config, state transitions |
| rustflow-dag | schema, validation, topological plan |
| rustflow-storage | storage trait, SQLx migrations/transactions |
| rustflow-scheduler | due intervals, eligibility, claims, reconciliation |
| rustflow-executor | local subprocess lifecycle, resource limits |
| rustflow-worker | leases, heartbeats, cancellation (P1) |
| rustflow-api | Axum endpoints/auth |
| rustflow-cli | Clap commands |
| rustflow-compat | versioned adapters/importer (P1/P2) |
| rustflow-observability | tracing, metrics, redacted logs |
Other candidate tools: Tokio, Serde, Petgraph; Tonic if distributed RPC needed; SQLite WAL local (verify filesystem and backup strategy), PostgreSQL P1; Svelte/React static assets bundled. Prefer simple solution, document dependency/MSRV/security support decisions. Pin toolchain and lockfile. Build minimal release binary per platform.

## Persistent model
| Entity | Key and fields (conceptual) |
|---|---|
| workflow_version | immutable id, workflow name, schema_version, config hash, created_at |
| schedule | workflow id, timezone, cron, enabled, next_due, last evaluated interval |
| run | run_id, workflow_version, trigger kind, logical interval, run_key unique, state |
| task_instance | run_id + task_id unique, state, eligible_at, current_attempt, fence |
| attempt | attempt_id, instance, number unique per instance, worker_id, lease expiry, token/fence, result, exit code |
| event | append-only transition id, actor, timestamp, reason, correlation |
| log_chunk | attempt id, sequence, storage locator, length, checksum, retention |
| artifact | attempt id, name, type, size, content digest, access-controlled locator |
| worker | id, capacity, heartbeat, status |
Secrets stored by reference only; avoid sensitive payloads in events. Migrations versioned, transactional where possible; backup/restore tests before upgrade. Unique run_key derived from workflow+schedule identity+logical interval; manual caller idempotency token scoped to workflow/actor. Definition changes never mutate existing run snapshot.

## State model / invariants
Task: pending → ready → running → succeeded; running → retry_wait → ready; running → failed or canceled; dependency final failure → upstream_failed; uncertain outcome → needs_review. Terminal skipped added with branching P1. Run: queued → running → succeeded/failed/canceled/needs_review. Aggregate from task states according to versioned trigger policy; do not mark success while nonterminal work remains.
Invariants: valid DAG; immutable snapshot; one accepted completion per attempt fence; no dispatch before committed eligibility and claim; dependencies must satisfy policy; bounded attempts; monotonic attempt count; terminal states not silently reopened; manual rerun creates new attempt/run with audit reason. Time source for lease checks is authoritative DB/server clock, not unreliable worker clock.

## Scheduling algorithm
1. Validate/acquire version and schedules. In transaction enumerate due logical intervals with explicit timezone and DST policy (P0 proposed: skip nonexistent local time, fire once for ambiguous time using earlier instant; document comparison test). Persist unique run keys and snapshot, advance durable cursor atomically. Catchup off means do not replay missed intervals by default, log missed range; backfill later explicitly.
2. Evaluate predecessor state for pending instances; transition ready or terminal upstream_failed based on all-success rule. Set retry due time using bounded exponential backoff + deterministic/testable jitter.
3. Atomically claim eligible work and capacity, create attempt, increment fence, set lease expiry; commit before spawn. SQLite uses single writer/transaction; PostgreSQL use tested transactional row-lock strategy (e.g., SKIP LOCKED) + constraints. No network calls inside DB transaction.
4. Worker executes explicit argv with sanitized environment in approved directory/runtime; sends heartbeat and result with fence. Commit results only when fence matches active attempt and valid lease policy. Late result recorded as stale, cannot overwrite state.
5. Reconcile expired lease: mark lost/unknown attempt and decide retry by idempotency policy or needs_review; fencing prevents stale DB writes but not duplicated external effects. Use idempotency keys/outbox in target connectors where supported, no promise of exactly-once execution.
6. Cancellation persists request, worker signal then bounded escalation/cleanup; reject late completion after terminal fence transition. Drain on shutdown, reject new claims, persist in-flight status.

## Execution / isolation / logs
Local trusted workflows: no shell interpolation by default; allow explicit shell only with trusted jobs. Child process groups and OS-specific cleanup tested; hard isolation, resource limits, egress control for untrusted workloads require container/sandbox P1+ (not offered by P0). Worker receives scoped credentials and only requested secrets, not control-plane tokens. Capture stdout/stderr incrementally, bounded chunks and queues, redact known secrets best-effort, avoid logging env; log sink failure documented, durable truncation marker/alert rather than silent loss. Configurable retention/export and access policies. Large results object store with checksum/size limits; avoid putting dataframes in metadata DB.

## API proposal
Base /api/v1, versioned JSON DTOs + typed errors. GET /workflows; POST /workflows (validate/version); POST /workflows/{id}/runs (idempotency token); GET /runs/{id}; POST /runs/{id}/cancel; GET /runs/{id}/tasks; GET /attempts/{id}/logs?cursor=...; GET /health/live and /health/ready; /metrics restricted. Use auth, authorization, pagination, limits and request IDs; idempotent mutation semantics and 409 on conflicting token body. API names provisional.
CLI uses same contracts. Dashboard original design: list workflows and last runs, graph and execution timeline, logs filter, cancel (explicit user action), failure reason; no plaintext secrets.

## Threat model / boundaries
Assets: credentials, task payloads, run state, logs, artifacts and supply chain. Adversaries: malicious DAG authors, compromised workers/dependencies, unauthorized API clients, prompt injection upstream.
Controls: P0 trusted local use, loopback + auth for mutation, explicit permissions and filesystem paths, input validation, bounded resources, protected DB/log directory. P1+ TLS, RBAC per workspace, isolation, worker identity, scoped secrets, audit log, key rotation, CSRF protection where cookie auth used. Run security tests for traversal, injection, SSRF in connectors, privilege escalation, log leakage, DoS and dependency attacks. Fail closed if auth or required policy unavailable. Security disclosures private. No production remote/multi-tenant release until controls verified.

## Compatibility design
Versioned spec adapters accept a documented subset, emit intermediate representation. Existing Python DAGs can execute arbitrary code during import: never import in privileged scheduler; use isolated reviewed converter or static extraction and record unsupported features. Test against pinned upstream with same payload, interval, parameters, trigger and outputs; no blindly executing untrusted PR fixtures. Preserve business logic as separate scripts. Track differences in feature matrix.

## Reliability test matrix
Unit: cycles, duplicate IDs, transition table, retry bounds, timezones. Property/fuzz: DAG parser and state transitions. Integration: DB migration, API auth, parallel slots, log paging. Recovery: kill before claim commit, after claim before spawn, mid-task, after side effect before result, DB outage, duplicated message, stale result, restart; assert no silent lost run and stale fence rejection, identify possible external duplicates. Distributed: split-brain/partition, worker disappearance, lease expiry, contention. Use deterministic virtual clock and test fixtures; Loom for in-process concurrency where useful, integration for actual database.
## ADR backlog
ADR-001 schema and compatibility baseline; ADR-002 SQLite transactions/leases; ADR-003 cron/data interval semantics; ADR-004 process isolation; ADR-005 log/artifact retention; ADR-006 API/auth; ADR-007 PostgreSQL fencing; ADR-008 provider/SDK interface. Each records alternatives, evidence, consequences and approval. Do not assume these decisions final.
