# Benchmark Protocol — Reproducible Comparison
Version 1.0.0 | Status: protocol; no results yet

## Purpose
Compare RustFlow and Apache Airflow on matched orchestration semantics with transparent total infrastructure cost. Compare against Airflow LocalExecutor and, if relevant, Celery deployment separately, plus viable alternatives. Rust task payload may be faster than Python, but that is not scheduler improvement; run identical payload/runtime. No fabricated or cherry-picked claims.

## Freeze environment
Record OS/kernel, CPU/model/core limits, RAM, storage/fs, container/cgroup limits, network, power settings, DB version/tuning, versions/commit hashes, lockfiles, configuration, auth/durability/log retention, worker count/concurrency, task interpreter/packages, dataset seeds and checksums. Use same host or equivalent isolated hardware, no competing jobs, control cache state, same persistence guarantees and telemetry for primary comparison. Separate SQLite vs PostgreSQL deployment comparisons and disclose differences. No claiming an advantage based simply on disabling durability/auth.

## Workload suite
| ID | Workload | Correctness |
|---|---|---|
| B01 | idle 10 min after startup (no active tasks) | healthy API/scheduler |
| B02 | cold start to validated ready response; warm restart | same readiness, no run loss |
| B03 | 50 sequential no-op/short subprocess tasks | 50 successful attempts ordered |
| B04 | fan-out 100 independent tasks → fan-in; concurrency 1/4/16 | dependency order, slot cap |
| B05 | representative Python ETL with fixed input; isolated output | identical payload result hash |
| B06 | 1,000 scheduled/manual runs over fixed period with controlled arrival | no dropped run keys, throughput/queue delay |
| B07 | deterministic fail then retry, timeout and cancel | equivalent retries/terminal states |
| B08 | crash/kill worker or scheduler and restart at controlled boundaries | recovery, stale completions, effect reconciliation |
| B09 | historical backfill across timezone/DST | same supported intervals (P1 only) |
| B10 | structured logs, fixed log volume and retention | equivalent content/bytes, no silent truncation |

Fixture parameters are defaults; vary task duration (no-op, 100ms, 1s), graph size and concurrency; avoid unrealistic no-op as sole result. For unsupported feature mark N/A, do not compare mismatched semantics. Use separate mock sink with idempotency keys to verify effects. Keep no-op and real ETL results distinct.

## Measurement
| Metric | Method |
|---|---|
| Core idle memory | sample process RSS and optionally PSS at 1s interval after warm-up |
| Whole deployment memory | cgroup/container usage including DB/worker/broker, avoid double counts; report core/task/total separately |
| Peak memory | max sampled plus cgroup peak when available |
| CPU | CPU seconds and utilization normalized to allocated cores, report interval |
| Startup | monotonic time launch → readiness with usable health/task query |
| Scheduling latency | due/enqueued timestamp → claim/start, p50/p95/p99, equal clocks |
| Execution overhead | total run elapsed vs same standalone payload; report method, not simple subtraction if parallel |
| Throughput | successfully completed tasks/runs per second at steady state |
| Recovery | fault injection → correct terminal state / restored readiness, count lost/duplicate effects |
| Size and install | binary/image compressed/uncompressed, service count, measured steps/time |

Use /proc/PSS or cgroup metrics on Linux where possible, monotonic clock for durations, externally measured CPU/RAM. Label MiB vs MB. Include logs of faults and verification hash. Retain raw samples, script, exact commands and config with each run. Record sampling intervals and measurement overhead.

## Run sequence
1. Freeze sources, build release mode, prepare baseline images/config, validate data and contracts first.
2. Run correctness preflight; skip mismatched test with explanation. Clean DB/state per independent cold repeat; warm scenario separately.
3. Warm up (default 2 min or steady state), run at least 5 independent repeats per scenario/config (10 preferred); randomize/alternate engine order, collect 1s samples and event latency distributions. Cold start use at least 10 starts.
4. Save raw data and errors. Do not remove outliers except documented invalid runs (e.g. externally observed interrupted host); keep both raw and exclusion rationale. If run fails include failure rates, no successful-only summary masquerading as overall.
5. Calculate median, IQR and min/max across repeats; p95/p99 from sufficient raw latency samples, report sample size, uncertainty (e.g., bootstrap interval if enough repeats). Repeat suspect variance.
6. Reviewer reproduces selected scenarios and checks equal semantics. Publish summary only with data and versions.

## Data schema
```text
run_id,engine,version,commit,profile,workload,repeat,concurrency,
started_at,elapsed_ms,core_idle_mib,total_idle_mib,total_peak_mib,
cpu_seconds,tasks_completed,runs_completed,p50_queue_ms,p95_queue_ms,
p99_queue_ms,recovery_ms,correctness_pass,failed_tasks,duplicate_effects,
lost_runs,measurement_status,raw_log_path
```
Store benchmark files in benchmarks/scripts, config, fixtures, results/<date>/<version>/, report.md. Capture actual hardware manifest, stdout, exit codes and hashes. null for unknown/unmeasured, not 0. Keep task-level samples separately.
## Targets & regression policy
Proposed stretch goals: <50 MiB core idle RSS, <1s local startup, single binary local mode, no compulsory Redis/Celery. Total deployment improvement measured separately. Do not assert 10x before evidence. Compare ratios only where baseline >0; RAM reduction = (baseline - candidate)/baseline ×100%; speedup = baseline duration / candidate duration. Example formula only, no actual benchmark.
Correctness gate: all claimed workload outputs and state invariants verified, no silent lost accepted runs; known at-least-once duplicates handled/reported. Proposed regression alert: >10% worsening of p95/total RAM vs last comparable verified baseline, confirmed by repeat tests; human decides exception. Do not fail on noise without confidence.
## Publication template
- Engine versions, profile, hardware, workload, durability and logs.
- Table of measured values with units, distribution/uncertainty, n, raw data links.
- Correctness and failure results, unsupported cases, caveats.
- Core vs total memory, task runtime effects, cold vs warm.
- Reproduction commands and reviewer. No marketing claim beyond measured scope.
