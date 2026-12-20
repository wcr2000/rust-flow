# RustFlow benchmark — kind profiles environment manifest

Collected (UTC): 2026-12-19. Hostnames, IPs, usernames and account IDs intentionally omitted.

## Scope

This folder covers the kind/Kubernetes profiles requested for 2026-12-19:

- `airflow-k8s` — Apache Airflow 3.1.7 Helm chart, `KubernetesExecutor` (one pod per task).
- `airflow-multi` — same chart, `LocalExecutor,KubernetesExecutor` multi-executor setup
  (`BENCH_TASK_EXECUTOR=LocalExecutor` selects the local executor path for bench tasks).
- `rustflow-k8s` (RF-K) — RustFlow attacked on the same kind cluster, hostPath `/bench`.

Workloads `w1_sequential`, `w2_fanout_static`, `w2_fanout_mapped`, `w3_retry_timeout`,
`w4_short_tasks_load`, `w5_cron_fleet`, `w6_notify_branches` and lifecycle workloads
`B01`/`B02` were executed with the same harness and fixtures as the 2026-12-19
single-host run. `RustFlow` is N/A for `w2_fanout_mapped` and `w6_notify_branches`.

## Hardware / host

| Item | Value |
|---|---|
| CPU model | AMD Ryzen 7 5800X 8-Core Processor (host 8 cores / 16 threads) |
| CPUs visible to benchmark | 16 logical CPUs (WSL2 VM) |
| RAM during kind runs | 24 GiB WSL2 cap (`[wsl2] memory=24GB`, `swap=8GB`); raised from 12 GiB for the kind Helm chart and pods |
| Disk | 1007 GB virtual disk (WSL2) |
| OS | Ubuntu 24.04 LTS in WSL2 on Windows 11 Pro |
| Kernel | `6.6.87.2-microsoft-standard-WSL2` |
| Cgroup | cgroup v2 |
| Container runtime | Docker Engine 29.1.3 (systemd cgroup driver), kind v0.30.0 node containers |
| Network | local only; API access through kubectl port-forward / loopback |

## Software / versions

| Tool | Version |
|---|---|
| Docker Engine (server) | 29.1.3 |
| Docker Compose | 2.40.3+ds1-0ubuntu1~24.04.1 |
| kind | v0.30.0 |
| kubectl | v1.34.1 |
| helm | v3.19.0+g3d8990f |
| Python | 3.12.3 |
| Rust toolchain | rustc 1.97.1 in builder image (`rust-toolchain.toml` 1.97.0) |
| Apache Airflow | 3.1.7 |
| Airflow Helm chart | 1.22.0 (`apache-airflow/airflow`) |
| RustFlow | `rustflow 0.0.0` (commit build) |
| metrics-server (vendored for kind) | v0.9.2 (`registry.k8s.io/metrics-server/metrics-server:v0.9.2`, arg `--kubelet-insecure-tls`) |

## Repository state

| Item | Value |
|---|---|
| Repo | `github.com/ferrunox/rustflow` |
| Commit | `fdd5f17e8f712f89411e46abf2d4690328b99413` |
| Working tree | uncommitted fixes only; not pushed |
| `patches/harness-fixes.diff` | prior single-host harness fixes (carried, separate file) |
| `patches/kind-fixes.diff` | this round's kind fixes: `values-kubernetes.yaml`, new `metrics-server.yaml`, `run_suite.sh`, new `benchmarks/scripts/idle_start.py` |
| `Cargo.lock` sha256 | `6bf7bc4cd4a7fbb16ccbc21557ef9c14f8dde42451ec483ef710ee4954cd09be` (unchanged) |
| `benchmarks/config/workloads.json` sha256 | `5119c69e82c2f50b1dcb50a27f5764423e4c2d2b813648c62aee18cdf0978ce4` |

## Built images (same image IDs as single-host run)

| Image | Image ID |
|---|---|
| `rustflow-bench/rustflow:dev` | `sha256:a179225e75d1840ac439de6455513b2a15ce2ec134d8103d6d5420c50e4e5407` |
| `rustflow-bench/airflow:3.1.7` | `sha256:1470b3a3e8f2a9dbe461b5f28e07d857bfe5721e2473d8301af7016a61049f70` |

## kind configuration

- Cluster `rfbench`; namespaces `rfbench` (RustFlow), `airflow` (Helm release `airflow`).
- Airflow values: `benchmarks/config/airflow/kind/values-kubernetes.yaml` (`KubernetesExecutor`,
  `pullPolicy: Never`, `parallelism: "32"`, worker requests 500m/1Gi limits 1/2Gi,
  `BENCH_ENGINE_LABEL=airflow-k8s`, `BENCH_SINK=/bench/sink`, hostPath `/bench/sink`),
  overlay `values-multi.yaml` (`LocalExecutor,KubernetesExecutor`, `BENCH_ENGINE_LABEL=airflow-multi`,
  `BENCH_TASK_EXECUTOR=LocalExecutor`).
- RustFlow: `benchmarks/config/rustflow/k8s.yaml` (image `rustflow-bench/rustflow:dev`,
  `serve --pipelines /bench/pipelines --bind 0.0.0.0:8080 --allow-remote --parallel 32
  --state-dir /state --token-file /run/bench/api-token`, readiness `/api/v1/health/ready`,
  hostPath `/bench`, token secret `rfbench-token`).
- Harness fixes used for kind:
  1. `benchmarks/config/airflow/kind/values-kubernetes.yaml`: `migrateDatabaseJob.useHelmHooks: false`
     — chart 1.22.0 defaults the migration Job to a post-install hook and `helm --wait` deadlocks
     (pods wait for migrations, migrations wait for pods ready).
  2. `benchmarks/scripts/run_suite.sh`: kind sink fixed to `$WORK/sink` (recreated 0777 per repeat)
     because pods mount the fixed hostPath `/bench/sink`; single-host keeps `$WORK/sink-<r>-<k>`.
     Also applies the vendored metrics-server and waits for its rollout in `kind_setup`.
  3. New `benchmarks/config/airflow/kind/metrics-server.yaml` (vendored v0.9.2 with
     `--kubelet-insecure-tls`) so `kubectl top pods` works for kind resource sampling.
  4. New `benchmarks/scripts/idle_start.py` implements B01/B02 for all engines (single-host and
     kind), emitting raw CSV + summary JSON. It also creates the shared `pipelines` dir for
     RustFlow pods and uses `helm upgrade --install` (not `kubectl`) for Airflow.
- Benchmark-only login/token values are not reproduced here or in any report/log.

## Host preparation and restoration

Host Docker containers on the Windows host were stopped before kind runs; original restart
policies recorded by the prep script (five unrelated containers; names and the record file removed from this copy).
`.wslconfig` was changed from `memory=12GB` to `memory=24GB` (backup `.wslconfig.bak-kind-20261219`).

**Restore completed.** `.wslconfig` was copied back from `.wslconfig.bak-kind-20261219` (now `[wsl2] memory=12GB, swap=8GB`) and `wsl --shutdown` was run after results were pulled. Docker Desktop's WSL backend was restarted after the shutdown; all five recorded host containers were started and verified running with their original restart policies. The kind cluster was deleted; the temporary credentials file `/opt/rfbench/idle_env.sh` was removed. Nothing was pushed or published.

## Deviations from protocol/README (all runs)

1. **Host containers stopped, then restored.** All other Windows-host Docker containers were
   stopped before kind runs; see above/restoration section. No single-host benchmark of the
   previous round shares this manifest; `raw/idle_single` was run on 2026-12-19 after raising
   WSL memory to 24 GB.
2. **WSL memory cap 24 GiB** instead of 12 GiB for the whole round (needed by Helm chart + pods).
   Restored to the backup value afterwards (see restoration section).
3. **WSL2, not a dedicated bare-metal Linux host.** Same 16 logical CPUs visible as prior run;
   non-dedicated desktop host; all engines ran on the same WSL2 Docker/kind stack.
4. **Reduced repeats/runs on kind (time budget).** `w4_short_tasks_load`: 3 repeats, rate 30/min,
   1-minute window (prior single-host also used rate 30/1 min but 5 repeats). All other kind
   workloads: 1 repeat and 1 run per pipeline (`w5_cron_fleet` 1 repeat, 2-minute window;
   `w6_notify_branches` 1 repeat, 10 runs); `w1` only pipeline `w1_seq_d100ms` (the `d1s`
   pipeline was not run on kind); `w2_fanout_static` only pipeline `w2_static_d1s_c16` (c4 not
   run on kind); `w2_fanout_mapped` only `w2_mapped_d1s_c16` and Airflow engines only.
   These are below the protocol's 5 repeats / full suite targets and are marked in every table.
5. **B01/B02 parameters.** B01 idle = 600 s after readiness + 30 s warm-up, all engines.
   Single-host sampling 1 s; kind sampling 15 s via metrics-server (not 1 s; resource
   granularity limitation). Single-host B02 cold=10, warm=10. **kind B02 cold=3, warm=3**
   (below protocol 10) for RustFlow and both Airflow builds.
6. **Single-host B01/B02 were re-run today** under the same 24 GB WSL setting and stopped host
   containers, separate from `benchmark-results-2026-12-19`; only `raw/idle_single` in this
   folder is new single-host data, while the prior measured single-host workload results remain
   in the other folder.
7. **RustFlow resource sampling nulls.** Some short kind RustFlow windows (`w1`, `w2_fanout_static`,
   `w3`) have `peak_mib=null`/`cpu_seconds=null` because no metrics-server sample landed during
   the short pod lifetime; reported as null, never estimated. Kind sampler interval 15 s.
8. **N/A:** RustFlow `w2_fanout_mapped` and `w6_notify_branches` are unsupported (N/A, not
   failures); `raw/measured_kind/w2_fanout_mapped/rustflow-k8s/repeat-00/na.txt` retains the marker.
9. **Kind RustFlow B01 memory sample is unusable.** The 15 s metrics-server `kubectl top`
   sampling returned `core_rss_mib n=0 / p50=null` and a whole-pod working set p50 of 1 MiB for
   idle RF-K, implausibly low versus the single-host cgroup reading (8.23 MiB). It is retained
   verbatim as raw data and flagged; criterion 4 idle-memory evidence is the single-host 1 s
   process/cgroup measurement, not this kind sample.
10. **Not run:** full protocol repeat counts (5+) for every kind workload, `w1` `d1s` pipeline
   on kind, `w2_static_d1s_c4` on kind, `w2_mapped_d1s_c4` on kind, and protocol workloads
   outside this request (B03–B10 are not part of the requested harness workloads). Reasons:
   remaining wall-clock budget after fixing kind harness blockers and running B01/B02;
   no values were fabricated or back-filled.
11. **Failures/caveats retained, not dropped.**
    - `w5_cron_fleet/airflow-k8s` correctness `pass:false`: `failed_attempts=2`; two `t02`
      attempts were still `running` at collection cutoff (no end timestamp), so the criterion-3
      all-correctness gate is not satisfied and this internal report makes no external performance claim. Raw retained.
    - kind `B02` warm restarts: `kubectl rollout restart` is throttled if invoked twice within
      the same second; AF-K warm 1/3 attempt failed with that error and AF-M 0/3 attempts failed
      (all three) — correctness gate `pass:false` for both. In addition, the warm-restart
      harness kills/re-opens port-forward immediately after issuing `rollout restart` without
      waiting for rollout completion; the AF-K "ready" warm timings may be served by the old pod
      during rolling update, so **kind warm-start values are flagged invalid/lower-bound and
      are not used for criterion 4**. Single-host warm restarts use `docker compose restart`
      on serving containers and are the valid warm-start comparison.
    - B02 warm correctness compares API state before/after (workflow/DAG registries) and
      does not assert historical run-row counts; no active run was in flight during B01/B02.
    - `airflow-celery` and `airflow-local` core process-RSS ("core_rss_mib") is the sum of
      `/proc/<pid>/status VmRSS` over processes in each core container cgroup; forked Python
      processes share pages, so this sum can exceed the whole-deployment cgroup `memory.current`
      ("total_mem_mib"). Both are reported; total cgroup is the deployment footprint metric.
   baseline for single-host.
12. **Kubernetes control-plane / Docker overhead** is included in kind whole-deployment
    measurements as sampled (no subtraction); node-level pod resource accounting is limited to
    metrics-server working-set sampling (15 s).
