# RustFlow benchmark — environment manifest

Collected (UTC): 2026-12-19T04:46Z (re-collected after builds)
Hostnames, IPs, usernames and account IDs intentionally omitted.

## Hardware

| Item | Value |
|---|---|
| CPU model | AMD Ryzen 7 5800X 8-Core Processor (host: 8 cores / 16 threads) |
| CPUs visible to the benchmark | 16 logical CPUs (WSL2 VM) |
| RAM visible to the benchmark | 12,247,220 KiB (~11.68 GiB), WSL2 `memory=12GB` cap; host has 64 GB |
| Disk | 1007 GB virtual disk, 945 GB free |
| OS | Ubuntu 24.04 LTS (WSL2 guest on Windows 11 Pro) |
| Kernel | 6.6.87.2-microsoft-standard-WSL2 |
| Cgroup | cgroup v2 (`cgroup2fs`) |
| Container runtime | Docker Engine 29.1.3 inside WSL2 (systemd cgroup driver) |

## Software

| Tool | Version |
|---|---|
| Docker Engine (server) | 29.1.3 |
| Docker Compose | 2.40.3+ds1-0ubuntu1~24.04.1 |
| kind | v0.30.0 (installed, not used) |
| kubectl | v1.34.1 (installed, not used) |
| helm | v3.19.0+g3d8990f (installed, not used) |
| python3 | 3.12.3 |
| Rust toolchain (rust-toolchain.toml) | 1.97.0 (`rustc 1.97.1` in builder image) |
| Apache Airflow (image) | 3.1.7 |
| PostgreSQL image | postgres:17 |
| Redis image | redis:7.4 |
| rustflow binary (`--version`) | `rustflow 0.0.0` (commit build) |

## Repository state

| Item | Value |
|---|---|
| Repo | `github.com/ferrunox/rustflow` |
| Commit (`git rev-parse HEAD`) | `fdd5f17e8f712f89411e46abf2d4690328b99413` |
| Working tree | 3 harness files patched locally, **not committed** (see `patches/harness-fixes.diff`); everything else clean |
| `Cargo.lock` sha256 | `6bf7bc4cd4a7fbb16ccbc21557ef9c14d8fde42451ec483ef710ee4954cd09be` |
| `benchmarks/config/workloads.json` sha256 | `5119c69e82c2f50b1dcb50a27f5764423e4c2d2b813648c62aee18cdf0978ce4` |

## Built images

| Image | Image ID |
|---|---|
| `rustflow-bench/rustflow:dev` | `sha256:a179225e75d1840ac439de6455513b2a15ce2ec134d8103d6d5420c50e4e5407` |
| `rustflow-bench/airflow:3.1.7` | `sha256:1470b3a3e8f2a9dbe461b5f28e07d857bfe5721e2473d8301af7016a61049f70` |
| `postgres:17` | `sha256:6525076e7f52379c00944325cbe0c01d649cc01a505e24d9873b2a5199cadb30` |
| `redis:7.4` | `sha256:6b645a37f49b0546582468706b32e71a8b7fbb5ba4583d0f9e27a8004716b738` |

## Environment deviations from the protocol

1. **Not a dedicated bare-metal Linux host.** Runs were made in a WSL2 Ubuntu 24.04 VM on a Windows 11 desktop that also runs other, unrelated containers (names removed). `nproc`=16, RAM is capped to 12 GB by `.wslconfig`. Other host workloads were not stopped. Hostname/IP/user omitted as instructed.
2. **Kind / Kubernetes profiles not run** (no measurements): `airflow-k8s` (KubernetesExecutor), `airflow-multi`, `rustflow-k8s` were not executed. reason: time/scope reduction agreed with the requester; kind/kubectl/helm were installed but the Helm chart install and 5-repeat schedule were out of the remaining budget.
3. **Reduced parameters** (see `report.md` "Caveats"): repeat counts/window lengths/runs per repeat are below `workloads.json` for several workloads; w1 runs only `d100ms`+`d1s` pipelines; w2 static only concurrency 16; w4 only rate 30; w5 window 2 min.
4. **Measured on 2026-12-19** inside the time window noted in each `raw/` file; all timestamps in summaries are epoch ms.

## Harness changes made (all in `patches/harness-fixes.diff`)

No changes to engine code, configs, Dockerfiles or `workloads.json`. Three minimal fixes were needed to get a passing correctness gate:

1. `benchmarks/scripts/driver.py` — for cron windows (`w5_cron_fleet`), wait until second :30 of the next minute before opening the window so a 3×3 s scheduled chain cannot be cut by the window end + pause (RustFlow marks cut tasks `lost` → `needs_review`; Airflow loses its in-flight run in the summary).
2. `benchmarks/scripts/summarize.py` — `w2_fanout_mapped` has a producer task (`items`, `emits_items=100`) that runs no payload and writes no effect; exclude producer tasks from the "successful attempt without effect" / `ok_attempts` accounting so the mapped workload can pass the correctness gate.
3. `benchmarks/scripts/collect.py` — raise collector margin from 120 s to 330 s so Airflow cron catch-up runs (every-5-minute DAGs trigger a run for the previous interval when unpaused) are exported into `attempts.csv`; otherwise their effects count as duplicates.
