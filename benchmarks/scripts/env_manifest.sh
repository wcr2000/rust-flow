#!/usr/bin/env bash
# Print a JSON manifest of the benchmark environment (BENCHMARK_PROTOCOL
# "Freeze environment"). Missing tools are recorded as null, never guessed.
#   env_manifest.sh PROFILE > manifest.json
set -uo pipefail
PROFILE="${1:-unknown}"
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"


python3 - "$PROFILE" "$REPO" <<'PY'
import json, os, platform, shutil, subprocess, sys
profile, repo = sys.argv[1], sys.argv[2]

def out(*cmd):
    if not shutil.which(cmd[0]):
        return None
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        return (p.stdout or p.stderr).strip()[:4000] or None
    except Exception:
        return None

def image_id(ref):
    return out("docker", "image", "inspect", "-f", "{{.Id}}", ref)

mem = None
try:
    with open("/proc/meminfo") as f:
        mem = f.readline().split()[1] + " kB"
except OSError:
    pass

manifest = {
    "profile": profile,
    "collected_utc": out("date", "-u", "+%Y-%m-%dT%H:%M:%SZ"),
    "host": {
        "kernel": platform.release(), "os": out("sh", "-c", ". /etc/os-release && echo $PRETTY_NAME"),
        "cpu_model": out("sh", "-c", "grep -m1 'model name' /proc/cpuinfo | cut -d: -f2"),
        "cpus_online": os.cpu_count(), "mem_total": mem,
        "cpu_governor": out("cat", "/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"),
        "cgroup": out("stat", "-fc", "%T", "/sys/fs/cgroup"),
        "fs_of_tmp": out("df", "-T", "/tmp"),
    },
    "tools": {
        "docker": out("docker", "version", "--format", "{{.Server.Version}}"),
        "compose": out("docker", "compose", "version", "--short"),
        "kind": out("kind", "version"), "kubectl": out("kubectl", "version", "--client=true"),
        "helm": out("helm", "version", "--short"), "python3": platform.python_version(),
    },
    "repo": {
        "commit": out("git", "-C", repo, "rev-parse", "HEAD"),
        "dirty": bool(out("git", "-C", repo, "status", "--porcelain")),
        "cargo_lock_sha256": out("sha256sum", os.path.join(repo, "Cargo.lock")),
        "workloads_sha256": out("sha256sum", os.path.join(repo, "benchmarks/config/workloads.json")),
    },
    "images": {
        "rustflow": image_id("rustflow-bench/rustflow:dev"),
        "airflow": image_id("rustflow-bench/airflow:3.1.7"),
        "postgres": image_id("postgres:17"), "redis": image_id("redis:7.4"),
    },
    "airflow_chart_version": os.environ.get("AIRFLOW_CHART_VERSION", "1.22.0") if profile == "kind" else None,
    # Durability and auth settings the harness configures (BENCHMARK_PROTOCOL "Record" and
    # publication template bullet 1), as the config in this tree sets them:
    # benchmarks/config/rustflow/{compose.yaml,k8s.yaml} pass --token-file /run/bench/api-token
    # and keep state in a SQLite dir (/state) that crates/rustflow-storage/src/lib.rs opens
    # with PRAGMA journal_mode = WAL and synchronous FULL; Airflow's metadata DB is the
    # postgres:17 compose container (single-host) or the chart's bundled postgresql (kind);
    # driver.py logs in to the Airflow API with username/password at /auth/token.
    "durability": {
        "rustflow_store": "SQLite (PRAGMA journal_mode=WAL, synchronous=FULL) in /state",
        "rustflow_auth": "API token (--token-file /run/bench/api-token)",
        "airflow_metadata_db": ("PostgreSQL (Airflow chart %s bundled postgresql, postgresql.enabled)"
                                % os.environ.get("AIRFLOW_CHART_VERSION", "1.22.0"))
                               if profile == "kind" else "postgres:17 (container rfbench-postgres)",
        "airflow_auth": "username/password (POST /auth/token)",
    },
}
print(json.dumps(manifest, indent=2))
PY
