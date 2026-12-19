#!/usr/bin/env python3
"""Sample CPU and memory of benchmark components until stopped (SIGINT/SIGTERM).

  sample_resources.py --out samples.csv --interval 1 \
      --docker rustflow=bench-rustflow --docker postgres=bench-postgres
  sample_resources.py --out samples.csv --cgroup rustflow=/sys/fs/cgroup/bench.slice/rustflow.scope
  sample_resources.py --out samples.csv --interval 15 --kubectl airflow   # namespace

Output CSV: ts_ms,component,cpu_seconds_total,mem_bytes

* --docker / --cgroup read cgroup v2 files directly (memory.current,
  cpu.stat usage_usec): cumulative CPU and current memory including every
  child process, also short-lived task processes and task containers that
  live inside the same cgroup.
* --kubectl uses `kubectl top pods` (metrics-server). Its resolution is about
  15 s and it reports a window average, so per-pod numbers from it are marked
  coarse in reports; pods that live a few seconds may never appear. Per-task
  pods are summed into the component "task-pods".

Measurement overhead: one small read per component per interval.
"""

from __future__ import annotations

import argparse
import csv
import signal
import subprocess
import sys
import time
from pathlib import Path

STOP = False


def _stop(*_):
    global STOP
    STOP = True


def docker_cgroup(container: str) -> Path:
    cid = subprocess.run(["docker", "inspect", "-f", "{{.Id}}", container],
                         capture_output=True, text=True, check=True).stdout.strip()
    for p in (Path(f"/sys/fs/cgroup/system.slice/docker-{cid}.scope"),
              Path(f"/sys/fs/cgroup/docker/{cid}")):
        if (p / "memory.current").exists():
            return p
    raise SystemExit(f"cgroup v2 path for container {container} not found")


def read_cgroup(p: Path) -> tuple[float, int]:
    usec = 0
    for line in (p / "cpu.stat").read_text().splitlines():
        k, v = line.split()
        if k == "usage_usec":
            usec = int(v)
    return usec / 1e6, int((p / "memory.current").read_text().strip())


def parse_qty_cpu(s: str) -> float:
    return float(s[:-1]) / 1000 if s.endswith("m") else float(s)


def parse_qty_mem(s: str) -> int:
    units = {"Ki": 2**10, "Mi": 2**20, "Gi": 2**30, "K": 10**3, "M": 10**6, "G": 10**9}
    for u, m in units.items():
        if s.endswith(u):
            return int(float(s[: -len(u)]) * m)
    return int(s)


def kubectl_top(namespace: str) -> list[tuple[str, float, int]]:
    p = subprocess.run(["kubectl", "top", "pods", "-n", namespace, "--no-headers"],
                       capture_output=True, text=True)
    rows = []
    for line in p.stdout.splitlines():
        parts = line.split()
        if len(parts) >= 3:
            rows.append((parts[0], parse_qty_cpu(parts[1]), parse_qty_mem(parts[2])))
    return rows


def component_of(pod: str) -> str:
    for c in ("scheduler", "api-server", "dag-processor", "triggerer", "postgresql", "redis",
              "worker", "statsd", "rustflow"):
        if c in pod:
            return c
    return "task-pods"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", required=True)
    ap.add_argument("--interval", type=float, default=1.0)
    ap.add_argument("--docker", action="append", default=[], metavar="NAME=CONTAINER")
    ap.add_argument("--cgroup", action="append", default=[], metavar="NAME=PATH")
    ap.add_argument("--kubectl", metavar="NAMESPACE")
    a = ap.parse_args(argv)

    groups: dict[str, Path] = {}
    for spec in a.docker:
        name, container = spec.split("=", 1)
        groups[name] = docker_cgroup(container)
    for spec in a.cgroup:
        name, path = spec.split("=", 1)
        groups[name] = Path(path)
    if not groups and not a.kubectl:
        ap.error("nothing to sample")

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)
    kube_cpu_acc: dict[str, float] = {}
    last_kube = time.monotonic()
    with open(a.out, "w", newline="", encoding="utf-8") as f:
        wr = csv.writer(f)
        wr.writerow(["ts_ms", "component", "cpu_seconds_total", "mem_bytes"])
        nxt = time.monotonic()
        while not STOP:
            ts = time.time_ns() // 1_000_000
            for name, p in groups.items():
                try:
                    cpu, mem = read_cgroup(p)
                except FileNotFoundError:
                    continue  # container stopped
                wr.writerow([ts, name, f"{cpu:.6f}", mem])
            if a.kubectl:
                now = time.monotonic()
                dt = now - last_kube
                last_kube = now
                sums: dict[str, tuple[float, int]] = {}
                for pod, cores, mem in kubectl_top(a.kubectl):
                    c = component_of(pod)
                    sc, sm = sums.get(c, (0.0, 0))
                    sums[c] = (sc + cores, sm + mem)
                for c, (cores, mem) in sums.items():
                    # metrics-server gives a rate; integrate it into cumulative seconds
                    kube_cpu_acc[c] = kube_cpu_acc.get(c, 0.0) + cores * dt
                    wr.writerow([ts, c, f"{kube_cpu_acc[c]:.3f}", mem])
            f.flush()
            nxt += a.interval
            time.sleep(max(0.0, nxt - time.monotonic()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
