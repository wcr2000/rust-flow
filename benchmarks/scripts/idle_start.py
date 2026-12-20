#!/usr/bin/env python3
"""B01 (idle) and B02 (cold/warm start) measurements for single-host and kind.

The rest of the harness only covers workload windows.  This script adds the two
lifecycle workloads listed in PLAN.md / BENCHMARK_PROTOCOL.md:

  B01  idle 10 min after startup (no active tasks), healthy API/scheduler.
       Samples core process RSS/cgroup memory (single-host, 1 s) or
       metrics-server pod working set (kind, 15 s) and checks readiness.
  B02  cold start to a validated ready response and warm restart on retained
       state.  Cold repeats start from clean volumes/namespace; warm restarts
       only the serving components and compares API state before/after.

Outputs raw CSV + summary JSON under --out, one directory per workload/engine.
No credentials are stored here: Airflow user/password come from the
AIRFLOW_BENCH_USER / AIRFLOW_BENCH_PASSWORD environment variables.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
BENCH = REPO / "benchmarks"
CFG = BENCH / "config"
HERE = Path(__file__).resolve().parent

# One empty task per engine, run to completion before the warm restarts so the
# "state retained" comparison has a finished run to look for (bug 9 of the
# 2026-12-19 run).  RustFlow reads the pipeline from the workdir; Airflow's DAG
# is baked into the benchmark image (fixtures/airflow/dags/bench_seed.py).
SEED_WORKFLOW = "b02-seed"
SEED_DAG = "bench_seed"
RF_TERMINAL = {"succeeded", "failed", "canceled", "needs_review"}
AF_TERMINAL = {"success", "failed"}


def write_seed_pipeline(workdir: Path) -> Path:
    """Write the one-task RustFlow pipeline used by the warm state check."""
    pipes = workdir / "pipelines"
    pipes.mkdir(parents=True, exist_ok=True)
    p = pipes / f"{SEED_WORKFLOW}.yaml"
    argv = ["/usr/local/bin/rf-bench-payload", "--engine", "rustflow",
            "--pipeline", SEED_WORKFLOW, "--task", "seed", "--duration", "0",
            "--sink", "/bench/sink", "--seed", "rf-bench-seed"]
    body = "\n".join([
        "version: 1",
        f'name: "{SEED_WORKFLOW}"',
        "tasks:",
        "  seed:",
        "    command: [" + ", ".join(json.dumps(a) for a in argv) + "]",
    ]) + "\n"
    p.write_text(body)
    os.chmod(p, 0o644)
    return p


def correctness_summary(cold_ok: int, cold: int, warm_ok: int, warm: int,
                        seeded: bool | None) -> dict:
    """B02 pass flags.  A warm restart only counts when a finished run was seeded,
    otherwise 'state retained' compares two empty states and proves nothing."""
    warm_ready = (warm_ok == warm) if warm > 0 else None
    warm_pass = (warm_ready and bool(seeded)) if warm > 0 else True
    return {
        "cold_all_ready": cold_ok == cold,
        "warm_configured": warm > 0,
        "warm_all_ready_same_state": warm_ready,
        "warm_state_seeded": (bool(seeded) if warm > 0 else None),
        "pass": (cold_ok == cold) and warm_pass,
    }


def now_ms() -> int:
    return time.time_ns() // 1_000_000


def mono_ms() -> float:
    return time.monotonic_ns() / 1e6


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S', time.gmtime())}] {msg}", flush=True)


def run(cmd, env=None, timeout=600, check=False, cwd=None, input_text=None):
    p = subprocess.run(cmd, cwd=str(cwd or REPO), env=env, input=input_text,
                       capture_output=True, text=True, timeout=timeout)
    if check and p.returncode != 0:
        raise RuntimeError(f"cmd failed ({p.returncode}): {' '.join(cmd)}\n{p.stderr[-2000:]}")
    return p


def parse_qty_mi(s: str) -> float:
    units = {"Ki": 1 / 1024, "Mi": 1.0, "Gi": 1024.0, "Ti": 1048576.0,
             "K": 1000 / 1048576, "M": 1e6 / 1048576, "G": 1e9 / 1048576}
    for u, mul in units.items():
        if s.endswith(u):
            return float(s[: -len(u)]) * mul
    return float(s) / 1048576


def stats(xs):
    xs = [float(x) for x in xs if x is not None]
    if not xs:
        return {"n": 0, "p50": None, "p95": None, "min": None, "max": None}
    xs.sort()

    def pct(q):
        return xs[min(len(xs) - 1, int(round(q * (len(xs) - 1))))]

    return {"n": len(xs), "p50": pct(0.5), "p95": pct(0.95),
            "min": xs[0], "max": xs[-1]}


class Http:
    def __init__(self, base: str, timeout: float = 10.0):
        self.base = base.rstrip("/")
        self.timeout = timeout
        self.headers: dict[str, str] = {}

    def call(self, method: str, path: str, body=None, headers=None):
        data = json.dumps(body).encode() if body is not None else None
        h = {"Accept": "application/json", **self.headers, **(headers or {})}
        if data is not None:
            h["Content-Type"] = "application/json"
        req = urllib.request.Request(self.base + path, data=data, method=method, headers=h)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                raw = r.read()
                return r.status, (json.loads(raw) if raw else {})
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                return e.code, (json.loads(raw) if raw else {})
            except ValueError:
                return e.code, {}
        except Exception:
            return 0, {}


class DockerEvents:
    """Collect daemon events for one container while a command runs.

    Gives the wall-clock moment the old container died, so a warm restart
    can be reported as stop time plus start-to-ready instead of one number
    that hides the stop.  A Kubernetes rolling update overlaps old and new
    pods, so kind warm restarts have no stop split (None).
    """

    def __init__(self, container: str):
        self.proc = subprocess.Popen(
            ["docker", "events", "--filter", f"container={container}", "--format", "{{json .}}"],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)

    def finish(self) -> list[dict]:
        self.proc.terminate()
        try:
            out, _ = self.proc.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            out, _ = self.proc.communicate()
        events = []
        for line in out.splitlines():
            try:
                events.append(json.loads(line))
            except ValueError:
                pass
        return events


def die_times_ms(events: list[dict]) -> list[float]:
    """Container death timestamps (ms since the epoch) from `docker events`."""
    out = []
    for e in events:
        if e.get("Action") != "die":
            continue
        nano = e.get("timeNano") or e.get("Time")
        if nano:
            out.append(nano / 1e6)
    return out


def stop_split(dies_ms: list[float], t0_ms: float,
               elapsed_ms: float) -> tuple[float, float] | None:
    """Split a warm restart into stop time and start-to-ready.

    `dies_ms` are container death timestamps, `t0_ms` when the restart
    command was issued (same clock) and `elapsed_ms` the whole restart to
    validated readiness.  Returns `(stop_ms, start_to_ready_ms)`, or None
    when the old container's death was not seen inside this window.
    """
    dies = [d for d in dies_ms if d >= t0_ms]
    if not dies:
        return None
    stop = min(dies) - t0_ms
    if stop > elapsed_ms:
        return None
    return round(stop, 2), round(elapsed_ms - stop, 2)


def docker_cgroup(container: str) -> Path:
    cid = run(["docker", "inspect", "-f", "{{.Id}}", container], timeout=30, check=True).stdout.strip()
    for p in (Path(f"/sys/fs/cgroup/system.slice/docker-{cid}.scope"),
              Path(f"/sys/fs/cgroup/docker/{cid}")):
        if (p / "memory.current").exists():
            return p
    raise RuntimeError(f"cgroup path not found for {container}")


def cgroup_pids(p: Path) -> list[int]:
    try:
        return [int(x) for x in (p / "cgroup.procs").read_text().split()]
    except Exception:
        return []


def proc_rss_mib(pid: int) -> float:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) / 1024
    except Exception:
        pass
    return 0.0


def cgroup_mem_mib(p: Path) -> float:
    return int((p / "memory.current").read_text().strip()) / 1048576


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Engine:
    """Lifecycle + validated readiness + idle sampling for one engine."""

    def __init__(self, profile: str, name: str, workdir: Path, args):
        self.profile = profile
        self.name = name
        self.workdir = workdir
        self.args = args
        self.token_file = workdir / "api-token"
        if not self.token_file.exists():
            self.token_file.write_text(os.urandom(32).hex())
            os.chmod(self.token_file, 0o644)
        self.token = self.token_file.read_text().strip()
        if "rustflow" in name:
            # Kind pods mount the shared workdir at /bench and serve
            # /bench/pipelines; single-host compose_env() sets this too.
            pipes = workdir / "pipelines"
            pipes.mkdir(parents=True, exist_ok=True)
            os.chmod(pipes, 0o777)
        self.user = os.environ.get("AIRFLOW_BENCH_USER", "")
        self.password = os.environ.get("AIRFLOW_BENCH_PASSWORD", "")
        self.chart_version = os.environ.get("AIRFLOW_CHART_VERSION", "1.22.0")
        self.ns = "rfbench" if name == "rustflow-k8s" else ("airflow" if "airflow" in name else "")
        self.port = free_port() if profile == "kind" else (18081 if "rustflow" in name else 18080)
        self.url = f"http://127.0.0.1:{self.port}"
        self.pf = None
        self.http = Http(self.url)
        self.http.headers["Authorization"] = f"Bearer {self.token}"
        self.af_token = None
        if profile == "single-host":
            self.pf = None

    # ---- helpers -----------------------------------------------------------
    def is_airflow(self) -> bool:
        return "airflow" in self.name

    def container_map(self) -> dict[str, str]:
        if self.name == "rustflow":
            return {"rustflow": "rfbench-rustflow"}
        if self.name == "airflow-local":
            return {"postgres": "rfbench-postgres", "api-server": "rfbench-airflow-apiserver",
                    "scheduler": "rfbench-airflow-scheduler",
                    "dag-processor": "rfbench-airflow-dag-processor"}
        if self.name == "airflow-celery":
            return {"postgres": "rfbench-postgres", "redis": "rfbench-redis",
                    "api-server": "rfbench-airflow-apiserver",
                    "scheduler": "rfbench-airflow-scheduler",
                    "dag-processor": "rfbench-airflow-dag-processor",
                    "worker": "rfbench-airflow-worker"}
        return {}

    def core_components(self) -> list[str]:
        if "rustflow" in self.name:
            return ["rustflow"]
        if self.name == "airflow-celery":
            return ["api-server", "scheduler", "dag-processor", "worker"]
        return ["api-server", "scheduler", "dag-processor"]

    def compose_file(self) -> Path:
        return CFG / ("rustflow/compose.yaml" if self.name == "rustflow" else "airflow/compose.yaml")

    def compose_env(self) -> dict:
        env = dict(os.environ)
        sink = self.workdir / "sink"
        sink.mkdir(parents=True, exist_ok=True)
        os.chmod(sink, 0o777)
        env.update({"BENCH_SINK_HOST": str(sink), "BENCH_PARALLELISM": "32",
                    "BENCH_ENGINE_LABEL": self.name,
                    "AIRFLOW_BENCH_IMAGE": "rustflow-bench/airflow:3.1.7",
                    "RUSTFLOW_BENCH_IMAGE": "rustflow-bench/rustflow:dev"})
        if self.name == "rustflow":
            pipes = self.workdir / "pipelines"
            pipes.mkdir(parents=True, exist_ok=True)
            os.chmod(pipes, 0o777)
            env.update({"BENCH_PIPELINES_HOST": str(pipes),
                        "BENCH_TOKEN_FILE": str(self.token_file)})
        else:
            env["AIRFLOW_EXECUTOR"] = "CeleryExecutor" if self.name == "airflow-celery" else "LocalExecutor"
        return env

    def compose(self, *args, env=None, timeout=600):
        return run(["docker", "compose", "-f", str(self.compose_file()), *args],
                   env=env or self.compose_env(), timeout=timeout)

    # ---- kind helpers ------------------------------------------------------
    def kubectl(self, *args, timeout=300, check=False, input_text=None):
        return run(["kubectl", *args], timeout=timeout, check=check, input_text=input_text)

    def pf_start(self):
        if self.profile != "kind":
            return
        self.pf_kill()
        target = "deploy/rustflow" if self.name == "rustflow-k8s" else "svc/airflow-api-server"
        port = free_port()
        self.port = port
        self.url = f"http://127.0.0.1:{port}"
        self.http = Http(self.url)
        self.http.headers["Authorization"] = f"Bearer {self.token}"
        self.pf = subprocess.Popen(
            ["kubectl", "-n", self.ns, "port-forward", target, f"{port}:8080"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def pf_kill(self):
        if self.pf is not None:
            try:
                self.pf.terminate()
                self.pf.wait(timeout=3)
            except Exception:
                try:
                    self.pf.kill()
                except Exception:
                    pass
            self.pf = None

    def pf_ensure(self):
        if self.profile != "kind":
            return
        if self.pf is None or self.pf.poll() is not None:
            self.pf_start()

    # ---- lifecycle ---------------------------------------------------------
    def down(self):
        log(f"{self.name}: down")
        if self.profile == "single-host":
            env = self.compose_env()
            if self.is_airflow():
                p = self.compose("--profile", "local", "--profile", "celery", "down", "-v",
                                 "--remove-orphans", env=env, timeout=180)
            else:
                p = self.compose("down", "-v", "--remove-orphans", env=env, timeout=180)
            if p.returncode != 0:
                raise RuntimeError(f"compose down failed: {p.stderr[-1000:]}")
            return
        self.pf_kill()
        if self.name == "rustflow-k8s":
            self.kubectl("delete", "namespace", self.ns, "--wait=true", timeout=300)
        else:
            run(["helm", "uninstall", "airflow", "-n", self.ns, "--wait"], timeout=600)
            self.kubectl("delete", "namespace", self.ns, "--wait=true", timeout=300)

    def launch(self):
        """Start the engine from a clean state.  The caller times this + wait_ready."""
        log(f"{self.name}: launch")
        if self.profile == "single-host":
            env = self.compose_env()
            if self.name == "rustflow":
                self.compose("up", "-d", env=env, timeout=300)
            else:
                prof = "celery" if self.name == "airflow-celery" else "local"
                self.compose("--profile", prof, "up", "-d", env=env, timeout=600)
            return
        if self.name == "rustflow-k8s":
            self.kubectl("apply", "-f", str(CFG / "rustflow/k8s.yaml"), timeout=120)
            sec = self.kubectl("-n", self.ns, "create", "secret", "generic", "rfbench-token",
                               f"--from-file=api-token={self.token_file}", "--dry-run=client",
                               "-o", "yaml", timeout=60, check=True).stdout
            self.kubectl("apply", "-f", "-", input_text=sec, timeout=60, check=True)
            self.kubectl("-n", self.ns, "rollout", "status", "deploy/rustflow", "--timeout=300s",
                         timeout=320, check=True)
            self.pf_start()
            return
        nsy = self.kubectl("create", "namespace", self.ns, "--dry-run=client", "-o", "yaml",
                           timeout=60, check=True).stdout
        self.kubectl("apply", "-f", "-", input_text=nsy, timeout=60, check=True)
        extra = []
        if self.name == "airflow-multi":
            extra = ["-f", str(CFG / "airflow/kind/values-multi.yaml")]
        p = run(["helm", "upgrade", "--install", "airflow", "apache-airflow/airflow",
                 "--version", self.chart_version, "-n", self.ns,
                 "-f", str(CFG / "airflow/kind/values-kubernetes.yaml"), *extra,
                 "--wait", "--timeout", "15m"], timeout=960)
        if p.returncode != 0:
            raise RuntimeError(f"helm install failed: {p.stderr[-1500:]}")
        self.pf_start()

    def warm_restart(self) -> list[float]:
        """Restart the serving components with state retained.

        Returns the old container's death timestamps (ms since the epoch)
        when the harness can see them (single-host RustFlow), so the caller
        can split the restart into stop and start-to-ready; an empty list
        means the split is not observable (kind rolls pods over, Airflow
        restarts several containers).
        """
        log(f"{self.name}: warm restart")
        if self.profile == "single-host":
            env = self.compose_env()
            if self.name == "rustflow":
                watcher = DockerEvents("rfbench-rustflow")
                try:
                    self.compose("restart", "rustflow", env=env, timeout=180)
                finally:
                    events = watcher.finish()
                return die_times_ms(events)
            else:
                svcs = ["airflow-apiserver", "airflow-scheduler", "airflow-dag-processor"]
                if self.name == "airflow-celery":
                    svcs.append("airflow-worker")
                self.compose("restart", *svcs, env=env, timeout=240)
            return []
        # With LocalExecutor in the executor list (airflow-multi) the chart runs the
        # scheduler as a StatefulSet; with KubernetesExecutor alone it is a Deployment.
        sched = "sts/airflow-scheduler" if self.name == "airflow-multi" else "deploy/airflow-scheduler"
        dep = ["deploy/rustflow"] if self.name == "rustflow-k8s" else [
            "deploy/airflow-api-server", sched, "deploy/airflow-dag-processor"]
        self.kubectl("-n", self.ns, "rollout", "restart", *dep, timeout=120, check=True)
        # Wait for the new pods before reconnecting, so readiness is not answered by
        # an old pod during the rolling update (and back-to-back restarts are not
        # issued within the same second, which kubectl refuses).
        for d in dep:
            self.kubectl("-n", self.ns, "rollout", "status", d, "--timeout=600s",
                         timeout=620, check=True)
        self.pf_kill()
        self.pf_start()
        return []

    # ---- readiness ---------------------------------------------------------
    def _af_headers(self):
        if not self.af_token:
            return None
        self.http.headers["Authorization"] = f"Bearer {self.af_token}"
        return self.http.headers

    def validated(self) -> tuple[bool, str]:
        """Health + a usable authenticated task query."""
        if self.is_airflow():
            st, _ = Http(self.url, timeout=5).call("GET", "/api/v2/monitor/health")
            if st != 200:
                return False, f"health={st}"
            if not self.af_token:
                st, body = self.http.call("POST", "/auth/token",
                                          {"username": self.user, "password": self.password})
                if st in (200, 201) and body.get("access_token"):
                    self.af_token = body["access_token"]
                else:
                    return False, f"token={st}"
            self._af_headers()
            st, body = self.http.call("GET", "/api/v2/dags?limit=1")
            if st != 200:
                if st in (401, 403):
                    self.af_token = None
                return False, f"dags={st}"
            return True, "ok"
        st, _ = self.http.call("GET", "/api/v1/health/ready")
        if st != 200:
            return False, f"health={st}"
        st, body = self.http.call("GET", "/api/v1/workflows")
        if st != 200:
            return False, f"workflows={st}"
        return True, "ok"

    def wait_ready(self, timeout_s: float) -> tuple[bool, float, str]:
        t0 = mono_ms()
        deadline = time.monotonic() + timeout_s
        detail = "timeout"
        while time.monotonic() < deadline:
            self.pf_ensure()
            ok, detail = self.validated()
            if ok:
                return True, mono_ms() - t0, detail
            time.sleep(0.5 if self.profile == "kind" else 0.05)
        return False, mono_ms() - t0, detail

    def state(self, seed_run_id: str | None = None):
        out: dict = {}
        if self.is_airflow():
            self._af_headers()
            st, body = self.http.call("GET", "/api/v2/dags?limit=100")
            if st != 200:
                return {"error": f"dags={st}"}
            dags = body.get("dags", [])
            out: dict = {"dags": sorted(d.get("dag_id") for d in dags),
                         "total_entries": body.get("total_entries", len(dags))}
        else:
            st, body = self.http.call("GET", "/api/v1/workflows")
            if st != 200:
                return {"error": f"workflows={st}"}
            out = {"workflows": sorted(w.get("name") for w in body.get("workflows", []))}
        if seed_run_id:
            out["seed_run"] = {"id": seed_run_id, "state": self.seed_state(seed_run_id)}
        return out

    # ---- warm state check --------------------------------------------------
    def seed_visible(self, timeout_s: float = 60.0) -> bool:
        """Wait until the seed workflow (or Airflow DAG) is loaded."""
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if self.is_airflow():
                self._af_headers()
                if self.http.call("GET", f"/api/v2/dags/{SEED_DAG}")[0] == 200:
                    return True
            else:
                st, body = self.http.call("GET", "/api/v1/workflows")
                if st == 200 and SEED_WORKFLOW in {w.get("name")
                                                   for w in body.get("workflows", [])}:
                    return True
            time.sleep(0.2)
        return False

    def seed_state(self, run_id: str) -> str | None:
        if self.is_airflow():
            self._af_headers()
            st, body = self.http.call("GET", f"/api/v2/dags/{SEED_DAG}/dagRuns/{run_id}")
            return body.get("state") if st == 200 else None
        st, body = self.http.call("GET", f"/api/v1/runs/{run_id}")
        return body.get("state") if st == 200 else None

    def seed_run(self, timeout_s: float = 240.0) -> dict:
        """Run one empty workflow to completion before the warm restarts.

        Without a finished run the "state retained" comparison looks at two
        empty states and proves nothing (bug 9 of the 2026-12-19 run).
        """
        rec: dict = {"ok": False, "engine_run_id": None, "state": None, "error": ""}
        t0 = mono_ms()
        try:
            if not self.seed_visible():
                raise RuntimeError("seed not loaded by the engine")
            if self.is_airflow():
                self._af_headers()
                st, body = self.http.call("PATCH", f"/api/v2/dags/{SEED_DAG}?update_mask=is_paused",
                                          {"is_paused": False})
                if st != 200:
                    raise RuntimeError(f"unpause seed: {st} {body}")
                rid = f"b02-seed-{now_ms()}"
                st, body = self.http.call("POST", f"/api/v2/dags/{SEED_DAG}/dagRuns",
                                          {"dag_run_id": rid, "logical_date": None})
                if st not in (200, 201):
                    raise RuntimeError(f"trigger seed: {st} {body}")
                rec["engine_run_id"] = body.get("dag_run_id", rid)
                terminal = AF_TERMINAL
            else:
                st, body = self.http.call(
                    "POST", f"/api/v1/workflows/{SEED_WORKFLOW}/runs", None,
                    headers={"Idempotency-Key": f"b02-seed-{now_ms()}"})
                if st not in (200, 201):
                    raise RuntimeError(f"trigger seed: {st} {body}")
                rec["engine_run_id"] = body["run_id"]
                terminal = RF_TERMINAL
            deadline = time.monotonic() + timeout_s
            while time.monotonic() < deadline:
                rec["state"] = self.seed_state(rec["engine_run_id"])
                if rec["state"] in terminal:
                    break
                time.sleep(1.0)
            rec["ok"] = rec["state"] in ("succeeded", "success")
            if not rec["ok"] and not rec["error"]:
                rec["error"] = f"seed run ended {rec['state']!r} after {timeout_s:.0f}s"
        except Exception as e:
            rec["error"] = str(e)[:300]
        rec["elapsed_ms"] = round(mono_ms() - t0, 2)
        return rec

    # ---- sampling ----------------------------------------------------------
    def sample_once(self) -> dict:
        if self.profile == "single-host":
            comps, core_rss, total = {}, 0.0, 0.0
            for comp, cname in self.container_map().items():
                try:
                    p = docker_cgroup(cname)
                    mem = cgroup_mem_mib(p)
                    comps[comp] = round(mem, 2)
                    total += mem
                    if comp in self.core_components():
                        core_rss += sum(proc_rss_mib(pid) for pid in cgroup_pids(p))
                except Exception:
                    comps[comp] = None
            return {"core_rss_mib": round(core_rss, 2) if core_rss else None,
                    "total_mem_mib": round(total, 2) if total else None,
                    "components": comps}
        p = self.kubectl("top", "pods", "-n", self.ns, "--no-headers", timeout=30)
        comps = {}
        for line in p.stdout.splitlines():
            parts = line.split()
            if len(parts) < 3:
                continue
            pod, mem = parts[0], parse_qty_mi(parts[2])
            if "rustflow" in pod:
                c = "rustflow"
            else:
                c = "task-pods"
                for cand in ("scheduler", "api-server", "dag-processor", "postgresql",
                             "redis", "worker"):
                    if cand in pod:
                        c = cand
                        break
            comps[c] = comps.get(c, 0.0) + mem
        core = [c for c in self.core_components() if c in comps]
        total = sum(comps.values()) if comps else None
        return {"core_rss_mib": round(sum(comps[c] for c in core), 2) if core else None,
                "total_mem_mib": round(total, 2) if total is not None else None,
                "components": {k: round(v, 2) for k, v in comps.items()}}

    def teardown(self):
        self.pf_kill()
        if self.profile == "single-host":
            self.down()
        else:
            self.down()


# ---- kind cluster bootstrap -------------------------------------------------
def kind_setup(workdir: Path, engines: list[str]) -> None:
    if not any(e in ("rustflow-k8s", "airflow-k8s", "airflow-multi") for e in engines):
        return
    clusters = run(["kind", "get", "clusters"], timeout=60).stdout.split()
    created = "rfbench" not in clusters
    if created:
        cfg = (CFG / "airflow/kind/cluster.yaml").read_text().replace("${BENCH_ROOT}", str(workdir))
        (workdir / "cluster.yaml").write_text(cfg)
        log("kind: creating cluster")
        p = run(["kind", "create", "cluster", "--config", str(workdir / "cluster.yaml"),
                 "--wait", "180s"], timeout=300)
        if p.returncode != 0:
            raise RuntimeError(f"kind create failed: {p.stderr[-1500:]}")
    log("kind: loading images")
    p = run(["kind", "load", "docker-image", "--name", "rfbench",
             "rustflow-bench/rustflow:dev", "rustflow-bench/airflow:3.1.7"], timeout=900)
    if p.returncode != 0:
        raise RuntimeError(f"kind load failed: {p.stderr[-1000:]}")
    run(["helm", "repo", "add", "apache-airflow", "https://airflow.apache.org"], timeout=120)
    p = run(["kubectl", "apply", "-f", str(CFG / "airflow/kind/metrics-server.yaml")], timeout=120)
    if p.returncode != 0:
        raise RuntimeError(f"metrics-server apply failed: {p.stderr[-1000:]}")
    p = run(["kubectl", "-n", "kube-system", "rollout", "status", "deploy/metrics-server",
             "--timeout=240s"], timeout=260)
    if p.returncode != 0:
        raise RuntimeError(f"metrics-server rollout failed: {p.stderr[-1000:]}")


def kind_teardown_cluster() -> None:
    log("kind: deleting cluster")
    run(["kind", "delete", "cluster", "--name", "rfbench"], timeout=300)


# ---- workloads --------------------------------------------------------------
def run_b01(eng: Engine, out: Path, args) -> None:
    d = out / "B01" / eng.name
    d.mkdir(parents=True, exist_ok=True)
    rec = {"engine": eng.name, "profile": eng.profile, "idle_seconds": args.idle_seconds,
           "interval_s": (args.kind_interval if eng.profile == "kind"
                          else args.single_interval)}
    eng.down()
    t0 = mono_ms()
    try:
        eng.launch()
    except Exception as e:
        rec.update({"error": str(e), "correctness": {"pass": False}})
        (d / "summary.json").write_text(json.dumps(rec, indent=2))
        log(f"B01 {eng.name}: launch failed: {e}")
        return
    ok, ready_ms, detail = eng.wait_ready(args.ready_timeout)
    rec["startup_ms"] = round(mono_ms() - t0, 2)
    rec["startup_ready_ms"] = round(ready_ms, 2)
    rec["startup_detail"] = detail
    if not ok:
        rec.update({"correctness": {"pass": False, "reason": f"not ready: {detail}"}})
        (d / "summary.json").write_text(json.dumps(rec, indent=2))
        log(f"B01 {eng.name}: not ready: {detail}")
        eng.down()
        return
    log(f"B01 {eng.name}: ready in {rec['startup_ready_ms']:.0f} ms; warmup {args.warmup_seconds}s")
    time.sleep(args.warmup_seconds)
    interval = args.kind_interval if eng.profile == "kind" else args.single_interval
    rows, t_start = [], time.monotonic()
    next_tick = t_start
    healthy_checks, healthy_ok = 0, 0
    last_health = t_start
    while time.monotonic() - t_start < args.idle_seconds:
        s = eng.sample_once()
        rows.append({"ts_ms": now_ms(), "elapsed_s": round(time.monotonic() - t_start, 3), **s,
                     "components_json": json.dumps(s.get("components", {}), sort_keys=True)})
        now = time.monotonic()
        if now - last_health >= 60:
            last_health = now
            hk, hd = eng.validated()
            healthy_checks += 1
            healthy_ok += int(hk)
            rec.setdefault("health_detail", hd)
        next_tick += interval
        sleep_s = next_tick - time.monotonic()
        if sleep_s > 0:
            time.sleep(sleep_s)
    hk, hd = eng.validated()
    healthy_checks += 1
    healthy_ok += int(hk)
    fields = ["ts_ms", "elapsed_s", "core_rss_mib", "total_mem_mib", "components_json"]
    with (d / "samples.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k) for k in fields})
    rec.update({
        "samples": len(rows),
        "core_rss_mib": stats([r.get("core_rss_mib") for r in rows]),
        "total_mem_mib": stats([r.get("total_mem_mib") for r in rows]),
        "health_checks": {"checked": healthy_checks, "ok": healthy_ok, "last": hd},
        "last_components": rows[-1].get("components") if rows else None,
        "correctness": {"pass": bool(rows) and bool(hk) and healthy_ok == healthy_checks,
                        "reason": "healthy during idle" if hk else f"final readiness failed: {hd}"},
    })
    (d / "summary.json").write_text(json.dumps(rec, indent=2))
    log(f"B01 {eng.name}: done samples={len(rows)} core={rec['core_rss_mib']['p50']} "
        f"total={rec['total_mem_mib']['p50']} pass={rec['correctness']['pass']}")
    eng.teardown()


def run_b02(eng: Engine, out: Path, args) -> None:
    d = out / "B02" / eng.name
    d.mkdir(parents=True, exist_ok=True)
    rec: dict = {"engine": eng.name, "profile": eng.profile, "cold_requested": args.cold,
           "warm_requested": args.warm}
    cold_rows = []
    warm_rows = []
    log(f"B02 {eng.name}: cold starts x{args.cold}")
    for i in range(args.cold):
        eng.down()
        launch_err = ""
        t0 = mono_ms()
        try:
            eng.launch()
            ok, ready_ms, detail = eng.wait_ready(args.ready_timeout)
        except Exception as e:
            ok, ready_ms, detail, launch_err = False, None, "launch error", str(e)[:500]
        elapsed = mono_ms() - t0
        row = {"repeat": i, "ok": bool(ok), "elapsed_ms": round(elapsed, 2),
               "ready_wait_ms": round(ready_ms, 2) if ready_ms is not None else None,
               "detail": detail, "error": launch_err, "ts_ms": now_ms()}
        cold_rows.append(row)
        log(f"B02 {eng.name}: cold {i + 1}/{args.cold} ok={ok} {elapsed:.0f} ms ({detail})")
        if i < args.cold - 1 or args.warm == 0:
            eng.down()
    if args.warm > 0:
        # one fresh cold start, then study warm restarts with state retained
        eng.down()
        if "rustflow" in eng.name:
            # Written before launch: the pipelines directory is read at startup.
            write_seed_pipeline(eng.workdir)
        try:
            eng.launch()
            ok, _, detail = eng.wait_ready(args.ready_timeout)
        except Exception as e:
            ok, detail = False, str(e)[:500]
        if not ok:
            rec["warm_error"] = f"baseline cold start failed: {detail}"
            rec["state_check"] = {"seed": {"ok": False, "error": "baseline cold start failed"}}
        else:
            seed = eng.seed_run()
            seed_id = seed.get("engine_run_id") if seed.get("ok") else None
            rec["state_check"] = {"seed": seed}
            log(f"B02 {eng.name}: seed run {seed.get('engine_run_id')} "
                f"state={seed.get('state')} ok={seed.get('ok')} {seed.get('elapsed_ms')} ms"
                + (f" ({seed.get('error')})" if seed.get("error") else ""))
            time.sleep(2)
            before = eng.state(seed_id)
            warm_rows = []
            log(f"B02 {eng.name}: warm restarts x{args.warm}")
            for i in range(args.warm):
                t0 = mono_ms()
                wall0 = time.time() * 1000.0
                err = ""
                dies: list[float] = []
                try:
                    dies = eng.warm_restart()
                    hok, hdetail = eng.validated()
                    if not hok:
                        hok, _, hdetail = eng.wait_ready(args.ready_timeout)
                    ok_w = bool(hok)
                    detail_w = hdetail
                except Exception as e:
                    ok_w, detail_w, err = False, "restart error", str(e)[:500]
                elapsed = mono_ms() - t0
                after = eng.state(seed_id) if ok_w else {"error": "not ready"}
                same = before == after
                split = stop_split(dies, wall0, elapsed)
                stop_ms, start_ms = split if split else (None, None)
                warm_rows.append({"repeat": i, "ok": bool(ok_w and same),
                                  "ready": bool(ok_w), "state_same": same,
                                  "elapsed_ms": round(elapsed, 2),
                                  "stop_ms": stop_ms,
                                  "start_to_ready_ms": start_ms,
                                  "detail": detail_w,
                                  "error": err, "ts_ms": now_ms(),
                                  "state_before": before, "state_after": after})
                log(f"B02 {eng.name}: warm {i + 1}/{args.warm} ok={ok_w} same={same} "
                    f"{elapsed:.0f} ms (stop {stop_ms if stop_ms is not None else 'n/a'})")
            rec["state_checks"] = {"before": before,
                                   "after": warm_rows[-1]["state_after"] if warm_rows else None}
            with (d / "warm.csv").open("w", newline="") as f:
                fields = ["repeat", "ok", "ready", "state_same", "elapsed_ms", "stop_ms",
                          "start_to_ready_ms", "detail", "error", "ts_ms"]
                w = csv.DictWriter(f, fieldnames=fields)
                w.writeheader()
                for row in warm_rows:
                    w.writerow({k: row.get(k) for k in fields})
            rec["warm_rows"] = warm_rows
    else:
        warm_rows = []
    with (d / "cold.csv").open("w", newline="") as f:
        fields = ["repeat", "ok", "elapsed_ms", "ready_wait_ms", "detail", "error", "ts_ms"]
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        for row in cold_rows:
            w.writerow({k: row.get(k) for k in fields})
    rec["cold_rows"] = cold_rows
    rec["cold_elapsed_ms"] = stats([r["elapsed_ms"] for r in cold_rows if r["ok"]])
    rec["cold_ok"] = sum(1 for r in cold_rows if r["ok"])
    if args.warm > 0:
        rec["warm_rows"] = warm_rows
        rec["warm_elapsed_ms"] = stats([r["elapsed_ms"] for r in warm_rows if r["ok"]])
        rec["warm_stop_ms"] = stats([r["stop_ms"] for r in warm_rows if r["ok"]])
        rec["warm_start_to_ready_ms"] = stats([r["start_to_ready_ms"] for r in warm_rows if r["ok"]])
        rec["warm_ok"] = sum(1 for r in warm_rows if r["ok"])
    rec["correctness"] = correctness_summary(
        rec["cold_ok"], args.cold, rec.get("warm_ok", 0), args.warm,
        rec.get("state_check", {}).get("seed", {}).get("ok") if args.warm > 0 else None)
    (d / "summary.json").write_text(json.dumps(rec, indent=2))
    log(f"B02 {eng.name}: cold ok={rec['cold_ok']}/{args.cold} p50="
        f"{rec['cold_elapsed_ms']['p50']} ms; warm ok={rec.get('warm_ok', 0)}/{args.warm} "
        f"p50={rec.get('warm_elapsed_ms', {}).get('p50')} ms "
        f"(stop {rec.get('warm_stop_ms', {}).get('p50')} ms, "
        f"start-to-ready {rec.get('warm_start_to_ready_ms', {}).get('p50')} ms); "
        f"seed={rec.get('state_check', {}).get('seed', {}).get('state')} "
        f"pass={rec['correctness']['pass']}")
    eng.teardown()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--profile", choices=["single-host", "kind"], required=True)
    ap.add_argument("--engines", required=True, help="comma separated")
    ap.add_argument("--modes", default="b01,b02")
    ap.add_argument("--out", required=True)
    ap.add_argument("--idle-seconds", type=float, default=600)
    ap.add_argument("--warmup-seconds", type=float, default=30)
    ap.add_argument("--single-interval", type=float, default=1.0)
    ap.add_argument("--kind-interval", type=float, default=15.0)
    ap.add_argument("--cold", type=int, default=10)
    ap.add_argument("--warm", type=int, default=10)
    ap.add_argument("--ready-timeout", type=float, default=900)
    ap.add_argument("--keep-kind", action="store_true")
    args = ap.parse_args(argv)

    engines = [e.strip() for e in args.engines.split(",") if e.strip()]
    modes = [m.strip().lower() for m in args.modes.split(",") if m.strip()]
    out = Path(args.out).resolve()
    out.mkdir(parents=True, exist_ok=True)
    workdir = Path(tempfile.mkdtemp(prefix="rfbench-idle-"))
    os.chmod(workdir, 0o777)
    log(f"workdir {workdir}")
    try:
        if args.profile == "kind":
            kind_setup(workdir, engines)
        for name in engines:
            eng = Engine(args.profile, name, workdir, args)
            if "b01" in modes:
                run_b01(eng, out, args)
            if "b02" in modes:
                run_b02(eng, out, args)
            eng.pf_kill()
    finally:
        if args.profile == "kind" and not args.keep_kind:
            kind_teardown_cluster()
        shutil.rmtree(workdir, ignore_errors=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
