"""Benchmark DAGs for Apache Airflow 3.1.x, generated from workloads.json.

Original code written for the RustFlow benchmark suite. Every DAG is built
from the same engine-neutral definitions (bench_spec.py) as the RustFlow
pipelines, and every task runs the same native payload binary
(benchmarks/payload, Rust) as a subprocess with an explicit argv and no
shell, exactly as RustFlow runs it. Airflow needs this Python file to define
the DAGs; the task body itself is not Python.

Environment:
  BENCH_PAYLOAD_BIN     payload binary (default /opt/bench/bin/rf-bench-payload)
  BENCH_SINK            directory for effect records (default /bench/sink)
  BENCH_ENGINE_LABEL    label written into effect records (default "airflow")
  BENCH_TASK_EXECUTOR   if set, default_args executor (multi-executor setups)
  BENCH_WORKLOADS       optional comma list of workloads to register

All DAGs are created paused-at-creation by the deployment config; the driver
unpauses only the DAGs of the workload being measured.
"""

from __future__ import annotations

import os
import subprocess
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, task

import bench_spec

PAYLOAD = os.environ.get("BENCH_PAYLOAD_BIN", "/opt/bench/bin/rf-bench-payload")
SINK = os.environ.get("BENCH_SINK", "/bench/sink")
ENGINE = os.environ.get("BENCH_ENGINE_LABEL", "airflow")
EXECUTOR = os.environ.get("BENCH_TASK_EXECUTOR") or None
ONLY = [w for w in os.environ.get("BENCH_WORKLOADS", "").split(",") if w] or None


def _fmt(seconds: float) -> str:
    return str(int(seconds)) if float(seconds).is_integer() else repr(float(seconds))


def _payload(pipeline: str, task_id: str, duration_s: float, flaky: bool, fail_every: int,
             seed: str, item: str | None = None) -> str:
    argv = [PAYLOAD, "--engine", ENGINE, "--pipeline", pipeline, "--task", task_id,
            "--duration", _fmt(duration_s), "--sink", SINK, "--seed", seed]
    if item is not None:
        argv += ["--item", item]
    if flaky:
        argv.append("--flaky")
    if fail_every:
        argv += ["--fail-every", str(fail_every)]
    # check=True: a non-zero exit fails the task, as in RustFlow. On a timeout
    # Airflow interrupts run(), which kills the child before re-raising.
    out = subprocess.run(argv, check=True, capture_output=True, text=True)
    return out.stdout.strip()  # small JSON line, stored as the task's XCom


def _task_kwargs(t: bench_spec.TaskDef) -> dict:
    kw: dict = {
        "task_id": t.task_id,
        "retries": max(t.max_attempts - 1, 0),
        "retry_delay": timedelta(seconds=t.retry_delay_s),
        "trigger_rule": t.trigger_rule,
    }
    if t.timeout_s is not None:
        kw["execution_timeout"] = timedelta(seconds=t.timeout_s)
    if t.max_concurrency is not None:
        kw["max_active_tis_per_dag"] = t.max_concurrency
    return kw


def _build(p: bench_spec.PipelineDef, seed: str):
    default_args = {"retries": 0}
    if EXECUTOR:
        default_args["executor"] = EXECUTOR

    @dag(
        dag_id=p.name,
        schedule=p.schedule,
        start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
        catchup=False,
        max_active_tasks=p.concurrency or 16,
        max_active_runs=64,
        default_args=default_args,
        tags=["rustflow-bench", p.workload],
    )
    def _dag():
        refs = {}
        for t in p.tasks:
            if t.emits_items is not None:
                n = t.emits_items

                @task(**_task_kwargs(t))
                def make_items(n=n) -> list[str]:
                    return [f"{i:03d}" for i in range(n)]

                refs[t.task_id] = make_items()
            elif t.map_over is not None:

                @task(**_task_kwargs(t))
                def mapped(item: str, pipeline: str, tid: str, d: float) -> str:
                    return _payload(pipeline, tid, d, False, 0, seed, item=item)

                refs[t.task_id] = mapped.partial(pipeline=p.name, tid=t.task_id,
                                                 d=t.duration_s).expand(item=refs[t.map_over])
            else:

                @task(**_task_kwargs(t))
                def run(pipeline: str, tid: str, d: float, flaky: bool, fail_every: int) -> str:
                    return _payload(pipeline, tid, d, flaky, fail_every, seed)

                refs[t.task_id] = run(p.name, t.task_id, t.duration_s, t.flaky, t.fail_every)
        for t in p.tasks:
            for dep in t.depends_on:
                if t.map_over == dep:
                    continue  # already wired by expand()
                refs[dep] >> refs[t.task_id]

    return _dag()


_SPEC = bench_spec.load_spec()
_PIPELINES = bench_spec.pipelines(_SPEC, only=ONLY)
bench_spec.validate(_PIPELINES)
for _p in _PIPELINES:
    globals()[_p.name] = _build(_p, _SPEC["seed"])
