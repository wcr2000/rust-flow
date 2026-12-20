"""Harness-only Airflow DAG: one empty task for the B02 warm state check.

Not a benchmark workload: idle_start.py triggers it once before the warm
restarts so the "state retained" comparison sees a finished run on both sides
of the restart (bug 9 of the 2026-12-19 run). It is not listed in
workloads.json, and check_airflow_dags.py only loads bench_dags.py, so it is
not counted as a workload DAG.
"""

from __future__ import annotations

import os
import subprocess
from datetime import datetime, timezone

from airflow.sdk import dag, task

PAYLOAD = os.environ.get("BENCH_PAYLOAD_BIN", "/opt/bench/bin/rf-bench-payload")
SINK = os.environ.get("BENCH_SINK", "/bench/sink")
ENGINE = os.environ.get("BENCH_ENGINE_LABEL", "airflow")
EXECUTOR = os.environ.get("BENCH_TASK_EXECUTOR") or None


def _default_args() -> dict:
    d: dict = {"retries": 0}
    if EXECUTOR:
        d["executor"] = EXECUTOR
    return d


@dag(
    dag_id="bench_seed",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=_default_args(),
    tags=["rustflow-bench", "harness"],
)
def bench_seed():
    @task
    def seed() -> str:
        out = subprocess.run(
            [PAYLOAD, "--engine", ENGINE, "--pipeline", "bench_seed", "--task", "seed",
             "--duration", "0", "--sink", SINK, "--seed", "rf-bench-seed"],
            check=True, capture_output=True, text=True)
        return out.stdout.strip()

    seed()


bench_seed()
