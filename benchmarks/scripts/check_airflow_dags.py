#!/usr/bin/env python3
"""Import the benchmark DAG file with Airflow installed and check its DAGs.

  python3 benchmarks/scripts/check_airflow_dags.py   (with apache-airflow 3.1.x installed)

Fails if the file does not import, if the DAG ids differ from the pipelines in
workloads.json, or if a DAG's task count differs from its definition (mapped
tasks count once). Needs apache-airflow 3.1.x; runs no tasks and needs no DB.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "payload"))

import bench_spec  # noqa: E402


def main() -> int:
    from airflow.sdk import DAG

    path = HERE.parent / "fixtures" / "airflow" / "dags" / "bench_dags.py"
    spec = importlib.util.spec_from_file_location("bench_dags", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    dags = {v.dag_id: v for v in vars(mod).values() if isinstance(v, DAG)}
    expected = {p.name: p for p in bench_spec.pipelines(bench_spec.load_spec())}
    problems = []
    if set(dags) != set(expected):
        problems.append(f"DAG ids differ: missing {sorted(set(expected) - set(dags))}, "
                        f"extra {sorted(set(dags) - set(expected))}")
    for name, p in expected.items():
        d = dags.get(name)
        if d is None:
            continue
        if len(d.task_ids) != len(p.tasks):
            problems.append(f"{name}: {len(d.task_ids)} tasks, expected {len(p.tasks)}")
        for t in p.tasks:
            at = d.get_task(t.task_id)
            want_up = set(t.depends_on)
            if set(at.upstream_task_ids) != want_up:
                problems.append(f"{name}.{t.task_id}: upstream {sorted(at.upstream_task_ids)} != {sorted(want_up)}")
            if at.retries != max(t.max_attempts - 1, 0):
                problems.append(f"{name}.{t.task_id}: retries {at.retries}")
            if str(at.trigger_rule) not in (t.trigger_rule, f"TriggerRule.{t.trigger_rule.upper()}"):
                problems.append(f"{name}.{t.task_id}: trigger rule {at.trigger_rule}")
    for msg in problems:
        print("FAIL", msg)
    print(f"checked {len(dags)} DAGs, {len(problems)} problems")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
