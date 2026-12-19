"""Expand benchmarks/config/workloads.json into engine-neutral pipelines.

Both the Airflow DAG fixture and the RustFlow pipeline generator call
``pipelines(...)``, so the two engines get identical graphs. Standard library
only; importing this module has no side effects (safe at DAG parse time).

This is benchmark harness code, not part of RustFlow. The task body both
engines run is the native binary built from benchmarks/payload (Rust).
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path

DEFAULT_SPEC = Path(__file__).resolve().parent.parent / "config" / "workloads.json"


@dataclass(frozen=True)
class TaskDef:
    task_id: str
    duration_s: float
    depends_on: tuple[str, ...] = ()
    max_attempts: int = 1
    retry_delay_s: int = 0
    timeout_s: int | None = None
    flaky: bool = False
    fail_every: int = 0
    trigger_rule: str = "all_success"
    # Dynamic mapping: the task runs once per element of this upstream task's output.
    map_over: str | None = None
    max_concurrency: int | None = None
    # Produces the list for a mapped task instead of running the payload.
    emits_items: int | None = None


@dataclass(frozen=True)
class PipelineDef:
    name: str
    workload: str
    tasks: tuple[TaskDef, ...]
    schedule: str | None = None
    # Cap on concurrently running tasks for this pipeline (Airflow max_active_tasks,
    # RustFlow serve --parallel when the workload runs alone).
    concurrency: int | None = None
    rustflow_supported: bool = True
    notes: tuple[str, ...] = field(default_factory=tuple)


def fnv1a64(data: bytes) -> int:
    """FNV-1a 64-bit, identical to the payload binary's hash."""
    h = 0xCBF29CE484222325
    for b in data:
        h ^= b
        h = (h * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return h


def result_hash(pipeline: str, task_id: str, item: str | None, seed: str) -> str:
    """The payload's deterministic result for a task (16 hex digits)."""
    text = f"{seed}|{pipeline}|{task_id}|{item if item is not None else ''}"
    return f"{fnv1a64(text.encode()):016x}"


def load_spec(path: str | os.PathLike | None = None) -> dict:
    p = Path(path) if path else Path(os.environ.get("BENCH_WORKLOADS_FILE", DEFAULT_SPEC))
    with open(p, encoding="utf-8") as f:
        spec = json.load(f)
    if spec.get("version") != 1:
        raise ValueError(f"unsupported workloads.json version: {spec.get('version')!r}")
    return spec


def duration_tag(seconds: float) -> str:
    if seconds < 1:
        return f"d{int(round(seconds * 1000))}ms"
    if float(seconds).is_integer():
        return f"d{int(seconds)}s"
    return "d" + str(seconds).replace(".", "p") + "s"


def _chain(n: int, seconds: float, prefix: str = "t") -> list[TaskDef]:
    tasks = []
    for i in range(1, n + 1):
        tid = f"{prefix}{i:02d}"
        deps = (f"{prefix}{i - 1:02d}",) if i > 1 else ()
        tasks.append(TaskDef(task_id=tid, duration_s=seconds, depends_on=deps))
    return tasks


def _supported(w: dict) -> bool:
    return w.get("rustflow") == "supported"


def pipelines(spec: dict, only: list[str] | None = None) -> list[PipelineDef]:
    """Return every pipeline of the selected workloads (all when ``only`` is None)."""
    out: list[PipelineDef] = []
    ws = spec["workloads"]
    for name, w in ws.items():
        if only and name not in only:
            continue
        sup = _supported(w)
        if name == "w1_sequential":
            for d in w["task_seconds"]:
                out.append(PipelineDef(f"w1_seq_{duration_tag(d)}", name,
                                       tuple(_chain(w["chain_length"], d)), rustflow_supported=sup))
        elif name in ("w2_fanout_static", "w2_fanout_mapped"):
            mapped = name.endswith("mapped")
            for d in w["task_seconds"]:
                for c in w["concurrency"]:
                    pname = f"w2_{'mapped' if mapped else 'static'}_{duration_tag(d)}_c{c}"
                    width = w["width"]
                    if mapped:
                        tasks = (
                            TaskDef("items", 0.0, emits_items=width),
                            TaskDef("work", d, depends_on=("items",), map_over="items",
                                    max_concurrency=c),
                            TaskDef("join", d, depends_on=("work",), trigger_rule="all_done"),
                        )
                    else:
                        start = TaskDef("start", d)
                        mids = [TaskDef(f"w{i:03d}", d, depends_on=("start",)) for i in range(width)]
                        join = TaskDef("join", d, depends_on=tuple(m.task_id for m in mids))
                        tasks = (start, *mids, join)
                    out.append(PipelineDef(pname, name, tuple(tasks), concurrency=c,
                                           rustflow_supported=sup))
        elif name == "w3_retry_timeout":
            tasks = (
                TaskDef("flaky", w["flaky_task_seconds"], max_attempts=w["max_attempts"],
                        retry_delay_s=w["retry_delay_seconds"], flaky=True),
                TaskDef("after_flaky", w["flaky_task_seconds"], depends_on=("flaky",)),
                TaskDef("too_slow", w["timeout_task_sleep_seconds"], timeout_s=w["timeout_seconds"]),
            )
            out.append(PipelineDef("w3_retry_timeout", name, tasks, rustflow_supported=sup,
                                   notes=("run ends failed: too_slow times out by design",)))
        elif name == "w4_short_tasks_load":
            for d in w["task_seconds"]:
                for i in range(1, w["pipelines"] + 1):
                    out.append(PipelineDef(f"w4_p{i:02d}_{duration_tag(d)}", name,
                                           tuple(_chain(w["chain_length"], d)),
                                           rustflow_supported=sup))
        elif name == "w5_cron_fleet":
            d = w["task_seconds"][0]
            for i in range(1, w["every_minute"] + 1):
                out.append(PipelineDef(f"w5_m{i:02d}", name, tuple(_chain(w["chain_length"], d)),
                                       schedule="* * * * *", rustflow_supported=sup))
            for i in range(1, w["every_5_minutes"] + 1):
                out.append(PipelineDef(f"w5_f{i:02d}", name, tuple(_chain(w["chain_length"], d)),
                                       schedule="*/5 * * * *", rustflow_supported=sup))
        elif name == "w6_notify_branches":
            d = w["task_seconds"][0]
            chain = _chain(w["chain_length"], d)
            last = chain[-1]
            chain[-1] = TaskDef(last.task_id, d, depends_on=last.depends_on,
                                fail_every=w["fail_every_nth_run"])
            deps = tuple(t.task_id for t in chain)
            tasks = (*chain,
                     TaskDef("notify_success", 0.1, depends_on=(last.task_id,),
                             trigger_rule="all_success"),
                     TaskDef("notify_failure", 0.1, depends_on=deps, trigger_rule="one_failed"))
            out.append(PipelineDef("w6_notify", name, tasks, rustflow_supported=sup))
        else:
            raise ValueError(f"unknown workload {name!r}")
    return out


def validate(pls: list[PipelineDef]) -> None:
    """Basic structural checks shared by the generators and tests."""
    names = set()
    for p in pls:
        if p.name in names:
            raise ValueError(f"duplicate pipeline {p.name}")
        names.add(p.name)
        ids = {t.task_id for t in p.tasks}
        if len(ids) != len(p.tasks):
            raise ValueError(f"duplicate task id in {p.name}")
        for t in p.tasks:
            for d in t.depends_on:
                if d not in ids:
                    raise ValueError(f"{p.name}.{t.task_id} depends on unknown {d}")
            if t.map_over and t.map_over not in t.depends_on:
                raise ValueError(f"{p.name}.{t.task_id} maps over a task it does not depend on")
