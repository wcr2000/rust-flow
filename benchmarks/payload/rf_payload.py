"""Shared benchmark payload for RustFlow and Apache Airflow.

Both engines run exactly this code, so differences in the results come from
orchestration, not from the task body. Standard library only.

Two entry points:

* ``work(...)``: called from Airflow ``@task`` functions.
* ``python -m rf_payload ...``: called as a RustFlow command task.

Every successful call appends one JSON line to ``<sink>/effects.jsonl``:
the engine, pipeline, task, item, a deterministic result hash and the wall
clock time (ns) at which user code started and ended. The collectors use
these lines for engine-neutral timings and the equivalence check uses them
to prove both engines did the same work.
"""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import sys
import time
from pathlib import Path

# Recorded as early as possible: the first moment user code runs.
_IMPORTED_AT_NS = time.time_ns()

MODES = ("sleep", "cpu")


def result_hash(pipeline: str, task_id: str, item: str | None, seed: str) -> str:
    """Deterministic result for a task; identical across engines and runs."""
    text = f"{seed}|{pipeline}|{task_id}|{item if item is not None else ''}"
    return hashlib.sha256(text.encode()).hexdigest()


def _burn_cpu(seconds: float) -> None:
    end = time.monotonic() + seconds
    h = hashlib.sha256()
    while time.monotonic() < end:
        for _ in range(1000):
            h.update(b"rustflow-bench")


def _append_locked(path: Path, line: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        try:
            f.write(line + "\n")
            f.flush()
            os.fsync(f.fileno())
        finally:
            fcntl.flock(f, fcntl.LOCK_UN)


def _call_number(sink: Path, pipeline: str, task_id: str) -> int:
    """Count calls per (pipeline, task) and return this call's number, from 0.

    The engines under test do not all give the task its run id, so deliberate
    failures are driven by a per-task counter. That is only correct when runs
    of the pipeline are serial, which the workloads that use it guarantee.
    """
    counter = sink / "counters" / f"{pipeline}.{task_id}.count"
    counter.parent.mkdir(parents=True, exist_ok=True)
    with open(counter, "a+", encoding="utf-8") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        try:
            f.seek(0)
            raw = f.read().strip()
            n = int(raw) if raw else 0
            f.seek(0)
            f.truncate()
            f.write(str(n + 1))
            f.flush()
        finally:
            fcntl.flock(f, fcntl.LOCK_UN)
    return n


class PayloadFailure(RuntimeError):
    """Deliberate failure used by the retry workload."""


def work(
    *,
    engine: str,
    pipeline: str,
    task_id: str,
    duration_s: float,
    sink: str,
    item: str | None = None,
    mode: str = "sleep",
    seed: str = "rf-bench-1",
    flaky: bool = False,
    fail_every: int = 0,
    started_ns: int | None = None,
) -> dict:
    """Run the payload and record one effect line. Returns a small dict.

    The return value is deliberately small (a hash and a count) so that it is
    a realistic task output for both engines.
    """
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}")
    if duration_s < 0:
        raise ValueError("duration_s must be >= 0")
    start_ns = started_ns if started_ns is not None else time.time_ns()
    sink_dir = Path(sink)
    if flaky and fail_every:
        raise ValueError("flaky and fail_every are exclusive")
    if flaky and _call_number(sink_dir, pipeline, task_id) % 2 == 0:
        # attempt 1 of each serial run fails, attempt 2 passes
        raise PayloadFailure(f"deliberate first-attempt failure for {pipeline}.{task_id}")
    if fail_every and _call_number(sink_dir, pipeline, task_id) % fail_every == fail_every - 1:
        raise PayloadFailure(f"deliberate failure (every {fail_every}th run) for {pipeline}.{task_id}")
    if mode == "sleep":
        time.sleep(duration_s)
    else:
        _burn_cpu(duration_s)
    digest = result_hash(pipeline, task_id, item, seed)
    end_ns = time.time_ns()
    _append_locked(
        sink_dir / "effects.jsonl",
        json.dumps(
            {
                "engine": engine,
                "pipeline": pipeline,
                "task_id": task_id,
                "item": item,
                "result_hash": digest,
                "user_start_ns": start_ns,
                "user_end_ns": end_ns,
                "pid": os.getpid(),
            },
            sort_keys=True,
        ),
    )
    return {"result_hash": digest, "count": 1}


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="rf_payload", description=__doc__.splitlines()[0])
    p.add_argument("--engine", required=True)
    p.add_argument("--pipeline", required=True)
    p.add_argument("--task", required=True, dest="task_id")
    p.add_argument("--duration", required=True, type=float, dest="duration_s")
    p.add_argument("--sink", required=True)
    p.add_argument("--item")
    p.add_argument("--mode", default="sleep", choices=MODES)
    p.add_argument("--seed", default="rf-bench-1")
    p.add_argument("--flaky", action="store_true")
    p.add_argument("--fail-every", type=int, default=0, dest="fail_every")
    a = p.parse_args(argv)
    try:
        out = work(
            engine=a.engine,
            pipeline=a.pipeline,
            task_id=a.task_id,
            duration_s=a.duration_s,
            sink=a.sink,
            item=a.item,
            mode=a.mode,
            seed=a.seed,
            flaky=a.flaky,
            fail_every=a.fail_every,
            started_ns=_IMPORTED_AT_NS,
        )
    except PayloadFailure as e:
        print(str(e), file=sys.stderr)
        return 1
    print(json.dumps(out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
