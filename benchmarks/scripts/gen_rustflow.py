#!/usr/bin/env python3
"""Generate RustFlow YAML v1 pipelines for one benchmark workload.

Usage:
  gen_rustflow.py --workload w1_sequential --out DIR --sink /abs/sink \
      [--payload-bin /usr/local/bin/rf-bench-payload] \
      [--engine-label rustflow] [--spec benchmarks/config/workloads.json]

Writes one file per pipeline into DIR plus DIR/meta.json (pipeline names,
concurrency, schedule). Workloads that RustFlow does not support yet are
refused with exit code 3 and a message naming the missing feature, so a
suite can record them as N/A instead of comparing different semantics.

Dynamic mapping (RF-117) is rendered as a producer task that writes the
item list to $RUSTFLOW_OUTPUT_FILE and a mapped task with ``map.over`` and
``map.path``; the copies get the item as ``--item ${map.item}``. Trigger
rules (RF-112) are rendered as ``trigger_rule`` when they differ from
``all_success``. The producer runs under /bin/sh because the image has no
Python and tasks get a clean environment.

RF-001 YAML has no working-directory field and tasks get a clean
environment, so every path written into the pipelines is absolute.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "payload"))

import bench_spec  # noqa: E402


def is_container_abs(path: str) -> bool:
    """True when *path* is absolute in the task container's POSIX namespace.

    Pipelines are rendered on whatever host runs the harness, which may be
    Windows: there ``os.path.isabs("/bench/sink")`` is false even though the
    sink is absolute for the Linux task container the YAML targets. A leading
    slash therefore counts as absolute on every host; relative paths stay
    refused.
    """
    return path.startswith("/") or os.path.isabs(path)


def q(s: str) -> str:
    """Double-quoted YAML scalar (JSON string syntax is valid YAML 1.2)."""
    return json.dumps(s)


def fmt_seconds(x: float) -> str:
    return str(int(x)) if float(x).is_integer() else repr(float(x))


def items_command(n: int) -> list[str]:
    """POSIX shell that writes the mapped item list to $RUSTFLOW_OUTPUT_FILE.

    The list is {"items": ["000", "001", ...]} with n entries, the same
    strings the Airflow fixture's producer task returns; map.path is "items".
    """
    script = (
        "i=0; out=''; "
        f"while [ \"$i\" -lt {n} ]; do "
        "[ \"$i\" -gt 0 ] && out=\"$out,\"; "
        "out=\"$out\\\"$(printf '%03d' \"$i\")\\\"\"; "
        "i=$((i + 1)); "
        "done; "
        "printf '{\"items\":[%s]}' \"$out\" > \"$RUSTFLOW_OUTPUT_FILE\""
    )
    return ["/bin/sh", "-c", script]


def render(p: bench_spec.PipelineDef, *, payload_bin: str, sink: str, engine: str,
           seed: str) -> str:
    lines = ["version: 1", f"name: {q(p.name)}"]
    if p.schedule:
        lines += [f"schedule: {q(p.schedule)}", "timezone: \"UTC\"", "catchup: false"]
    lines.append("tasks:")
    for t in p.tasks:
        lines.append(f"  {t.task_id}:")
        if t.emits_items is not None:
            argv = items_command(t.emits_items)
        else:
            argv = [payload_bin, "--engine", engine, "--pipeline", p.name, "--task", t.task_id,
                    "--duration", fmt_seconds(t.duration_s), "--sink", sink, "--seed", seed]
            if t.map_over is not None:
                argv += ["--item", "${map.item}"]
            if t.flaky:
                argv.append("--flaky")
            if t.fail_every:
                argv += ["--fail-every", str(t.fail_every)]
        lines.append("    command: [" + ", ".join(q(a) for a in argv) + "]")
        if t.depends_on:
            lines.append("    depends_on: [" + ", ".join(q(d) for d in t.depends_on) + "]")
        if t.map_over is not None:
            lines.append("    map:")
            lines.append(f"      over: {t.map_over}")
            lines.append("      path: items")
        if t.max_concurrency is not None:
            lines.append(f"    max_concurrency: {t.max_concurrency}")
        if t.trigger_rule != "all_success":
            lines.append(f"    trigger_rule: {t.trigger_rule}")
        if t.timeout_s is not None:
            lines.append(f"    timeout_seconds: {t.timeout_s}")
        if t.max_attempts > 1:
            lines.append(f"    max_attempts: {t.max_attempts}")
            lines.append(f"    retry_delay_seconds: {t.retry_delay_s}")
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--workload", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--sink", required=True)
    ap.add_argument("--payload-bin", default="/usr/local/bin/rf-bench-payload")
    ap.add_argument("--engine-label", default="rustflow")
    ap.add_argument("--spec")
    a = ap.parse_args(argv)

    for label, path in (("--sink", a.sink), ("--payload-bin", a.payload_bin)):
        if not is_container_abs(path):
            ap.error(f"{label} must be an absolute path (tasks run with a clean environment)")

    spec = bench_spec.load_spec(a.spec)
    if a.workload not in spec["workloads"]:
        ap.error(f"unknown workload {a.workload!r}")
    w = spec["workloads"][a.workload]
    if w.get("rustflow") != "supported":
        print(f"N/A: {a.workload} is {w.get('rustflow')}", file=sys.stderr)
        return 3

    pls = bench_spec.pipelines(spec, only=[a.workload])
    bench_spec.validate(pls)
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    meta = {"workload": a.workload, "pipelines": []}
    for p in pls:
        (out / f"{p.name}.yaml").write_text(
            render(p, payload_bin=a.payload_bin, sink=a.sink, engine=a.engine_label,
                   seed=spec["seed"]), encoding="utf-8")
        meta["pipelines"].append({"name": p.name, "schedule": p.schedule,
                                  "concurrency": p.concurrency, "tasks": len(p.tasks)})
    (out / "meta.json").write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {len(pls)} pipelines to {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
