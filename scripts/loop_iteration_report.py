#!/usr/bin/env python3
"""Loop iteration budget (docs/rsi/RSI_BACKLOG.md row B08).

Measures what one run of the engineering loop costs in model round-trips from a
snapshot of its session rows (one object per finished run, exported from the
Hermes session store) and compares the median per job against the committed
baseline in ``docs/rsi/loop_iteration_baseline.json``.

- One run's cost is ``iterations``: the number of model round-trips
  (``api_call_count`` in the session store, which is what the runtime's
  iteration counter counts). ``tool_calls`` is the number of tool invocations
  and is never smaller than ``iterations`` because one turn can call several
  tools in parallel; it is not budgeted.
- ``tool_call_count``/``api_call_count`` are recorded per session, not per
  job: the snapshot carries the job name the run was exported for.
- Only finished runs count: ``end_reason`` must be in ``COUNTED_END_REASONS``
  (a suppressed or missed tick ran no model work) and ``iterations`` must be a
  non-negative integer.
- The median, not the mean, is the metric: one runaway run must not hide in an
  average with cheap ones.
- A baseline job is enforced only when it was recorded from at least
  ``MIN_SAMPLES`` runs.
- ``--check`` exits 1 when an enforced job's snapshot median is more than
  ``THRESHOLD`` (20%) above its baseline median, or when the snapshot has more
  runs at ``CAP`` (100) iterations than the baseline recorded: the cap is a
  hard budget, not a percentage. Jobs with fewer than ``MIN_SAMPLES`` snapshot
  runs are reported as ``insufficient`` and do not fail the check; a job absent
  from the baseline is reported as ``new``.

The snapshot itself is never committed (it names local sessions); the baseline
is a committed JSON file written by ``--record``. Usage::

    python3 scripts/loop_iteration_report.py --input loop_runs.json
    python3 scripts/loop_iteration_report.py --input loop_runs.json --check
    python3 scripts/loop_iteration_report.py --input loop_runs.json \
        --record docs/rsi/loop_iteration_baseline.json --commit 7a82476 \
        --date 2026-12-30
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import statistics
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_BASELINE = ROOT / "docs" / "rsi" / "loop_iteration_baseline.json"
SCHEMA = 1
THRESHOLD = 0.20
MIN_SAMPLES = 5
CAP = 100
COUNTED_END_REASONS = ("cron_complete", "cron_failed", "completed", "failed")


def snapshot_runs(documents) -> list[dict]:
    """Runs from one or more decoded snapshot files (object with ``runs`` or a list)."""
    runs: list[dict] = []
    for doc in documents:
        if isinstance(doc, dict):
            runs.extend(doc.get("runs") or [])
        elif isinstance(doc, list):
            runs.extend(doc)
        else:
            raise ValueError("snapshot must be an object with a runs list or a list of runs")
    return runs


def run_iterations(run: dict) -> int | None:
    """Model round-trips of one run, or None when the run has no usable count."""
    value = run.get("iterations")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if value < 0:
        return None
    return int(value)


def group_key(run: dict) -> str:
    return run.get("job") or "unknown"


def collect_iterations(runs) -> dict[str, list[int]]:
    grouped: dict[str, list[int]] = {}
    for run in runs:
        if run.get("end_reason") not in COUNTED_END_REASONS:
            continue
        iterations = run_iterations(run)
        if iterations is None:
            continue
        grouped.setdefault(group_key(run), []).append(iterations)
    return grouped


def summarize(values) -> dict:
    return {
        "samples": len(values),
        "median_iterations": round(float(statistics.median(values)), 1),
        "min_iterations": min(values),
        "max_iterations": max(values),
        "cap_hits": sum(1 for value in values if value >= CAP),
        "enforced": len(values) >= MIN_SAMPLES,
    }


def summarize_runs(runs) -> dict[str, dict]:
    return {key: summarize(vals) for key, vals in sorted(collect_iterations(runs).items())}


def record_baseline(runs, commit: str, date: str) -> dict:
    jobs = summarize_runs(runs)
    return {
        "schema": SCHEMA,
        "recorded_at": date,
        "commit": commit,
        "threshold": THRESHOLD,
        "min_samples": MIN_SAMPLES,
        "cap": CAP,
        "jobs": jobs,
    }


def compare(baseline: dict, snapshot: dict[str, dict]) -> list[dict]:
    """One row per baseline job plus any job the baseline never saw."""
    threshold = float(baseline.get("threshold", THRESHOLD))
    rows: list[dict] = []
    for key in sorted(baseline.get("jobs", {})):
        base = baseline["jobs"][key]
        now = snapshot.get(key)
        row = {
            "job": key,
            "baseline_iterations": base["median_iterations"],
            "baseline_samples": base.get("samples"),
            "baseline_cap_hits": base.get("cap_hits", 0),
            "median_iterations": now["median_iterations"] if now else None,
            "samples": now["samples"] if now else 0,
            "cap_hits": now["cap_hits"] if now else 0,
        }
        if not base.get("enforced", False):
            row["status"] = "skipped"
            row["delta"] = None
        elif now is None or now["samples"] < MIN_SAMPLES:
            row["status"] = "insufficient"
            row["delta"] = None
        else:
            delta = (now["median_iterations"] - base["median_iterations"]) / base["median_iterations"]
            row["delta"] = round(delta, 4)
            at_cap = now["cap_hits"] > base.get("cap_hits", 0)
            row["status"] = "regression" if (delta > threshold or at_cap) else "ok"
        rows.append(row)
    known = set(baseline.get("jobs", {}))
    for key in sorted(k for k in snapshot if k not in known):
        rows.append(
            {
                "job": key,
                "baseline_iterations": None,
                "baseline_samples": 0,
                "baseline_cap_hits": 0,
                "median_iterations": snapshot[key]["median_iterations"],
                "samples": snapshot[key]["samples"],
                "cap_hits": snapshot[key]["cap_hits"],
                "delta": None,
                "status": "new",
            }
        )
    return rows


def has_regression(rows) -> bool:
    return any(row["status"] == "regression" for row in rows)


def report(baseline: dict, snapshot: dict[str, dict]) -> dict:
    rows = compare(baseline, snapshot)
    return {
        "baseline_commit": baseline.get("commit"),
        "threshold": float(baseline.get("threshold", THRESHOLD)),
        "min_samples": MIN_SAMPLES,
        "cap": int(baseline.get("cap", CAP)),
        "rows": rows,
        "regressions": [r["job"] for r in rows if r["status"] == "regression"],
        "passed": not has_regression(rows),
    }


def format_rows(payload: dict) -> list[str]:
    lines: list[str] = []
    for row in payload["rows"]:
        tag = row["status"]
        if row["median_iterations"] is None:
            lines.append(
                f"{row['job']}: no finished runs in snapshot "
                f"(baseline {row['baseline_iterations']} iterations) {tag}"
            )
            continue
        base = row["baseline_iterations"]
        pct = "" if row["delta"] is None else f" ({row['delta'] * 100:+.1f}%)"
        basetxt = "no baseline" if base is None else f"baseline {base}"
        lines.append(
            f"{row['job']}: n={row['samples']} median {row['median_iterations']} iterations "
            f"{basetxt}{pct} cap_hits {row['cap_hits']}/{payload['cap']} {tag}"
        )
    return lines


def _load_documents(paths) -> list:
    docs = []
    for path in paths:
        with open(path, "r", encoding="utf-8") as handle:
            docs.append(json.load(handle))
    return docs


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--input",
        action="append",
        required=True,
        help="loop run snapshot JSON (repeat for several files)",
    )
    parser.add_argument("--baseline", default=None)
    parser.add_argument("--record", metavar="PATH", help="write a new baseline JSON here")
    parser.add_argument("--commit", default="unknown", help="commit for a recorded baseline")
    parser.add_argument("--date", default=dt.date.today().isoformat())
    parser.add_argument("--check", action="store_true", help="exit 1 on a budget regression")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)

    runs = snapshot_runs(_load_documents(args.input))
    snapshot = summarize_runs(runs)

    if args.baseline is None:
        args.baseline = args.record or str(DEFAULT_BASELINE)

    if args.record:
        baseline = record_baseline(runs, args.commit, args.date)
        Path(args.record).write_text(
            json.dumps(baseline, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        print(f"recorded {len(baseline['jobs'])} jobs to {args.record}")

    if not Path(args.baseline).exists():
        print(
            f"no baseline at {args.baseline}; run with --record to create one",
            file=sys.stderr,
        )
        return 2

    baseline = json.loads(Path(args.baseline).read_text(encoding="utf-8"))
    payload = report(baseline, snapshot)
    if args.json:
        print(json.dumps(payload, indent=2, sort_keys=True))
    else:
        for line in format_rows(payload):
            print(line)
        verdict = "OK" if payload["passed"] else "REGRESSION"
        print(f"loop_iteration_check {verdict} ({len(payload['rows'])} jobs)")
    if args.check and not payload["passed"]:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
