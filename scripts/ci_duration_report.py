#!/usr/bin/env python3
"""CI duration budget (docs/rsi/RSI_BACKLOG.md row B06).

Measures the wall time of every completed GitHub Actions workflow run in a
snapshot of ``GET /repos/<owner>/<repo>/actions/runs`` (one or more JSON pages)
and compares the median per ``<workflow name>|<event>`` group against the
committed baseline in ``docs/rsi/ci_duration_baseline.json``.

- A run's wall time is ``updated_at - run_started_at`` (``created_at`` when no
  start time is recorded). Cancelled, skipped and in-flight runs are ignored.
- The median, not the mean, is the metric: one slow runner must not move it.
- A baseline group is enforced only when it was recorded from at least
  ``MIN_SAMPLES`` runs (tag-only workflows such as ``Build binaries`` run too
  rarely to budget).
- ``--check`` exits 1 when an enforced group's snapshot median is more than
  ``THRESHOLD`` (20%) slower than its baseline. Groups with fewer than
  ``MIN_SAMPLES`` snapshot runs are reported as ``insufficient`` and do not
  fail the check; a workflow absent from the baseline is reported as ``new``.

The snapshot itself is never committed (it is API output); the baseline is a
committed JSON file written by ``--record``. Usage::

    python3 scripts/ci_duration_report.py --input runs.json
    python3 scripts/ci_duration_report.py --input runs.json --check
    python3 scripts/ci_duration_report.py --input runs.json \
        --record docs/rsi/ci_duration_baseline.json --commit c5c310a \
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
DEFAULT_BASELINE = ROOT / "docs" / "rsi" / "ci_duration_baseline.json"
SCHEMA = 1
THRESHOLD = 0.20
MIN_SAMPLES = 5
COMPLETED_CONCLUSIONS = ("success", "failure")


def _parse_ts(value: str) -> dt.datetime:
    return dt.datetime.fromisoformat(value.replace("Z", "+00:00"))


def run_seconds(run: dict) -> float | None:
    """Wall time of one workflow run in seconds, or None if it has none."""
    end = run.get("updated_at")
    start = run.get("run_started_at") or run.get("created_at")
    if not end or not start:
        return None
    return (_parse_ts(end) - _parse_ts(start)).total_seconds()


def group_key(run: dict) -> str:
    name = run.get("name") or "unknown"
    event = run.get("event") or "unknown"
    return f"{name}|{event}"


def snapshot_runs(documents) -> list[dict]:
    """Runs from one or more decoded API pages (dict or bare list)."""
    runs: list[dict] = []
    for doc in documents:
        if isinstance(doc, dict):
            runs.extend(doc.get("workflow_runs") or [])
        elif isinstance(doc, list):
            runs.extend(doc)
        else:
            raise ValueError("snapshot must be an API page object or a list of runs")
    return runs


def collect_durations(runs) -> dict[str, list[float]]:
    grouped: dict[str, list[float]] = {}
    for run in runs:
        if run.get("conclusion") not in COMPLETED_CONCLUSIONS:
            continue
        seconds = run_seconds(run)
        if seconds is None:
            continue
        grouped.setdefault(group_key(run), []).append(seconds)
    return grouped


def summarize(durations) -> dict:
    return {
        "samples": len(durations),
        "median_seconds": round(statistics.median(durations), 1),
        "min_seconds": round(min(durations), 1),
        "max_seconds": round(max(durations), 1),
        "enforced": len(durations) >= MIN_SAMPLES,
    }


def summarize_runs(runs) -> dict[str, dict]:
    return {key: summarize(vals) for key, vals in sorted(collect_durations(runs).items())}


def record_baseline(runs, commit: str, date: str) -> dict:
    groups = summarize_runs(runs)
    return {
        "schema": SCHEMA,
        "recorded_at": date,
        "commit": commit,
        "threshold": THRESHOLD,
        "min_samples": MIN_SAMPLES,
        "groups": groups,
    }


def compare(baseline: dict, snapshot: dict[str, dict]) -> list[dict]:
    """One row per baseline group plus any group the baseline never saw."""
    threshold = float(baseline.get("threshold", THRESHOLD))
    rows: list[dict] = []
    for key in sorted(baseline.get("groups", {})):
        base = baseline["groups"][key]
        now = snapshot.get(key)
        row = {
            "group": key,
            "baseline_seconds": base["median_seconds"],
            "baseline_samples": base.get("samples"),
            "median_seconds": now["median_seconds"] if now else None,
            "samples": now["samples"] if now else 0,
        }
        if not base.get("enforced", False):
            row["status"] = "skipped"
            row["delta"] = None
        elif now is None or now["samples"] < MIN_SAMPLES:
            row["status"] = "insufficient"
            row["delta"] = None
        else:
            delta = (now["median_seconds"] - base["median_seconds"]) / base["median_seconds"]
            row["delta"] = round(delta, 4)
            row["status"] = "regression" if delta > threshold else "ok"
        rows.append(row)
    known = set(baseline.get("groups", {}))
    for key in sorted(k for k in snapshot if k not in known):
        rows.append(
            {
                "group": key,
                "baseline_seconds": None,
                "baseline_samples": 0,
                "median_seconds": snapshot[key]["median_seconds"],
                "samples": snapshot[key]["samples"],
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
        "rows": rows,
        "regressions": [r["group"] for r in rows if r["status"] == "regression"],
        "passed": not has_regression(rows),
    }


def format_rows(payload: dict) -> list[str]:
    lines: list[str] = []
    for row in payload["rows"]:
        tag = row["status"]
        if row["median_seconds"] is None:
            lines.append(
                f"{row['group']}: no completed runs in snapshot "
                f"(baseline {row['baseline_seconds']}s) {tag}"
            )
            continue
        base = row["baseline_seconds"]
        pct = "" if row["delta"] is None else f" ({row['delta'] * 100:+.1f}%)"
        basetxt = "no baseline" if base is None else f"baseline {base}s"
        lines.append(
            f"{row['group']}: n={row['samples']} median {row['median_seconds']}s "
            f"{basetxt}{pct} {tag}"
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
        help="Actions runs API page JSON (repeat for several pages)",
    )
    parser.add_argument("--baseline", default=None)
    parser.add_argument("--record", metavar="PATH", help="write a new baseline JSON here")
    parser.add_argument("--commit", default="unknown", help="commit for a recorded baseline")
    parser.add_argument("--date", default=dt.date.today().isoformat())
    parser.add_argument("--check", action="store_true", help="exit 1 on a >20% regression")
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
        print(f"recorded {len(baseline['groups'])} groups to {args.record}")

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
        print(f"ci_duration_check {verdict} ({len(payload['rows'])} groups)")
    if args.check and not payload["passed"]:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
