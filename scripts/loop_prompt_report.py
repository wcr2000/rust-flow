#!/usr/bin/env python3
"""Loop prompt size budget (docs/rsi/RSI_BACKLOG.md row B11).

Measures how many characters each cron fire of the engineering loop loads as its
prompt, from the cron output markdown files under the Hermes ``cron/output/<job
id>/`` directory (one file per run, written by the scheduler), and compares the
latest prompt of each job against the committed baseline in
``docs/rsi/loop_prompt_baseline.json``.

- ``prompt_chars`` is the ``**Prompt Characters:**`` header the scheduler writes
  at the top of every output file. When a file has no such header the prompt body
  length (everything under ``## Prompt`` up to ``**Response Characters:**``) is
  used instead.
- The prompt body is also split into sections: one entry per invoked skill (the
  ``[IMPORTANT: The user has invoked the "<skill>" skill`` marker) plus the loop
  instructions (from ``You are the recurring`` to the end of the prompt). The
  sections explain where the characters come from; only the total is budgeted.
- The metric is the **latest** run of a job, not the median: the prompt is a
  step function (it grows whenever a skill or the loop instructions change), so
  the newest fire is what the next run will pay. Median and max are recorded for
  context.
- A baseline job is enforced only when it was recorded from at least
  ``MIN_SAMPLES`` runs.
- ``--check`` exits 1 when an enforced job's latest prompt is more than
  ``THRESHOLD`` (20%) above the baseline character count. Jobs with fewer than
  ``MIN_SAMPLES`` snapshot runs are reported as ``insufficient`` and do not fail
  the check; a job absent from the baseline is reported as ``new``.

The snapshot (the cron output files) is never committed: they carry local session
transcripts. The baseline is a committed JSON file written by ``--record``.
Usage::

    python3 scripts/loop_prompt_report.py --input ~/.hermes/cron/output/a923e41d7b43
    python3 scripts/loop_prompt_report.py --input <dir> --check
    python3 scripts/loop_prompt_report.py --input <dir> \\
        --record docs/rsi/loop_prompt_baseline.json --commit 1210ae9 --date 2026-12-30
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import statistics
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_BASELINE = ROOT / "docs" / "rsi" / "loop_prompt_baseline.json"
SCHEMA = 1
THRESHOLD = 0.20
MIN_SAMPLES = 5

JOB_RE = re.compile(r"^# Cron Job: (.+?)\s*$", re.M)
RUN_TIME_RE = re.compile(r"^\*\*Run Time:\*\* (.+?)\s*$", re.M)
PROMPT_CHARS_RE = re.compile(r"^\*\*Prompt Characters:\*\* (\d+)\s*$", re.M)
SKILL_MARKER_RE = re.compile(r'\[IMPORTANT: The user has invoked the "([^"]+)" skill')
PROMPT_START = "## Prompt"
RESPONSE_MARKER = "**Response Characters:**"
LOOP_MARKER = "You are the recurring"


def parse_prompt_text(text: str, name: str | None = None) -> dict:
    """One cron output file -> the fields this report needs."""
    job_match = JOB_RE.search(text)
    time_match = RUN_TIME_RE.search(text)
    chars_match = PROMPT_CHARS_RE.search(text)
    body = text.split(PROMPT_START, 1)[1] if PROMPT_START in text else text
    response_at = body.find(RESPONSE_MARKER)
    if response_at >= 0:
        body = body[:response_at]
    body = body.rstrip()
    body_chars = len(body)
    return {
        "job": job_match.group(1).strip() if job_match else "unknown",
        "run_time": time_match.group(1).strip() if time_match else None,
        "source": name,
        "prompt_chars": int(chars_match.group(1)) if chars_match else body_chars,
        "body_chars": body_chars,
        "sections": split_sections(body),
    }


def split_sections(body: str) -> dict[str, int]:
    """Character count of each skill block plus the loop instructions."""
    marks = [(m.start(), m.group(1)) for m in SKILL_MARKER_RE.finditer(body)]
    loop_at = body.find(LOOP_MARKER)
    if loop_at < 0:
        loop_at = len(body)
    sections: dict[str, int] = {}
    if marks and marks[0][0] > 0:
        sections["preamble"] = marks[0][0]
    for index, (pos, skill) in enumerate(marks):
        if pos >= loop_at:
            continue
        next_pos = loop_at
        if index + 1 < len(marks) and marks[index + 1][0] < loop_at:
            next_pos = marks[index + 1][0]
        sections[f"skill: {skill}"] = next_pos - pos
    if loop_at < len(body):
        sections["loop instructions"] = len(body) - loop_at
    return sections


def expand_inputs(paths) -> list[Path]:
    """Expand directories to their ``*.md`` files, keeping file order deterministic."""
    files: list[Path] = []
    seen: set[Path] = set()
    for raw in paths:
        path = Path(raw)
        candidates = sorted(p for p in path.glob("*.md") if p.is_file()) if path.is_dir() else [path]
        for candidate in candidates:
            key = candidate.resolve()
            if key in seen:
                continue
            seen.add(key)
            files.append(candidate)
    return files


def load_runs(paths) -> list[dict]:
    runs: list[dict] = []
    for path in expand_inputs(paths):
        with open(path, "r", encoding="utf-8", errors="replace") as handle:
            run = parse_prompt_text(handle.read(), name=path.name)
        runs.append(run)
    return runs


def run_order_key(run: dict):
    return (run.get("run_time") or "", run.get("source") or "")


def summarize_job(runs) -> dict:
    ordered = sorted(runs, key=run_order_key)
    sizes = [run["prompt_chars"] for run in ordered]
    latest = ordered[-1]
    return {
        "samples": len(sizes),
        "latest_chars": latest["prompt_chars"],
        "latest_run_time": latest.get("run_time"),
        "median_chars": round(float(statistics.median(sizes)), 1),
        "min_chars": min(sizes),
        "max_chars": max(sizes),
        "sections": dict(latest.get("sections") or {}),
        "enforced": len(sizes) >= MIN_SAMPLES,
    }


def summarize_runs(runs) -> dict[str, dict]:
    grouped: dict[str, list[dict]] = {}
    for run in runs:
        grouped.setdefault(run.get("job") or "unknown", []).append(run)
    return {job: summarize_job(items) for job, items in sorted(grouped.items())}


def record_baseline(runs, commit: str, date: str) -> dict:
    return {
        "schema": SCHEMA,
        "recorded_at": date,
        "commit": commit,
        "threshold": THRESHOLD,
        "min_samples": MIN_SAMPLES,
        "jobs": summarize_runs(runs),
    }


def compare(baseline: dict, snapshot: dict[str, dict]) -> list[dict]:
    """One row per baseline job plus any job the baseline never saw."""
    threshold = float(baseline.get("threshold", THRESHOLD))
    rows: list[dict] = []
    for job in sorted(baseline.get("jobs", {})):
        base = baseline["jobs"][job]
        now = snapshot.get(job)
        row = {
            "job": job,
            "baseline_chars": base["latest_chars"],
            "baseline_samples": base.get("samples"),
            "latest_chars": now["latest_chars"] if now else None,
            "median_chars": now["median_chars"] if now else None,
            "samples": now["samples"] if now else 0,
            "sections": now["sections"] if now else {},
        }
        if not base.get("enforced", False):
            row["status"] = "skipped"
            row["delta"] = None
        elif now is None or now["samples"] < MIN_SAMPLES:
            row["status"] = "insufficient"
            row["delta"] = None
        else:
            delta = (now["latest_chars"] - base["latest_chars"]) / base["latest_chars"]
            row["delta"] = round(delta, 4)
            row["status"] = "regression" if delta > threshold else "ok"
        rows.append(row)
    known = set(baseline.get("jobs", {}))
    for job in sorted(k for k in snapshot if k not in known):
        rows.append(
            {
                "job": job,
                "baseline_chars": None,
                "baseline_samples": 0,
                "latest_chars": snapshot[job]["latest_chars"],
                "median_chars": snapshot[job]["median_chars"],
                "samples": snapshot[job]["samples"],
                "sections": snapshot[job]["sections"],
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
        "regressions": [row["job"] for row in rows if row["status"] == "regression"],
        "passed": not has_regression(rows),
    }


def format_rows(payload: dict) -> list[str]:
    lines: list[str] = []
    for row in payload["rows"]:
        tag = row["status"]
        if row["latest_chars"] is None:
            lines.append(
                f"{row['job']}: no runs in snapshot "
                f"(baseline {row['baseline_chars']} chars) {tag}"
            )
            continue
        base = row["baseline_chars"]
        pct = "" if row["delta"] is None else f" ({row['delta'] * 100:+.1f}%)"
        basetxt = "no baseline" if base is None else f"baseline {base}"
        lines.append(
            f"{row['job']}: n={row['samples']} latest {row['latest_chars']} chars "
            f"{basetxt}{pct} {tag}"
        )
        if row.get("sections"):
            parts = ", ".join(f"{name} {chars}" for name, chars in row["sections"].items())
            lines.append(f"  sections: {parts}")
    return lines


def _load_baseline(path) -> dict:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--input",
        action="append",
        required=True,
        help="cron output directory or markdown file (repeat for several)",
    )
    parser.add_argument("--baseline", default=None)
    parser.add_argument("--record", metavar="PATH", help="write a new baseline JSON here")
    parser.add_argument("--commit", default="unknown", help="commit for a recorded baseline")
    parser.add_argument("--date", default=dt.date.today().isoformat())
    parser.add_argument("--check", action="store_true", help="exit 1 on a budget regression")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)

    runs = load_runs(args.input)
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

    baseline = _load_baseline(args.baseline)
    payload = report(baseline, snapshot)
    if args.json:
        print(json.dumps(payload, indent=2, sort_keys=True))
    else:
        for line in format_rows(payload):
            print(line)
        verdict = "OK" if payload["passed"] else "REGRESSION"
        print(f"loop_prompt_check {verdict} ({len(payload['rows'])} jobs)")
    if args.check and not payload["passed"]:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
