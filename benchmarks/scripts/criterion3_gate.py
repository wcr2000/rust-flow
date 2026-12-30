"""Evaluate criterion 3 of benchmarks/PLAN.md from a results round directory.

Criterion 3 (Correctness, agreed 2026-12-19): every repeat passes the correctness
gate; w3 outcomes match Airflow's (retry then success, timeout ends the task as
failed, run failed); no lost or duplicated runs.

The gate reads the ``summary.json`` files ``summarize.py`` wrote for every
measured repeat (``<profile>/raw/measured*/<workload>/<engine>/repeat-NN/``), so
it scores recorded verdicts only and takes no new measurement:

  python3 benchmarks/scripts/criterion3_gate.py benchmarks/results/2026-12-21/63319a5
  python3 benchmarks/scripts/criterion3_gate.py <round> --json
  python3 benchmarks/scripts/criterion3_gate.py <round> --check   # exit 1 when not met

A round is scored as a whole: criterion 3 is a verdict on the round, so a
directory that does not cover every profile and setup of PLAN.md's "Setups
compared" table, or that has no w3 comparison in a profile it does cover, is
NOT MET however clean the repeats it does hold.  The round directory is never
modified.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import defaultdict
from pathlib import Path

REPEAT_RE = re.compile(r"^repeat-(\d+)$")
MEASURED_RE = re.compile(r"^measured(_|$)")
OK_STATES = {"succeeded", "success"}
# Counters that mean a run was lost, duplicated or never materialised its effect.
# correctness.pass already folds them in; the gate re-reads them so a summary
# writer that drops one is still caught.
LOST_OR_DUPLICATED_FIELDS = ("bad_hash", "successful_attempts_without_effect",
                             "duplicate_effects", "runs_not_finished",
                             "runs_missing_in_engine")
W3_WORKLOAD = "w3_retry_timeout"
# The setups benchmarks/PLAN.md compares ("Setups compared"), by profile.  The
# gate scores the repeats present in the directory it is given, so without this
# expectation a partial directory (only the single-host profile, only a re-run
# cell) would read MET for a subset of the comparison.  A round that adds or
# renames a setup in PLAN.md updates this table with it.
PLAN_SETUPS = {
    "single-host": ("rustflow", "airflow-local", "airflow-celery"),
    "kind": ("airflow-k8s", "airflow-multi", "rustflow-k8s"),
}


def repeats(root: Path) -> list[dict]:
    """Every measured repeat under a round directory, sorted.

    Layouts seen in benchmarks/results/: ``<profile>/raw/measured/...``
    (2026-12-21) and ``<profile>/raw/measured_kind/...`` (2026-12-19).  Idle and
    start folders (``<profile>/raw/idle_*/B01/<engine>/``) also hold a
    ``summary.json`` but no repeat directory, so they are skipped.
    """
    found = []
    for path in sorted(root.rglob("summary.json")):
        rel = path.relative_to(root).parts
        if len(rel) != 7:
            continue
        profile, raw, measured, workload, engine, rep, _ = rel
        m = REPEAT_RE.match(rep)
        if raw != "raw" or not MEASURED_RE.match(measured) or m is None:
            continue
        summary = json.loads(path.read_text(encoding="utf-8"))
        found.append({
            "profile": profile, "workload": workload, "engine": engine,
            "repeat": int(m.group(1)), "path": path.relative_to(root).as_posix(),
            "run_states": summary.get("run_states") or {},
            "correctness": summary.get("correctness") or {},
        })
    found.sort(key=lambda r: (r["profile"], r["workload"], r["engine"], r["repeat"]))
    return found


def lost_or_duplicated(correctness: dict) -> int:
    return sum(int(correctness.get(k) or 0) for k in LOST_OR_DUPLICATED_FIELDS)


def states_text(states: dict) -> str:
    if not states:
        return "no runs"
    return ", ".join(f"{s} {states[s]}" for s in sorted(states))


def failure_reasons(row: dict) -> list[str]:
    """Why a repeat with correctness.pass false failed, in a stable order."""
    c = row["correctness"]
    reasons = [f"{k} {c[k]}" for k in LOST_OR_DUPLICATED_FIELDS if int(c.get(k) or 0)]
    if not c.get("failures_expected_by_design"):
        bad = sorted(s for s in row["run_states"] if s not in OK_STATES)
        if bad:
            reasons.append("run_states " + ", ".join(f"{s} {row['run_states'][s]}" for s in bad))
    if int(c.get("tasks_not_started") or 0):
        reasons.append(f"tasks_not_started {c['tasks_not_started']}")
    return reasons


def _w3_failed(sig: tuple) -> bool:
    """A w3 run ends failed by design: a failed run and nothing left unfinished."""
    states = dict(sig)
    return int(states.get("failed") or 0) > 0 and not any(
        s in states for s in ("running", "queued", "scheduled", "up_for_retry"))


def w3_outcomes(rows: list[dict]) -> dict:
    """Compare w3 run states across the engines of each profile."""
    by_profile: dict[str, dict[str, list[tuple]]] = defaultdict(lambda: defaultdict(list))
    for r in rows:
        if r["workload"] == W3_WORKLOAD:
            by_profile[r["profile"]][r["engine"]].append(tuple(sorted(r["run_states"].items())))
    out = {}
    for profile in sorted(by_profile):
        engines = {e: sorted(set(sigs)) for e, sigs in by_profile[profile].items()}
        airflow = [e for e in engines if e.startswith("airflow")]
        distinct = {sig for sigs in engines.values() for sig in sigs}
        if not airflow:
            verdict = "uncompared"
        elif not all(_w3_failed(sig) for sig in distinct):
            verdict = "not-failed"
        elif len(distinct) == 1:
            verdict = "match"
        else:
            verdict = "mismatch"
        out[profile] = {
            "verdict": verdict,
            "engines": {e: [dict(sig) for sig in sigs] for e, sigs in sorted(engines.items())},
        }
    return out


def coverage(rows: list[dict]) -> dict:
    """Whether the round covers every profile and setup of PLAN.md."""
    engines: dict[str, set[str]] = defaultdict(set)
    for r in rows:
        engines[r["profile"]].add(r["engine"])
    missing_profiles = [p for p in PLAN_SETUPS if p not in engines]
    missing_engines = {
        p: [e for e in setups if e not in engines[p]]
        for p, setups in PLAN_SETUPS.items() if p in engines and any(e not in engines[p] for e in setups)
    }
    return {
        "profiles": sorted(engines),
        "missing_profiles": missing_profiles,
        "missing_engines": missing_engines,
        "complete": not missing_profiles and not missing_engines,
    }


def evaluate(root: Path) -> dict:
    rows = repeats(root)
    cells: dict[tuple, dict] = {}
    failures = []
    total_lost = 0
    for r in rows:
        key = (r["profile"], r["workload"], r["engine"])
        cell = cells.setdefault(key, {"profile": r["profile"], "workload": r["workload"],
                                      "engine": r["engine"], "repeats": 0, "passed": 0})
        cell["repeats"] += 1
        passed = bool(r["correctness"].get("pass"))
        cell["passed"] += int(passed)
        total_lost += lost_or_duplicated(r["correctness"])
        if not passed:
            reasons = failure_reasons(r) or ["correctness.pass false"]
            failures.append({"profile": r["profile"], "workload": r["workload"],
                             "engine": r["engine"], "repeat": r["repeat"], "reasons": reasons})
    w3 = w3_outcomes(rows)
    cover = coverage(rows)
    notes = []
    if not rows:
        notes.append("no measured repeat under this directory")
    if not w3:
        notes.append(f"no {W3_WORKLOAD} repeat in this directory")
    reasons = []
    if not rows:
        reasons.append("no measured repeat under the directory")
    for profile in cover["missing_profiles"]:
        reasons.append(f"round does not cover the {profile} profile")
    for profile, engines in cover["missing_engines"].items():
        for engine in engines:
            reasons.append(f"{profile} has no cell for {engine}")
    for profile in sorted({r["profile"] for r in rows}):
        if profile not in w3:
            reasons.append(f"{profile} has no {W3_WORKLOAD} repeat to compare")
    if failures:
        reasons.append(f"{len(failures)} repeat(s) failed the correctness gate")
    if total_lost:
        reasons.append(f"{total_lost} lost or duplicated run counter(s)")
    for profile, w in w3.items():
        if w["verdict"] == "uncompared":
            reasons.append(f"{profile} {W3_WORKLOAD} has no Airflow engine to compare against")
        elif w["verdict"] == "not-failed":
            reasons.append(f"{profile} {W3_WORKLOAD} run did not end failed on every engine")
        elif w["verdict"] == "mismatch":
            reasons.append(f"{profile} {W3_WORKLOAD} run states differ across engines")
    return {
        "round": root.name,
        "profiles": sorted({r["profile"] for r in rows}),
        "workloads": sorted({r["workload"] for r in rows}),
        "cells": [cells[k] for k in sorted(cells)],
        "repeats": len(rows),
        "coverage": cover,
        "failures": failures,
        "lost_or_duplicated": total_lost,
        "w3": w3,
        "notes": notes,
        "criterion_3": {"met": not reasons, "reasons": reasons},
    }


def render(result: dict) -> str:
    lines = [f"Criterion 3 of benchmarks/PLAN.md — round {result['round']}"]
    lines.append(f"scope: {len(result['profiles'])} profile(s) {result['profiles']}, "
                 f"{len(result['workloads'])} workload(s), {len(result['cells'])} cell(s), "
                 f"{result['repeats']} repeat(s)")
    cov = result["coverage"]
    if cov["complete"]:
        cover_line = "complete — every profile and setup of PLAN.md"
    else:
        missing = [f"missing profile {p}" for p in cov["missing_profiles"]]
        missing += [f"{p} missing setup {e}" for p, engines in cov["missing_engines"].items()
                    for e in engines]
        cover_line = "INCOMPLETE — " + "; ".join(missing)
    lines.append(f"coverage: {cover_line}")
    lines.append("cells (repeats passing / repeats run):")
    for c in result["cells"]:
        flag = "" if c["passed"] == c["repeats"] else "  FAIL"
        lines.append(f"  {c['profile']} / {c['workload']} / {c['engine']}: "
                     f"{c['passed']}/{c['repeats']}{flag}")
    lines.append(f"failures ({len(result['failures'])}):")
    for f in result["failures"]:
        lines.append(f"  {f['profile']} / {f['workload']} / {f['engine']} / "
                     f"repeat-{f['repeat']:02d}: " + "; ".join(f["reasons"]))
    lines.append(f"{W3_WORKLOAD} outcomes (run states per engine):")
    for profile, w in result["w3"].items():
        engines = ", ".join(
            f"{e} " + " | ".join(states_text(sig) for sig in sigs)
            for e, sigs in w["engines"].items())
        lines.append(f"  {profile}: {engines} — {w['verdict']}")
    lines.append(f"lost or duplicated runs: {result['lost_or_duplicated']}")
    for note in result["notes"]:
        lines.append(f"note: {note}")
    verdict = "MET" if result["criterion_3"]["met"] else "NOT MET"
    reasons = result["criterion_3"]["reasons"]
    lines.append(f"criterion 3: {verdict}" + (f" — {'; '.join(reasons)}" if reasons else ""))
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("round", help="results round directory, e.g. benchmarks/results/2026-12-21/63319a5")
    ap.add_argument("--json", action="store_true", help="print the evaluation as JSON")
    ap.add_argument("--check", action="store_true", help="exit 1 when criterion 3 is not met")
    a = ap.parse_args(argv)
    root = Path(a.round)
    if not root.is_dir():
        print(f"not a directory: {root}", file=sys.stderr)
        return 2
    result = evaluate(root)
    print(json.dumps(result, indent=1) if a.json else render(result))
    if a.check and not result["criterion_3"]["met"]:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
