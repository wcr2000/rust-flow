"""Derive the ``run_suite.sh`` re-run command for repeats of a recorded round.

A re-run has to reproduce the cell it replaces: the same profile, engine,
workload, pipeline set, window length (or rate, or runs per repeat) and repeat
count the round recorded.  Every one of those is in the round's own
``window.json`` and ``summary.json``, so the command is read from the round
instead of copied by hand:

  python3 benchmarks/scripts/rerun_plan.py <round> <selector> [<selector> ...]
  python3 benchmarks/scripts/rerun_plan.py <round> <selector> --json

``<selector>`` is a round repeat directory or a cell prefix (a round repeat path
starts with it), e.g. the three 2026-12-21 kind ``w5_cron_fleet`` /
``airflow-k8s`` repeats:

  python3 benchmarks/scripts/rerun_plan.py benchmarks/results/2026-12-21/63319a5 \\
      kind/raw/measured/w5_cron_fleet/airflow-k8s

One command is printed per ``(profile, workload, engine)`` cell with the
recorded ``--pipelines``, ``--repeats`` and the recorded ``--minutes``
(windowed), ``--rate`` (poisson) or ``--runs`` (serial); ``--results`` is the
literal placeholder ``<rerun-dir>`` so a copy cannot write into the round or
into the repo's results tree.  A cell that cannot be reproduced as recorded — a
repeat without ``window.json``, repeats not numbered from 0 (``run_suite.sh``
numbers repeats from 0..N-1), repeats disagreeing on a recorded parameter, or a
serial cell whose ``--runs`` cannot be read from the record — is refused by
name with nothing printed.  The round is never modified.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import criterion3_gate

PLACEHOLDER = "<rerun-dir>"


class PlanError(Exception):
    """The re-run command cannot be derived from the round as recorded."""


def select(round_dir: Path, selectors: list[str]) -> list[dict]:
    """Measured repeats of ``round_dir`` a selector names, sorted."""
    found = criterion3_gate.repeats(round_dir)
    if not found:
        raise PlanError(f"no measured repeat under the round: {round_dir}")
    picked: list[dict] = []
    for selector in selectors:
        sel = selector.strip("/")
        hits = [r for r in found
                if Path(r["path"]).parent.as_posix() == sel
                or Path(r["path"]).parent.as_posix().startswith(sel + "/")]
        if not hits:
            raise PlanError(f"selector matches no measured repeat in the round: {selector}")
        for hit in hits:
            if hit not in picked:
                picked.append(hit)
    return sorted(picked, key=lambda r: (r["profile"], r["workload"], r["engine"], r["repeat"]))


def _num(value):
    """2.0 -> 2, 1.5 -> 1.5: flag values read like the recorded JSON."""
    return int(value) if float(value).is_integer() else value


def _cell(round_dir: Path, profile: str, workload: str, engine: str, rows: list[dict]) -> dict:
    numbers = sorted(r["repeat"] for r in rows)
    if numbers != list(range(len(numbers))):
        raise PlanError(
            f"{profile}/{workload}/{engine}: round repeats are {numbers} but run_suite.sh numbers "
            f"repeats from 0 — run {numbers[-1] + 1} repeat(s) to replace them")
    recorded = {"minutes": None, "rate": None, "runs": None, "pipelines": None}
    for r in rows:
        rel = Path(r["path"]).parent
        if not (round_dir / rel / "window.json").is_file():
            raise PlanError(f"no recorded window.json in {rel.as_posix()}; "
                            "the re-run parameters are not recorded")
        window = json.loads((round_dir / rel / "window.json").read_text(encoding="utf-8"))
        summary = json.loads((round_dir / r["path"]).read_text(encoding="utf-8"))
        pipelines = list(window.get("pipelines") or [])
        if not pipelines:
            raise PlanError(f"no recorded pipelines in {rel.as_posix()}")
        minutes = window.get("minutes")
        rate = window.get("rate_per_minute")
        runs = None
        if minutes is None and rate is None:
            triggered = summary.get("runs_triggered")
            if not isinstance(triggered, int) or triggered <= 0 or triggered % len(pipelines):
                raise PlanError(
                    f"{profile}/{workload}/{engine}: --runs is not recorded (runs_triggered "
                    f"{triggered!r} over {len(pipelines)} pipeline(s)); pass --runs by hand")
            runs = triggered // len(pipelines)
        values = {"minutes": None if minutes is None else _num(minutes),
                  "rate": None if rate is None else _num(rate),
                  "runs": runs, "pipelines": pipelines}
        for key, value in values.items():
            if recorded[key] is not None and recorded[key] != value:
                raise PlanError(
                    f"{profile}/{workload}/{engine}: repeats disagree on {key} "
                    f"({recorded[key]!r} vs {value!r} in {rel.as_posix()})")
            recorded[key] = value
    entry = {
        "profile": profile, "workload": workload, "engine": engine,
        "repeats": len(numbers), "minutes": recorded["minutes"], "rate": recorded["rate"],
        "runs": recorded["runs"], "pipelines": recorded["pipelines"],
        "replaces": [Path(r["path"]).parent.as_posix() for r in rows],
    }
    entry["command"] = command(entry)
    return entry


def command(entry: dict) -> str:
    """The ``run_suite.sh`` command line for one planned cell."""
    parts = ["bash", "benchmarks/scripts/run_suite.sh", "--no-build",
             "--profile", entry["profile"], "--engines", entry["engine"],
             "--workload", entry["workload"],
             "--pipelines", ",".join(entry["pipelines"]),
             "--repeats", str(entry["repeats"])]
    if entry["rate"] is not None:
        parts += ["--rate", str(entry["rate"])]
    if entry["minutes"] is not None:
        parts += ["--minutes", str(entry["minutes"])]
    if entry["runs"] is not None:
        parts += ["--runs", str(entry["runs"])]
    parts += ["--results", PLACEHOLDER]
    return " ".join(parts)


def plan(round_dir: Path, selectors: list[str]) -> list[dict]:
    """One entry per ``(profile, workload, engine)`` cell the selectors name."""
    if not round_dir.is_dir():
        raise PlanError(f"not a directory: {round_dir}")
    cells: dict[tuple[str, str, str], list[dict]] = {}
    for r in select(round_dir, selectors):
        cells.setdefault((r["profile"], r["workload"], r["engine"]), []).append(r)
    return [_cell(round_dir, p, w, e, rows) for (p, w, e), rows in sorted(cells.items())]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("round", help="results round directory the repeats were measured in")
    ap.add_argument("selectors", nargs="+",
                    help="round repeat directory or cell prefix to re-run")
    ap.add_argument("--json", action="store_true", help="print the plan as JSON")
    a = ap.parse_args(argv)
    try:
        entries = plan(Path(a.round), a.selectors)
    except PlanError as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 2
    if a.json:
        print(json.dumps(entries, indent=1))
        return 0
    for e in entries:
        replaced = e["replaces"]
        span = replaced[0] if len(replaced) == 1 else f"{replaced[0]} .. {replaced[-1]}"
        print(f"# {e['profile']} / {e['workload']} / {e['engine']} replaces {span}")
        print(e["command"])
        print(f"# then: python3 benchmarks/scripts/round_overlay.py {a.round} {PLACEHOLDER} "
              "<out-dir> --check")
    return 0


if __name__ == "__main__":
    sys.exit(main())
