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

A kind cell that installs the Airflow chart (``airflow-k8s``, ``airflow-multi``)
needs the chart tarball ``run_suite.sh`` pins (``AIRFLOW_CHART_VERSION``) on the
host, because the host cannot fetch it from archive.apache.org (RSI-020).  With
``--chart-tgz <host path>`` the printed command carries the
``AIRFLOW_CHART_TGZ=<path>`` prefix, a tarball whose file name is not the pinned
chart is refused by name, and without ``--chart-tgz`` the plan prints the
pre-fetch step that supplies the chart beside the command.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import criterion3_gate
import fetch_airflow_chart

PLACEHOLDER = "<rerun-dir>"
# kind engines `run_suite.sh` installs the Airflow Helm chart for (`kind_up`).
CHART_ENGINES = ("airflow-k8s", "airflow-multi")


class PlanError(Exception):
    """The re-run command cannot be derived from the round as recorded."""


def needs_chart(profile: str, engine: str) -> bool:
    """Whether a cell's engine installs the Airflow Helm chart in a kind round."""
    return profile == "kind" and engine in CHART_ENGINES


def chart_pin(run_suite: Path | None = None) -> str:
    """The Airflow chart version ``run_suite.sh`` pins (``AIRFLOW_CHART_VERSION``)."""
    path = run_suite or Path(__file__).with_name("run_suite.sh")
    try:
        return fetch_airflow_chart.pinned_version(path)
    except fetch_airflow_chart.ChartError as exc:
        raise PlanError(str(exc)) from exc


def chart_tarball(version: str) -> str:
    """The pinned chart's tarball file name (the Helm index entry's own name)."""
    return f"{fetch_airflow_chart.CHART_NAME}-{version}.tgz"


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


def _cell(round_dir: Path, profile: str, workload: str, engine: str, rows: list[dict],
          chart_tgz: str | None = None, run_suite: Path | None = None) -> dict:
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
        "chart_version": None, "chart_tgz": None,
    }
    if needs_chart(profile, engine):
        version = chart_pin(run_suite)
        expected = chart_tarball(version)
        if chart_tgz is not None and Path(chart_tgz).name != expected:
            raise PlanError(
                f"{profile}/{workload}/{engine}: chart tarball {Path(chart_tgz).name} is not the "
                f"pinned chart {expected} (run_suite.sh AIRFLOW_CHART_VERSION {version})")
        entry["chart_version"] = version
        entry["chart_tgz"] = chart_tgz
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
    line = " ".join(parts)
    if entry.get("chart_tgz"):
        line = f"AIRFLOW_CHART_TGZ={entry['chart_tgz']} {line}"
    return line


def plan(round_dir: Path, selectors: list[str], chart_tgz: str | None = None,
         run_suite: Path | None = None) -> list[dict]:
    """One entry per ``(profile, workload, engine)`` cell the selectors name."""
    if not round_dir.is_dir():
        raise PlanError(f"not a directory: {round_dir}")
    cells: dict[tuple[str, str, str], list[dict]] = {}
    for r in select(round_dir, selectors):
        cells.setdefault((r["profile"], r["workload"], r["engine"]), []).append(r)
    return [_cell(round_dir, p, w, e, rows, chart_tgz, run_suite)
            for (p, w, e), rows in sorted(cells.items())]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("round", help="results round directory the repeats were measured in")
    ap.add_argument("selectors", nargs="+",
                    help="round repeat directory or cell prefix to re-run")
    ap.add_argument("--json", action="store_true", help="print the plan as JSON")
    ap.add_argument("--chart-tgz",
                    help="the pre-fetched Airflow chart tarball as the benchmark host sees it "
                         "(kind airflow-k8s/airflow-multi cells); the command carries it as "
                         "AIRFLOW_CHART_TGZ=")
    ap.add_argument("--run-suite", default=str(Path(__file__).with_name("run_suite.sh")),
                    help="run_suite.sh whose AIRFLOW_CHART_VERSION pins the chart "
                         "(default: the one beside this script)")
    a = ap.parse_args(argv)
    try:
        entries = plan(Path(a.round), a.selectors, a.chart_tgz, Path(a.run_suite))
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
        if e["chart_version"] and not e["chart_tgz"]:
            print(f"# chart: this cell installs Airflow chart {e['chart_version']} "
                  f"({chart_tarball(e['chart_version'])}) and the host cannot fetch it — pre-fetch with "
                  "python3 benchmarks/scripts/fetch_airflow_chart.py --out-dir <dir>, copy the tarball "
                  "to the host and pass --chart-tgz <host path> to carry AIRFLOW_CHART_TGZ=")
        print(e["command"])
        print(f"# then: python3 benchmarks/scripts/round_overlay.py {a.round} {PLACEHOLDER} "
              "<out-dir> --check")
    return 0


if __name__ == "__main__":
    sys.exit(main())
