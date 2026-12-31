"""Read-only readiness check for a benchmark host before a kind re-run.

The B12 re-run (the three 2026-12-21 kind ``w5_cron_fleet`` / ``airflow-k8s``
repeats) has to run on the benchmark host from a checkout that carries the
RSI-011 drain fix and the re-run tooling, with the pinned Airflow chart
staged, the shell scripts executable and the container images built (the
printed ``run_suite.sh`` command uses ``--no-build``).  The 2026-12-31 recon
found the ``RFBench`` node's copies were all older than that and the handoff
command died there, so this script answers the question with one read-only
command on the host:

  python3 benchmarks/scripts/node_preflight.py \\
      --checkout /opt/rfbench/rustflow \\
      --chart /mnt/d/rfbench/charts/airflow-1.22.0.tgz

It prints ``READY`` (exit 0) or ``NOT READY`` with the fix for every gap
(exit 1); ``--json`` prints the checks as a dict.  Nothing on the host is
changed: the checks only read the checkout, stat the chart and probe for the
tools and images.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

import fetch_airflow_chart

DEFAULT_ENGINE = "airflow-k8s"
# kind engines `run_suite.sh` installs the Airflow Helm chart for (`kind_up`).
CHART_ENGINES = ("airflow-k8s", "airflow-multi")
# (file, marker, the change that marker proves the checkout carries)
MARKERS = (
    ("benchmarks/scripts/driver.py", "close_cron_window", "the RSI-011 drain fix"),
    ("benchmarks/scripts/summarize.py", "post_window", "the RSI-012 window scope"),
)
REQUIRED_FILES = (
    "benchmarks/scripts/run_suite.sh",
    "benchmarks/scripts/env_manifest.sh",
    "benchmarks/scripts/rerun_plan.py",
    "benchmarks/scripts/criterion3_gate.py",
    "benchmarks/scripts/round_overlay.py",
    "benchmarks/scripts/fetch_airflow_chart.py",
)
EXECUTABLES = ("benchmarks/scripts/run_suite.sh", "benchmarks/scripts/env_manifest.sh")
TOOLS = ("docker", "kind", "helm", "kubectl")
IMAGES = ("rustflow-bench/rustflow:dev", "rustflow-bench/airflow:3.1.7")
REFRESH_FIX = ("the checkout is older than the re-run tooling: git fetch "
               "https://github.com/wcr2000/rust-flow.git main and "
               "git checkout -B b12-kind-w5 FETCH_HEAD in it")
IMAGE_FIX = ("build the images once on the host: docker build -f benchmarks/config/rustflow/Dockerfile "
             "-t rustflow-bench/rustflow:dev . and docker build -f benchmarks/config/airflow/Dockerfile "
             "-t rustflow-bench/airflow:3.1.7 . (or run run_suite.sh once without --no-build)")


def probe(argv: list[str]) -> tuple[int, str]:
    """Run one read-only probe command; return (exit code, stdout)."""
    try:
        done = subprocess.run(argv, capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.SubprocessError) as exc:
        return 127, str(exc)
    return done.returncode, done.stdout.strip()


def _item(name: str, ok: bool, detail: str, fix: str = "") -> dict:
    return {"name": name, "ok": bool(ok), "detail": detail, "fix": "" if ok else fix}


def _chart_result(checkout: Path, chart: str | None, engine: str,
                  probe_fn) -> tuple[list[dict], str | None]:
    if engine not in CHART_ENGINES:
        return [_item("chart:tarball", True, f"engine {engine} does not install the Airflow chart")], None
    run_suite = checkout / "benchmarks/scripts/run_suite.sh"
    try:
        version = fetch_airflow_chart.pinned_version(run_suite)
    except fetch_airflow_chart.ChartError as exc:
        return [_item("chart:pin", False, f"cannot read the chart pin from run_suite.sh: {exc}",
                      "the checkout's run_suite.sh must carry AIRFLOW_CHART_VERSION")], None
    expected = f"{fetch_airflow_chart.CHART_NAME}-{version}.tgz"
    fetch_fix = (f"python3 benchmarks/scripts/fetch_airflow_chart.py --out-dir <dir>, copy {expected} "
                 f"to the host and pass --chart-tgz <host path> to rerun_plan.py")
    if not chart:
        return [_item("chart:tarball", False,
                      f"engine {engine} installs Airflow chart {version} ({expected}) but no --chart was given",
                      fetch_fix)], version
    path = Path(chart)
    if not path.is_file():
        return [_item("chart:tarball", False, f"chart tarball not found: {chart}", fetch_fix)], version
    if path.name != expected:
        return [_item("chart:tarball", False,
                      f"{path.name} is not the pinned chart {expected} "
                      f"(run_suite.sh AIRFLOW_CHART_VERSION {version})", fetch_fix)], version
    return [_item("chart:tarball", True, f"{expected} is staged at {chart}")], version


def check(checkout: Path, chart: str | None = None, engine: str = DEFAULT_ENGINE,
          probe_fn=probe) -> dict:
    """Every readiness check for one host checkout; ``ready`` only when all pass."""
    checkout = Path(checkout)
    checks: list[dict] = []
    for rel, marker, label in MARKERS:
        path = checkout / rel
        if not path.is_file():
            checks.append(_item(f"harness:{rel}", False,
                                f"{rel} is missing from {checkout.as_posix()}", REFRESH_FIX))
        elif marker not in path.read_text(encoding="utf-8", errors="replace"):
            checks.append(_item(f"harness:{rel}", False,
                                f"{rel} has no `{marker}` — this checkout predates {label}",
                                REFRESH_FIX))
        else:
            checks.append(_item(f"harness:{rel}", True, f"{rel} carries `{marker}` ({label})"))
    for rel in REQUIRED_FILES:
        present = (checkout / rel).is_file()
        checks.append(_item(f"file:{rel}", present,
                            f"{rel} present" if present
                            else f"{rel} is missing from {checkout.as_posix()}", REFRESH_FIX))
    for rel in EXECUTABLES:
        if not (checkout / rel).is_file():
            continue  # the file check already names it missing
        rc, _ = probe_fn(["test", "-x", str(checkout / rel)])
        checks.append(_item(f"exec:{rel}", rc == 0,
                            f"{rel} is executable" if rc == 0 else f"{rel} is not executable",
                            f"chmod +x {rel} (and git update-index --chmod=+x {rel} in the repo)"))
    for tool in TOOLS:
        rc, out = probe_fn(["which", tool])
        checks.append(_item(f"tool:{tool}", rc == 0,
                            f"{tool} at {out}" if rc == 0 else f"{tool} is not on PATH",
                            f"install {tool} on the host (kind profile requirements: docker, kind, helm, kubectl)"))
    for image in IMAGES:
        rc, _ = probe_fn(["docker", "image", "inspect", image])
        checks.append(_item(f"image:{image}", rc == 0,
                            f"image {image} present" if rc == 0 else f"image {image} is not built",
                            IMAGE_FIX))
    chart_checks, version = _chart_result(checkout, chart, engine, probe_fn)
    checks.extend(chart_checks)
    failed = [c["name"] for c in checks if not c["ok"]]
    return {"ready": not failed, "checkout": checkout.as_posix(), "engine": engine,
            "chart": chart, "chart_version": version, "checks": checks, "failed": failed}


def render(result: dict) -> str:
    """Human lines for a ``check()`` result: READY, or NOT READY plus each fix."""
    failed = [c for c in result["checks"] if not c["ok"]]
    if not failed:
        chart = f" (chart {result['chart_version']})" if result.get("chart_version") else ""
        return (f"READY: {result['checkout']} can run the {result['engine']} kind re-run as printed{chart}"
                f" — {len(result['checks'])} checks passed")
    lines = [f"NOT READY: {len(failed)} of {len(result['checks'])} checks failed — "
             f"{result['checkout']} cannot run the {result['engine']} kind re-run as printed"]
    for item in failed:
        lines.append(f"  - {item['name']}: {item['detail']}")
        if item["fix"]:
            lines.append(f"    fix: {item['fix']}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--checkout", default=str(Path(__file__).resolve().parents[2]),
                    help="harness checkout on the benchmark host (default: this repository)")
    ap.add_argument("--chart", help="the pre-fetched Airflow chart tarball as the host sees it")
    ap.add_argument("--engine", default=DEFAULT_ENGINE,
                    help=f"engine the re-run measures (default {DEFAULT_ENGINE})")
    ap.add_argument("--json", action="store_true", help="print the checks as JSON")
    a = ap.parse_args(argv)
    result = check(Path(a.checkout), a.chart, a.engine)
    if a.json:
        print(json.dumps(result, indent=1))
    else:
        print(render(result))
    return 0 if result["ready"] else 1


if __name__ == "__main__":
    sys.exit(main())
