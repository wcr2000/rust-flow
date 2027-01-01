"""Render the publication summary of a benchmark results round.

``docs/sop/BENCHMARK_PROTOCOL.md`` (Publication template) asks for engine
versions, profile, hardware, workload, a table of measured values with units,
distribution/uncertainty, n and raw data links, the correctness result and
caveats.  Every one of those facts is in the round directory (per-repeat
``summary.json``, the profile manifests, the criterion 3 gate), but the summary
was hand-read from 110 files and nothing refused to emit one for a round that
fails criterion 3 of ``benchmarks/PLAN.md``.

This script builds the summary from the recorded files only — no new
measurement, the round directory is never modified — and refuses a round the
gate scores NOT MET:

  python3 benchmarks/scripts/round_summary.py <round-dir>
  python3 benchmarks/scripts/round_summary.py <round> --json
  python3 benchmarks/scripts/round_summary.py <round> --out summary.md
  python3 benchmarks/scripts/round_summary.py <round> --check   # exit 1 when not met
  python3 benchmarks/scripts/round_summary.py <round> --caveat "shared WSL2 host"

The measured-values section reports, for every metric of every cell
(profile / workload / engine), the median and IQR **across repeats** of the
per-repeat p50/p95/p99 ``summary.json`` records, with the pooled sample count
n (inclusive linear quartiles, ``statistics.quantiles``) and the min-max across
repeats of each of those per-repeat percentiles (the protocol's run sequence asks
for median, IQR and min/max across repeats; RSI-028).  A metric a repeat
did not measure is ``null`` and prints ``unmeasured``, never 0.  Caveats the
round README records in prose (host, reduced scope) are passed with
``--caveat``.

Each cell also reports the resources its repeats recorded (``summary.json``
``resources``, RSI-026): the across-repeat median [min-max] of the
whole-deployment peak MiB, the core deployment's memory (sampled total less
the per-task ``task-pods`` component), the sampled total memory p50 and the
window CPU seconds; a cell with no sample reads ``unmeasured``, never 0.

When the round directory is an overlaid copy (``overlay.json`` written by
``round_overlay.py``), the summary states the re-run: how many repeats were
replaced and from which directory, and — per profile — the re-run's own
``manifest-<profile>.json`` record (RSI-025), because the re-run repeats were
measured on the host and toolchain the re-run recorded, not on the round's.

The protocol's fifth bullet ("Reproduction commands and reviewer") is rendered
too (RSI-027): per cell the ``run_suite.sh`` re-run command ``rerun_plan.py``
derives from the round's recorded window (a cell the record cannot reproduce is
named with the reason, never given a guessed command) and a reviewer line from
``--reviewer NAME`` (``not recorded`` until a maintainer is named).

Exit codes: 0 summary printed/written; 1 ``--check`` and criterion 3 not met;
2 refusal (not met, or not a directory) with the reason on stderr and nothing
written.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
from pathlib import Path

import criterion3_gate
import rerun_plan

# Metric order of summarize.py's ``metrics_ms``; any other key is appended sorted.
METRICS = ("first_user_ms", "handoff_user_ms", "first_task_ms", "overhead_ms",
           "dispatch_ms", "handoff_ms", "retry_gap_ms", "timeout_ms")
PERCENTILES = ("p50", "p95", "p99")
# resources of a cell: the per-repeat fields round_summary reads from summary.json
TASK_PODS = "task-pods"
RESOURCE_FIELDS = ("peak_mib", "core_mem_p50_mib", "total_mem_p50_mib", "cpu_seconds")


def _quartiles(values: list[float]) -> dict | None:
    """Median and IQR of the values; None for an empty list."""
    if not values:
        return None
    q1, q2, q3 = statistics.quantiles(values, n=4, method="inclusive")
    return {"median": q2, "iqr": q3 - q1, "q1": q1, "q3": q3,
            "min": min(values), "max": max(values)}


def metric_record(samples: list) -> dict:
    """Across-repeat summary of one metric (a list of ``metrics_ms[m]`` dicts).

    A repeat that did not measure the metric records ``n`` 0 and null
    percentiles (or no entry at all); it adds nothing to the pooled n and does
    not count as a measured repeat.
    """
    measured = [m for m in samples if isinstance(m, dict)]
    record = {"repeats": sum(1 for m in measured if any(m.get(p) is not None for p in PERCENTILES)),
              "n": sum(int(m.get("n") or 0) for m in measured)}
    for p in PERCENTILES:
        record[p] = _quartiles([float(m[p]) for m in measured if m.get(p) is not None])
    return record


def cell_metrics(summaries: list[dict]) -> dict:
    """Every metric the cell's repeats recorded, in a stable order."""
    present = {name for s in summaries for name in (s.get("metrics_ms") or {})}
    names = [m for m in METRICS if m in present]
    names += sorted(n for n in present if n not in METRICS)
    return {name: metric_record([(s.get("metrics_ms") or {}).get(name) for s in summaries])
            for name in names}


def _spread(values: list[float]) -> dict | None:
    """Median and [min, max] of the per-repeat values; None for an empty list."""
    if not values:
        return None
    return {"median": statistics.median(values), "min": min(values), "max": max(values),
            "repeats": len(values)}


def repeat_resources(summary: dict) -> dict:
    """One repeat's recorded resources (``summary.json`` ``resources``).

    ``peak_mib`` is the repeat's whole-deployment peak (``total_peak_mib``),
    ``cpu_seconds`` its window CPU seconds (``total_cpu_seconds``),
    ``total_mem_p50_mib`` the median of its sampled total memory
    (``total_mem_mib.p50``) and ``core_mem_p50_mib`` that total less the
    per-task ``task-pods`` component (the kind profile sums per-task pods into
    one coarse component), i.e. the core deployment's memory.  A repeat that
    recorded no sample yields None, never 0.
    """
    res = summary.get("resources")
    if not isinstance(res, dict):
        res = {}
    total = res.get("total_mem_mib")
    total_p50 = total.get("p50") if isinstance(total, dict) else None
    core = None
    if total_p50 is not None:
        components = res.get("components")
        pods = components.get(TASK_PODS) if isinstance(components, dict) else None
        pod_mem = (pods.get("mem_mib") or {}) if isinstance(pods, dict) else {}
        core = float(total_p50) - float(pod_mem.get("p50") or 0.0)
    return {"peak_mib": res.get("total_peak_mib"), "cpu_seconds": res.get("total_cpu_seconds"),
            "total_mem_p50_mib": total_p50, "core_mem_p50_mib": core}


def cell_resources(summaries: list[dict]) -> dict:
    """Across-repeat resources of one cell: median [min-max] of each per-repeat record."""
    recs = [repeat_resources(s) for s in summaries]
    record = {field: _spread([float(r[field]) for r in recs if r[field] is not None])
              for field in RESOURCE_FIELDS}
    record["repeats"] = sum(1 for r in recs
                            if any(r[field] is not None for field in RESOURCE_FIELDS))
    return record


OVERLAY_MANIFEST = "overlay.json"
# the manifest fields a publication summary prints, and the overlay records
MANIFEST_KEEP = ("collected_utc", "host", "tools", "repo", "images", "airflow_chart_version")


def overlay_record(root: Path) -> dict | None:
    """The re-run overlay the round directory records, or None when it has none.

    An overlaid copy holds repeats measured by a re-run: which ones, from
    which directory, and under which manifest.  A missing or unreadable
    ``overlay.json`` is reported as such, never as "no overlay".
    """
    path = root / OVERLAY_MANIFEST
    if not path.is_file():
        return None
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        raw = None
    if not isinstance(raw, dict):
        return {"path": OVERLAY_MANIFEST, "readable": False, "base": None, "rerun": None,
                "replaced": [], "profiles": {}, "rerun_manifests": {}}
    replaced = [str(rel) for rel in (raw.get("replaced") or [])]
    profiles: dict = {}
    for rel in replaced:
        profile = rel.split("/")[0]
        profiles[profile] = profiles.get(profile, 0) + 1
    manifests = {}
    for profile, rec in sorted((raw.get("rerun_manifests") or {}).items()):
        if isinstance(rec, dict):
            kept = {k: rec.get(k) for k in MANIFEST_KEEP if k in rec}
            kept["path"] = rec.get("path")
            manifests[profile] = kept
    return {"path": OVERLAY_MANIFEST, "readable": True,
            "base": raw.get("base"), "rerun": raw.get("overlay"),
            "replaced": replaced, "profiles": profiles, "rerun_manifests": manifests}


def manifest(root: Path, profile: str) -> dict | None:
    """The profile's ``manifest-*.json`` record, or None when absent/unreadable."""
    found = sorted((root / profile).rglob("manifest-*.json"))
    if not found:
        return None
    try:
        raw = json.loads(found[0].read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    keep = ("collected_utc", "host", "tools", "repo", "images", "airflow_chart_version")
    out = {k: raw.get(k) for k in keep if k in raw}
    out["path"] = found[0].relative_to(root).as_posix()
    return out


def cell_reproduction(root: Path, profile: str, workload: str, engine: str) -> dict:
    """The recorded ``run_suite.sh`` command that re-runs one cell (RSI-027).

    Derived from the round's ``window.json``/``summary.json`` by
    ``rerun_plan.plan()``; a cell the record cannot reproduce carries the
    reason instead of a command, never a guessed one.
    """
    selector = f"{profile}/raw/measured/{workload}/{engine}"
    try:
        entries = rerun_plan.plan(root, [selector])
    except rerun_plan.PlanError as exc:
        return {"profile": profile, "workload": workload, "engine": engine,
                "command": None, "error": str(exc), "chart_version": None}
    return {"profile": profile, "workload": workload, "engine": engine,
            "command": entries[0]["command"], "error": None,
            "chart_version": entries[0].get("chart_version")}


def build(root: Path, caveats: list[str] | None = None,
          reviewer: str | None = None) -> dict:
    """Build the summary dict; ``publishable`` is False with the gate blockers
    when criterion 3 of benchmarks/PLAN.md is not met."""
    gate = criterion3_gate.evaluate(root)
    if not gate["criterion_3"]["met"]:
        return {"round": root.name, "publishable": False,
                "blockers": list(gate["criterion_3"]["reasons"])}
    rows = criterion3_gate.repeats(root)
    grouped: dict[tuple, list] = {}
    for r in rows:
        summary = json.loads((root / r["path"]).read_text(encoding="utf-8"))
        grouped.setdefault((r["profile"], r["workload"], r["engine"]), []).append((r, summary))
    cells = []
    for key in sorted(grouped):
        items = sorted(grouped[key], key=lambda x: x[0]["repeat"])
        summaries = [s for _, s in items]
        cells.append({
            "profile": key[0], "workload": key[1], "engine": key[2],
            "repeats": len(items),
            "passed": sum(1 for r, _ in items if (r["correctness"] or {}).get("pass")),
            "raw": sorted({Path(r["path"]).parent.as_posix() for r, _ in items}),
            "metrics": cell_metrics(summaries),
            "resources": cell_resources(summaries),
        })
    profiles = sorted({c["profile"] for c in cells})
    unmeasured = []
    for c in cells:
        missing = [name for name, rec in c["metrics"].items() if rec["repeats"] == 0]
        if missing:
            unmeasured.append(f"{c['profile']}/{c['workload']}/{c['engine']}: " + ", ".join(missing))
    unmeasured_resources = [f"{c['profile']}/{c['workload']}/{c['engine']}"
                            for c in cells if c["resources"]["repeats"] == 0]
    reproduction = [cell_reproduction(root, c["profile"], c["workload"], c["engine"])
                    for c in cells]
    return {
        "round": root.name,
        "publishable": True,
        "criterion_3": gate["criterion_3"],
        "scope": {
            "profiles": profiles,
            "workloads": sorted({c["workload"] for c in cells}),
            "cells": len(cells),
            "repeats": len(rows),
            "coverage": gate["coverage"],
        },
        "versions": {p: manifest(root, p) for p in profiles},
        "overlay": overlay_record(root),
        "cells": cells,
        "correctness": {"failures": gate["failures"],
                        "lost_or_duplicated": gate["lost_or_duplicated"], "w3": gate["w3"]},
        "caveats": list(caveats or []),
        "reviewer": reviewer or None,
        "reproduction": reproduction,
        "unmeasured": unmeasured,
        "unmeasured_resources": unmeasured_resources,
    }


def _fmt(value: float) -> str:
    return f"{value:.2f}"


def _sha(value) -> str:
    return str(value or "").split()[0] if value else "not recorded"


def _one_line(value) -> str:
    """A manifest value on one line (``kubectl --version`` prints two)."""
    return " ".join(str(value or "").split())


def _manifest_lines(record: dict) -> list[str]:
    """One manifest's recorded facts (repo, host, tools, images, chart)."""
    lines = []
    host = record.get("host") or {}
    repo = record.get("repo") or {}
    if repo:
        lines.append(f"- repo: commit {str(repo.get('commit') or 'unknown')[:12]}, "
                     f"dirty {repo.get('dirty')}, Cargo.lock sha256 {_sha(repo.get('cargo_lock_sha256'))}, "
                     f"workloads.json sha256 {_sha(repo.get('workloads_sha256'))}")
    if host:
        lines.append(f"- host: {host.get('os', 'unknown')}, kernel {host.get('kernel', 'unknown')}, "
                     f"{host.get('cpu_model', 'unknown')} ({host.get('cpus_online', '?')} CPUs), "
                     f"mem_total {host.get('mem_total', 'unknown')}")
    tools = record.get("tools") or {}
    if tools:
        lines.append("- tools: " + ", ".join(f"{k} {_one_line(v)}" for k, v in sorted(tools.items())))
    images = record.get("images") or {}
    if images:
        lines.append("- images: " + ", ".join(f"{k} {_one_line(v)}" for k, v in sorted(images.items())))
    if record.get("airflow_chart_version"):
        lines.append(f"- airflow chart: {record['airflow_chart_version']}")
    return lines


def _versions_lines(profile: str, record: dict | None, overlay: dict | None = None) -> list[str]:
    lines = [f"### {profile}"]
    if not record:
        lines.append("- manifest: not recorded")
    else:
        lines.append(f"- manifest: {record['path']} "
                     f"(collected {record.get('collected_utc', 'unknown')})")
        lines += _manifest_lines(record)
    count = ((overlay or {}).get("profiles") or {}).get(profile, 0)
    if count:
        rerun = ((overlay or {}).get("rerun_manifests") or {}).get(profile)
        if rerun:
            lines.append(f"- re-run manifest ({count} overlaid repeat(s)): `{rerun.get('path')}` "
                         f"(collected {rerun.get('collected_utc', 'unknown')})")
            lines += ["- re-run " + ln[2:] for ln in _manifest_lines(rerun)]
        else:
            lines.append(f"- re-run manifest ({count} overlaid repeat(s)): not recorded — the "
                         "manifest above is not the environment of the overlaid repeats")
    return lines


def _metric_line(name: str, rec: dict) -> str:
    """One metric's across-repeat record: median [IQR] and min-max per percentile.

    The min-max is across repeats of the per-repeat percentile values, the
    third statistic ``BENCHMARK_PROTOCOL.md`` Run sequence step 5 asks for
    beside the median and IQR (RSI-028); a percentile a repeat did not measure
    adds no bound, and a percentile with no measured repeat prints unmeasured.
    """
    parts = []
    spread = []
    for p in PERCENTILES:
        q = rec[p]
        parts.append(f"{p} unmeasured" if q is None
                     else f"{p} {_fmt(q['median'])} [{_fmt(q['iqr'])}]")
        if q is not None and q.get("min") is not None and q.get("max") is not None:
            spread.append(f"{p} {_fmt(q['min'])}-{_fmt(q['max'])}")
    line = f"- {name} (repeats {rec['repeats']}, pooled n {rec['n']}): " + ", ".join(parts)
    if spread:
        line += "; across-repeat min-max: " + ", ".join(spread)
    return line


def _resources_line(cell: dict) -> str:
    """One cell's recorded memory and CPU: median [min-max] across its repeats."""
    rec = cell.get("resources") or {}
    if not rec.get("repeats"):
        return "- resources: unmeasured"
    parts = []

    def add(field: str, label: str) -> None:
        spread = rec.get(field)
        if spread:
            parts.append(f"{label} {_fmt(spread['median'])} "
                         f"[{_fmt(spread['min'])}-{_fmt(spread['max'])}]")

    add("peak_mib", "peak MiB")
    add("core_mem_p50_mib", "core mem MiB p50")
    add("total_mem_p50_mib", "total mem MiB p50")
    add("cpu_seconds", "CPU-s")
    return f"- resources (repeats {rec['repeats']}): " + ", ".join(parts)


def render(result: dict) -> str:
    """The protocol's Publication template as markdown for a publishable round."""
    lines = [f"# RustFlow benchmark round {result['round']} — publication summary", ""]
    lines.append("Criterion 3 of benchmarks/PLAN.md: MET")
    sc = result["scope"]
    cover = ("complete — every profile and setup of PLAN.md" if sc["coverage"]["complete"]
             else "INCOMPLETE")
    lines.append(f"Scope: {len(sc['profiles'])} profile(s) ({', '.join(sc['profiles'])}), "
                 f"{len(sc['workloads'])} workload(s), {sc['cells']} cell(s), "
                 f"{sc['repeats']} repeat(s); coverage {cover}")
    overlay = result.get("overlay")
    if overlay:
        if overlay.get("readable"):
            where = ", ".join(f"{p} {n}" for p, n in sorted(overlay["profiles"].items())) or "none"
            lines.append(f"Overlay: {len(overlay['replaced'])} repeat(s) re-run from "
                         f"`{overlay.get('rerun')}` ({where}) — `{overlay['path']}`")
        else:
            lines.append(f"Overlay: `{overlay['path']}` is present but unreadable — the repeats "
                         "it replaced and their manifest are not known")
    lines.append("")
    lines.append("## Versions and hardware")
    for profile in sc["profiles"]:
        lines += _versions_lines(profile, result["versions"].get(profile), overlay)
    lines.append("")
    lines.append("## Measured values (ms; median [IQR] across repeats of the per-repeat "
                 "p50/p95/p99, pooled n; across-repeat min-max of each percentile)")
    lines.append("Resources per cell: median [min-max] across repeats of the per-repeat "
                 "whole-deployment peak MiB, core deployment memory MiB p50 (sampled total "
                 "less the per-task task-pods component), sampled total memory MiB p50 and "
                 "window CPU-seconds, from each repeat's summary.json resources; unmeasured "
                 "means no repeat of the cell recorded a sample.")
    for c in result["cells"]:
        lines.append(f"### {c['profile']} / {c['workload']} / {c['engine']} — "
                     f"{c['passed']}/{c['repeats']} repeats pass")
        lines.append("- raw: " + ", ".join(c["raw"]))
        if not c["metrics"]:
            lines.append("- metrics: none recorded")
        else:
            for name, rec in c["metrics"].items():
                if rec["repeats"] == 0:
                    lines.append(f"- {name}: unmeasured")
                    continue
                lines.append(_metric_line(name, rec))
        lines.append(_resources_line(c))
    lines.append("")
    lines.append("## Correctness")
    corr = result["correctness"]
    total = sum(c["passed"] for c in result["cells"])
    lines.append(f"- repeats passing the correctness gate: {total}/{sc['repeats']}")
    lines.append(f"- failed repeats: {len(corr['failures'])}")
    lines.append(f"- lost or duplicated runs: {corr['lost_or_duplicated']}")
    for profile, w in corr["w3"].items():
        engines = ", ".join(
            f"{e} " + " | ".join(criterion3_gate.states_text(sig) for sig in sigs)
            for e, sigs in w["engines"].items())
        lines.append(f"- {criterion3_gate.W3_WORKLOAD} outcomes, {profile}: {engines} — {w['verdict']}")
    lines.append("")
    lines.append("## Caveats")
    if not result["caveats"] and not result["unmeasured"] and not result.get("unmeasured_resources"):
        lines.append("- none recorded")
    for caveat in result["caveats"]:
        lines.append(f"- {caveat}")
    for item in result["unmeasured"]:
        lines.append(f"- unmeasured metrics: {item}")
    if result.get("unmeasured_resources"):
        lines.append("- unmeasured resources (no repeat recorded a sample): "
                     + ", ".join(result["unmeasured_resources"]))
    lines.append("")
    lines.append("## Reproduction and reviewer")
    lines.append("- every cell's re-run command below is derived from its recorded window.json/"
                 "summary.json by rerun_plan.py (`--results <rerun-dir>` writes outside the round); "
                 "fold a re-run back with round_overlay.py <round> <rerun-dir> <out-dir> --check")
    for r in result.get("reproduction") or []:
        name = f"{r['profile']}/{r['workload']}/{r['engine']}"
        if r["command"]:
            chart = (f" — installs Airflow chart {r['chart_version']}: the command carries "
                     "AIRFLOW_CHART_TGZ= only from rerun_plan.py --chart-tgz <host path>"
                     if r.get("chart_version") else "")
            lines.append(f"- {name}: `{r['command']}`{chart}")
        else:
            lines.append(f"- {name}: not derived — {r['error']}")
    if result.get("reviewer"):
        lines.append(f"- reviewer: {result['reviewer']}")
    else:
        lines.append("- reviewer: not recorded — name the maintainer who reviewed the round "
                     "before publication (`--reviewer NAME`)")
    lines.append("")
    lines.append("## Raw data")
    lines.append("- every repeat directory is listed per cell above (summary.json, window.json, "
                 "attempts.csv, effects.jsonl, samples.csv, driver.log, summary.log); the round "
                 "README and overlay.json, when present, record the round's scope and any re-run "
                 "overlay")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("round", help="results round directory, e.g. benchmarks/results/2026-12-21/63319a5")
    ap.add_argument("--json", action="store_true", help="print the summary as JSON")
    ap.add_argument("--out", metavar="FILE", help="write the summary to FILE (nothing when refused)")
    ap.add_argument("--check", action="store_true", help="exit 1 when criterion 3 is not met")
    ap.add_argument("--caveat", action="append", default=[], metavar="TEXT",
                    help="caveat line to carry into the summary (repeatable)")
    ap.add_argument("--reviewer", metavar="NAME",
                    help="maintainer who reviewed the round (a reviewer is named before "
                         "publication; without it the summary reads `not recorded`)")
    a = ap.parse_args(argv)
    root = Path(a.round)
    if not root.is_dir():
        print(f"not a directory: {root}", file=sys.stderr)
        return 2
    result = build(root, caveats=a.caveat, reviewer=a.reviewer)
    if not result["publishable"]:
        print(f"refused: {root} — criterion 3 is NOT MET: " + "; ".join(result["blockers"]),
              file=sys.stderr)
        return 1 if a.check else 2
    text = json.dumps(result, indent=1) if a.json else render(result)
    if a.out:
        Path(a.out).write_text(text + "\n", encoding="utf-8")
        print(f"wrote {a.out}")
    else:
        print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
