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
n (inclusive linear quartiles, ``statistics.quantiles``).  A metric a repeat
did not measure is ``null`` and prints ``unmeasured``, never 0.  Caveats the
round README records in prose (host, reduced scope) are passed with
``--caveat``.

When the round directory is an overlaid copy (``overlay.json`` written by
``round_overlay.py``), the summary states the re-run: how many repeats were
replaced and from which directory, and — per profile — the re-run's own
``manifest-<profile>.json`` record (RSI-025), because the re-run repeats were
measured on the host and toolchain the re-run recorded, not on the round's.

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

# Metric order of summarize.py's ``metrics_ms``; any other key is appended sorted.
METRICS = ("first_user_ms", "handoff_user_ms", "first_task_ms", "overhead_ms",
           "dispatch_ms", "handoff_ms", "retry_gap_ms", "timeout_ms")
PERCENTILES = ("p50", "p95", "p99")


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


def build(root: Path, caveats: list[str] | None = None) -> dict:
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
        })
    profiles = sorted({c["profile"] for c in cells})
    unmeasured = []
    for c in cells:
        missing = [name for name, rec in c["metrics"].items() if rec["repeats"] == 0]
        if missing:
            unmeasured.append(f"{c['profile']}/{c['workload']}/{c['engine']}: " + ", ".join(missing))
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
        "unmeasured": unmeasured,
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
                 "p50/p95/p99, pooled n)")
    for c in result["cells"]:
        lines.append(f"### {c['profile']} / {c['workload']} / {c['engine']} — "
                     f"{c['passed']}/{c['repeats']} repeats pass")
        lines.append("- raw: " + ", ".join(c["raw"]))
        if not c["metrics"]:
            lines.append("- metrics: none recorded")
            continue
        for name, rec in c["metrics"].items():
            if rec["repeats"] == 0:
                lines.append(f"- {name}: unmeasured")
                continue
            parts = []
            for p in PERCENTILES:
                q = rec[p]
                parts.append(f"{p} unmeasured" if q is None
                             else f"{p} {_fmt(q['median'])} [{_fmt(q['iqr'])}]")
            lines.append(f"- {name} (repeats {rec['repeats']}, pooled n {rec['n']}): " + ", ".join(parts))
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
    if not result["caveats"] and not result["unmeasured"]:
        lines.append("- none recorded")
    for caveat in result["caveats"]:
        lines.append(f"- {caveat}")
    for item in result["unmeasured"]:
        lines.append(f"- unmeasured metrics: {item}")
    lines.append("")
    lines.append("## Raw data")
    lines.append("- every repeat directory is listed per cell above (summary.json, window.json, "
                 "attempts.csv, effects.jsonl, samples.csv); the round README and overlay.json, "
                 "when present, record the round's scope and any re-run overlay")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("round", help="results round directory, e.g. benchmarks/results/2026-12-21/63319a5")
    ap.add_argument("--json", action="store_true", help="print the summary as JSON")
    ap.add_argument("--out", metavar="FILE", help="write the summary to FILE (nothing when refused)")
    ap.add_argument("--check", action="store_true", help="exit 1 when criterion 3 is not met")
    ap.add_argument("--caveat", action="append", default=[], metavar="TEXT",
                    help="caveat line to carry into the summary (repeatable)")
    a = ap.parse_args(argv)
    root = Path(a.round)
    if not root.is_dir():
        print(f"not a directory: {root}", file=sys.stderr)
        return 2
    result = build(root, caveats=a.caveat)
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
