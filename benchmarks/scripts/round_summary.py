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

The fourth bullet's cold vs warm start is rendered from the round's B02 sweep
(RSI-029): ``<profile>/raw/B02/<engine>/summary.json`` records the cold
(clean state) and warm (restart of the same deployment) start-to-ready
distributions and the ok / state-retained counts; a pair the round has no B02
file for reads ``not recorded``, never zero.

The third bullet's unsupported cases are the ``na.txt`` notes ``run_suite.sh``
leaves where the driver refused a cell as not supported (RSI-030): every note
under ``<profile>/raw/measured*/<workload>/<engine>/repeat-NN/`` is printed
under Correctness as recorded; a round with none reads ``none recorded`` and
an empty file is not a record.

The first bullet's workload is rendered from what the cell actually measured
(RSI-032): the arrival kind, the pipelines, the window length and arrival rate
(where the window was timed) and the runs per pipeline (where it was run-counted)
recorded in the cell's ``window.json``/``summary.json`` — the files
``rerun_plan.py`` derives a re-run command from.  A cell the record cannot
describe reads ``not recorded`` with the reason, never a guessed scope.

The template's task runtime effects are the counters each repeat recorded
beside its latency (RSI-033): under ``## Correctness`` every cell gets one line
summing its repeats' ``attempts``, ``effects``, failed attempts (with the
recorded expected-by-design flag), the runs the driver triggered and saw, and
the run states.  A cell whose repeats recorded none of those fields reads
``not recorded`` — never zeros — and a partial record says how many repeats it
covers.  ``--json`` carries ``effects`` per cell.

The cron window drain outcome recorded beside the window is rendered too
(RSI-034): a cron repeat's ``window.json`` ``drain`` records whether the runs
still in flight finished when the window closed (``drained``), how long the
driver waited (``waited_ms``) and how many were still pending
(``still_pending``) — the property criterion 3's cron repeats failed on in
2026-12-21 (ADR-041).  Each cell that recorded one gets one line under
Correctness; a cell with none is not printed and a round with none reads
``not recorded``.  ``--json`` carries ``drain`` per cell.

The first bullet's hardware record is completed by the host limits
``env_manifest.sh`` records beside the CPU and memory (RSI-035):
``host.cpu_governor`` (power setting), ``host.cgroup`` (container/cgroup) and
``host.fs_of_tmp`` (the ``/tmp`` filesystem) are printed as one
``- host limits:`` line per manifest.  A manifest that recorded none of the
three prints no such line; a recorded value is printed as recorded (a
``df -T`` output keeps its data row).

The same bullet's durability item is recorded by ``env_manifest.sh`` in a
``durability`` block and printed as one ``- durability:`` line per manifest
(RSI-037): ``rustflow_store``, ``rustflow_auth``, ``airflow_metadata_db`` and
``airflow_auth`` as the harness config sets them.  A manifest without the
block (the committed 2026-12-21 manifests predate it) prints no line.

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
# recorded cell scope (RSI-032): a pipeline set longer than this reads "<N> (<first> … <last>)"
MAX_LISTED_PIPELINES = 4
# the protocol's repeat minimum (RSI-038): BENCHMARK_PROTOCOL.md "Run sequence"
# step 3 and benchmarks/PLAN.md Procedure step 3 ask for at least 5 independent
# repeats per scenario/config, 10 preferred
PROTOCOL_MIN_REPEATS = 5
PROTOCOL_PREFERRED_REPEATS = 10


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


# cold/warm start evidence: the round's <profile>/raw/B02/<engine>/summary.json (RSI-029)
B02_DIR = ("raw", "B02")
B02_FIELDS = ("n", "p50", "p95", "min", "max")


def _dist(record) -> dict | None:
    """A recorded distribution (n, p50, p95, min, max), None when unmeasured."""
    if not isinstance(record, dict) or record.get("p50") is None:
        return None
    return {field: record.get(field) for field in B02_FIELDS}


def b02_cell(root: Path, profile: str, engine: str) -> dict:
    """One engine's recorded cold/warm starts (B02 sweep summary, RSI-029).

    ``BENCHMARK_PROTOCOL.md`` publication template bullet 4 asks for cold vs
    warm beside core/total memory.  The B02 sweep records, per profile and
    engine, the cold (clean state) and warm (restart of the same deployment)
    start-to-ready aggregate distributions (``cold_elapsed_ms``,
    ``warm_elapsed_ms``, ``warm_stop_ms``, ``warm_start_to_ready_ms``), the ok
    and state-retained row counts and the B02 correctness verdict.  Those are
    read as recorded; a round without the file yields ``recorded`` False (the
    summary prints ``not recorded``), never zeros.
    """
    path = root / profile / B02_DIR[0] / B02_DIR[1] / engine / "summary.json"
    entry = {"profile": profile, "engine": engine, "recorded": False, "path": None,
             "cold": None, "warm": None, "pass": None}
    if not path.is_file():
        return entry
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return entry
    if not isinstance(data, dict):
        return entry
    cold_rows = data.get("cold_rows") if isinstance(data.get("cold_rows"), list) else []
    warm_rows = data.get("warm_rows") if isinstance(data.get("warm_rows"), list) else []
    correctness = data.get("correctness") if isinstance(data.get("correctness"), dict) else {}
    entry.update({
        "recorded": True,
        "path": path.relative_to(root).as_posix(),
        "cold": {"requested": data.get("cold_requested"), "rows": len(cold_rows),
                 "ok": data.get("cold_ok"), "elapsed_ms": _dist(data.get("cold_elapsed_ms"))},
        "warm": {"requested": data.get("warm_requested"), "rows": len(warm_rows),
                 "ok": data.get("warm_ok"),
                 "state_same": sum(1 for r in warm_rows
                                   if isinstance(r, dict) and r.get("state_same")),
                 "elapsed_ms": _dist(data.get("warm_elapsed_ms")),
                 "stop_ms": _dist(data.get("warm_stop_ms")),
                 "start_to_ready_ms": _dist(data.get("warm_start_to_ready_ms"))},
        "pass": correctness.get("pass"),
    })
    return entry


def b02_records(root: Path, pairs: list[tuple]) -> list[dict]:
    """The round's B02 cold/warm start record for every (profile, engine) cell pair."""
    return [b02_cell(root, profile, engine) for profile, engine in pairs]


# idle baseline: the round's <profile>/raw/B01/<engine>/summary.json (RSI-031)
B01_DIR = ("raw", "B01")


def b01_cell(root: Path, profile: str, engine: str) -> dict:
    """One engine's recorded B01 idle-baseline summary (RSI-031).

    ``BENCHMARK_PROTOCOL.md`` publication template bullet 4 asks for core vs
    total memory beside cold vs warm.  The B01 sweep samples 600 s of idle per
    profile and engine and records the core RSS and total memory distributions
    (p50/p95/min/max MiB), the health-check counts, the launch-to-healthy and
    start-to-ready milliseconds, the last per-component samples and the B01
    correctness verdict.  Those are read as recorded; a round without the file
    yields ``recorded`` False (the summary prints ``not recorded``), never zeros.
    """
    path = root / profile / B01_DIR[0] / B01_DIR[1] / engine / "summary.json"
    entry = {"profile": profile, "engine": engine, "recorded": False, "path": None}
    if not path.is_file():
        return entry
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return entry
    if not isinstance(data, dict):
        return entry
    health = data.get("health_checks") if isinstance(data.get("health_checks"), dict) else {}
    correctness = data.get("correctness") if isinstance(data.get("correctness"), dict) else {}
    components = data.get("last_components") if isinstance(data.get("last_components"), dict) else {}
    entry.update({
        "recorded": True,
        "path": path.relative_to(root).as_posix(),
        "idle_seconds": data.get("idle_seconds"),
        "interval_s": data.get("interval_s"),
        "samples": data.get("samples"),
        "startup_ms": data.get("startup_ms"),
        "startup_ready_ms": data.get("startup_ready_ms"),
        "core_rss_mib": _dist(data.get("core_rss_mib")),
        "total_mem_mib": _dist(data.get("total_mem_mib")),
        "health": {"checked": health.get("checked"), "ok": health.get("ok")},
        "components": {str(k): v for k, v in components.items()},
        "pass": correctness.get("pass"),
    })
    return entry


def b01_records(root: Path, pairs: list[tuple]) -> list[dict]:
    """The round's B01 idle-baseline record for every (profile, engine) cell pair."""
    return [b01_cell(root, profile, engine) for profile, engine in pairs]


# task runtime effects of a cell (RSI-033): the counters each repeat's
# summary.json records beside its latency — attempts, effects, the runs the
# driver triggered and saw, and the run states
EFFECT_COUNTS = ("attempts", "effects", "runs_triggered", "runs_seen")


def cell_effects(summaries: list[dict], repeats: int) -> dict:
    """The recorded task runtime effects of a cell, summed over its repeats (RSI-033).

    A repeat that does not record every counter is left out of the sums and
    counted in ``recorded`` only, so a partial record says how many repeats it
    covers instead of passing as the whole cell.
    """
    recorded = attempts = effects = failed = expected = triggered = seen = 0
    pre_window = pre_window_recorded = post_runs = post_attempts = post_recorded = 0
    states: dict[str, int] = {}
    for summary in summaries:
        run_states = summary.get("run_states")
        if any(k not in summary for k in EFFECT_COUNTS) or not isinstance(run_states, dict):
            continue
        recorded += 1
        pre = summary.get("pre_window_runs")
        if isinstance(pre, int) and not isinstance(pre, bool):
            pre_window_recorded += 1
            pre_window += pre
        post_r = summary.get("post_window_runs")
        post_a = summary.get("post_window_attempts")
        if (isinstance(post_r, int) and not isinstance(post_r, bool)
                and isinstance(post_a, int) and not isinstance(post_a, bool)):
            post_recorded += 1
            post_runs += post_r
            post_attempts += post_a
        attempts += int(summary.get("attempts") or 0)
        effects += int(summary.get("effects") or 0)
        triggered += int(summary.get("runs_triggered") or 0)
        seen += int(summary.get("runs_seen") or 0)
        correctness = summary.get("correctness") or {}
        failed += int(correctness.get("failed_attempts") or 0)
        if correctness.get("failures_expected_by_design"):
            expected += 1
        for state, count in run_states.items():
            states[state] = states.get(state, 0) + int(count or 0)
    return {"recorded": recorded, "repeats": repeats, "attempts": attempts,
            "effects": effects, "failed_attempts": failed, "expected_by_design": expected,
            "runs_triggered": triggered, "runs_seen": seen, "run_states": states,
            "pre_window_runs": pre_window, "pre_window_recorded": pre_window_recorded,
            "post_window_runs": post_runs, "post_window_attempts": post_attempts,
            "post_window_recorded": post_recorded}


# cron window drain (RSI-034): the record the driver writes into a cron
# repeat's window.json when the window closes (ADR-041)
DRAIN_FIELDS = ("drained", "waited_ms", "still_pending")


def cell_drain(root: Path, rows: list[dict], profile: str, workload: str,
               engine: str) -> dict:
    """The cron window drain outcome a cell's repeats recorded (RSI-034).

    ``driver.py`` closes a cron window by draining the runs still in flight and
    writes what happened into the repeat's ``window.json`` ``drain``
    (``drained``, ``waited_ms``, ``still_pending``); only a cron window records
    one.  A repeat whose ``window.json`` has no ``drain`` is left out of the
    counts and counted in ``recorded`` only, so a partial record says how many
    repeats it covers and a cell with none reads ``recorded`` 0 — never a
    default and never zeros passed off as a drain.
    """
    record = {"profile": profile, "workload": workload, "engine": engine,
              "repeats": 0, "recorded": 0, "drained": 0, "still_pending": 0,
              "waited_ms": []}
    for row in rows:
        if (row["profile"], row["workload"], row["engine"]) != (profile, workload, engine):
            continue
        record["repeats"] += 1
        window = root / Path(row["path"]).parent / "window.json"
        try:
            data = json.loads(window.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        drain = data.get("drain")
        if not isinstance(drain, dict) or not all(k in drain for k in DRAIN_FIELDS):
            continue
        record["recorded"] += 1
        record["drained"] += int(bool(drain.get("drained")))
        record["still_pending"] += int(drain.get("still_pending") or 0)
        if drain.get("waited_ms") is not None:
            record["waited_ms"].append(float(drain["waited_ms"]))
    return record


def repeat_minimum(cells: list[dict]) -> dict:
    """Each cell's scored repeat count against the protocol's repeat minimum (RSI-038).

    ``BENCHMARK_PROTOCOL.md`` "Run sequence" step 3 (and ``benchmarks/PLAN.md``
    Procedure step 3) asks for at least 5 independent repeats per
    scenario/config, 10 preferred.  The count is the repeats the cell was
    scored on (never an assumed default); a cell below the minimum is named
    with its count, and no gate verdict is derived from this record.
    """
    below = []
    at_minimum = 0
    at_preferred = 0
    for c in cells:
        n = int(c.get("repeats") or 0)
        if n < PROTOCOL_MIN_REPEATS:
            below.append({"profile": c["profile"], "workload": c["workload"],
                          "engine": c["engine"], "repeats": n})
        elif n < PROTOCOL_PREFERRED_REPEATS:
            at_minimum += 1
        else:
            at_preferred += 1
    return {"minimum": PROTOCOL_MIN_REPEATS, "preferred": PROTOCOL_PREFERRED_REPEATS,
            "cells": len(cells), "below": below, "at_minimum": at_minimum,
            "at_preferred": at_preferred}


# unsupported cases: the na.txt note run_suite.sh leaves where the driver
# refused a cell as not supported (RSI-030)
UNSUPPORTED_FILE = "na.txt"


def unsupported_cases(root: Path) -> list[dict]:
    """Every recorded N/A note under the round's measured tree (RSI-030).

    ``run_suite.sh`` writes ``na.txt`` beside a repeat directory and skips that
    cell when the driver refuses it as not supported (the 2026-12-21 round
    records two kind ``rustflow-k8s`` cells this way).  ``BENCHMARK_PROTOCOL.md``
    publication template bullet 3 asks for the unsupported cases, so each
    non-empty note is read as recorded; an empty file is not a record and a
    round with none yields an empty list (the summary prints ``none recorded``).
    """
    found = []
    for path in sorted(root.rglob(UNSUPPORTED_FILE)):
        rel = path.relative_to(root).parts
        if len(rel) != 7:
            continue
        profile, raw, measured, workload, engine, rep, _name = rel
        m = criterion3_gate.REPEAT_RE.match(rep)
        if raw != "raw" or not criterion3_gate.MEASURED_RE.match(measured) or m is None:
            continue
        try:
            note = path.read_text(encoding="utf-8").strip()
        except OSError:
            continue
        if not note:
            continue
        found.append({"profile": profile, "workload": workload, "engine": engine,
                      "repeat": int(m.group(1)), "path": path.relative_to(root).as_posix(),
                      "note": " ".join(note.split())})
    found.sort(key=lambda r: (r["profile"], r["workload"], r["engine"], r["repeat"]))
    return found


OVERLAY_MANIFEST = "overlay.json"
# the manifest fields a publication summary prints, and the overlay records
MANIFEST_KEEP = ("collected_utc", "host", "tools", "repo", "images", "airflow_chart_version",
                 "durability")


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
    out = {k: raw.get(k) for k in MANIFEST_KEEP if k in raw}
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


def cell_workload(root: Path, profile: str, workload: str, engine: str) -> dict:
    """What the cell actually measured, from its recorded window files (RSI-032).

    Reads the cell's ``window.json`` repeats and ``summary.json`` through the
    same ``rerun_plan`` derivation a re-run command uses: the arrival ``kind``,
    the ``pipelines``, the window ``minutes`` and arrival ``rate`` where the
    window was timed, and the ``runs`` per pipeline where it was run-counted.
    A cell whose record cannot describe it (no ``window.json``, repeats
    disagreeing, an unrecorded run count) carries ``recorded`` False and the
    reason, never a guessed scope and never zeros.
    """
    selector = f"{profile}/raw/measured/{workload}/{engine}"
    record = {"profile": profile, "workload": workload, "engine": engine,
              "recorded": False, "kind": None, "pipelines": None,
              "minutes": None, "rate": None, "runs": None, "error": None}
    try:
        entry = rerun_plan.plan(root, [selector])[0]
    except rerun_plan.PlanError as exc:
        record["error"] = str(exc)
        return record
    kinds = set()
    for row in rerun_plan.select(root, [selector]):
        window = root / Path(row["path"]).parent / "window.json"
        data = json.loads(window.read_text(encoding="utf-8"))
        if data.get("kind"):
            kinds.add(str(data["kind"]))
    for key in ("pipelines", "minutes", "rate", "runs"):
        record[key] = entry.get(key)
    record["kind"] = ", ".join(sorted(kinds)) if kinds else None
    record["recorded"] = True
    return record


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
            "workload_scope": cell_workload(root, key[0], key[1], key[2]),
            "effects": cell_effects(summaries, len(items)),
            "drain": cell_drain(root, rows, key[0], key[1], key[2]),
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
    pairs = sorted({(c["profile"], c["engine"]) for c in cells})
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
        "cold_warm": b02_records(root, pairs),
        "idle": b01_records(root, pairs),
        "unsupported": unsupported_cases(root),
        "caveats": list(caveats or []),
        "reviewer": reviewer or None,
        "reproduction": reproduction,
        "unmeasured": unmeasured,
        "unmeasured_resources": unmeasured_resources,
        "repeat_minimum": repeat_minimum(cells),
    }


def _fmt(value: float) -> str:
    return f"{value:.2f}"


def _sha(value) -> str:
    return str(value or "").split()[0] if value else "not recorded"


def _one_line(value) -> str:
    """A manifest value on one line (``kubectl --version`` prints two)."""
    return " ".join(str(value or "").split())


HOST_LIMIT_FIELDS = (("cpu_governor", "power governor"), ("cgroup", "cgroup"),
                     ("fs_of_tmp", "tmp fs"))


def _limit_text(value) -> str:
    """A recorded host-limit value on one line; a ``df -T`` record keeps its data row."""
    rows = [ln.strip() for ln in str(value or "").splitlines() if ln.strip()]
    if len(rows) > 1 and rows[0].lower().startswith("filesystem"):
        rows = rows[1:]
    return " ".join(" ".join(rows).split())


def host_limits(record: dict) -> dict:
    """The manifest's recorded storage, cgroup and power-setting facts (RSI-035).

    Reads ``host.cpu_governor``, ``host.cgroup`` and ``host.fs_of_tmp`` as
    ``env_manifest.sh`` records them; a field the manifest did not record is
    absent from the dict, never invented.
    """
    host = (record or {}).get("host") or {}
    out = {}
    for key, _label in HOST_LIMIT_FIELDS:
        text = _limit_text(host.get(key))
        if text:
            out[key] = text
    return out


def _host_limits_line(record: dict) -> str | None:
    """One manifest's recorded host limits, or None when it recorded none."""
    limits = host_limits(record)
    if not limits:
        return None
    return "- host limits: " + "; ".join(
        f"{label} {limits[key]}" for key, label in HOST_LIMIT_FIELDS if key in limits)


DURABILITY_FIELDS = (("rustflow_store", "RustFlow state"), ("rustflow_auth", "RustFlow auth"),
                     ("airflow_metadata_db", "Airflow metadata DB"),
                     ("airflow_auth", "Airflow auth"))


def durability(record: dict) -> dict:
    """The manifest's recorded durability and auth facts (RSI-037).

    Reads the ``durability`` block ``env_manifest.sh`` writes
    (``rustflow_store``, ``rustflow_auth``, ``airflow_metadata_db``,
    ``airflow_auth``); a field the manifest did not record is absent from the
    dict, never invented, and a manifest without the block returns ``{}``.
    """
    block = (record or {}).get("durability")
    if not isinstance(block, dict):
        return {}
    out = {}
    for key, _label in DURABILITY_FIELDS:
        text = _one_line(block.get(key))
        if text:
            out[key] = text
    return out


def _durability_line(record: dict) -> str | None:
    """One manifest's recorded durability and auth facts, or None when it recorded none."""
    facts = durability(record)
    if not facts:
        return None
    return "- durability: " + "; ".join(
        f"{label} {facts[key]}" for key, label in DURABILITY_FIELDS if key in facts)


def _manifest_lines(record: dict) -> list[str]:
    """One manifest's recorded facts (repo, host, host limits, tools, images, chart, durability)."""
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
    limits = _host_limits_line(record)
    if limits:
        lines.append(limits)
    tools = record.get("tools") or {}
    if tools:
        lines.append("- tools: " + ", ".join(f"{k} {_one_line(v)}" for k, v in sorted(tools.items())))
    images = record.get("images") or {}
    if images:
        lines.append("- images: " + ", ".join(f"{k} {_one_line(v)}" for k, v in sorted(images.items())))
    if record.get("airflow_chart_version"):
        lines.append(f"- airflow chart: {record['airflow_chart_version']}")
    facts = _durability_line(record)
    if facts:
        lines.append(facts)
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


def _dist_text(label: str, dist: dict | None) -> str | None:
    """A recorded B02 distribution as ``<label> p50 X [min-max] ms (n N)``."""
    if not dist or dist.get("min") is None or dist.get("max") is None:
        return None
    return (f"{label} p50 {_fmt(float(dist['p50']))} "
            f"[{_fmt(float(dist['min']))}-{_fmt(float(dist['max']))}] ms (n {dist.get('n')})")


def _cold_warm_line(entry: dict) -> str:
    """One profile/engine pair's recorded cold and warm starts (RSI-029)."""
    name = f"{entry['profile']}/{entry['engine']}"
    if not entry.get("recorded"):
        return f"- {name}: not recorded"
    cold = entry.get("cold") or {}
    warm = entry.get("warm") or {}
    cold_bits = []
    if cold.get("ok") is not None:
        cold_bits.append(f"{cold['ok']}/{cold.get('rows', 0)} ok")
    elapsed = _dist_text("elapsed", cold.get("elapsed_ms"))
    if elapsed:
        cold_bits.append(elapsed)
    warm_bits = []
    if warm.get("ok") is not None:
        warm_bits.append(f"{warm['ok']}/{warm.get('rows', 0)} ok")
    if warm.get("rows"):
        warm_bits.append(f"state retained {warm.get('state_same', 0)}/{warm['rows']}")
    for label, field in (("elapsed", "elapsed_ms"), ("stop", "stop_ms"),
                         ("start-to-ready", "start_to_ready_ms")):
        text = _dist_text(label, warm.get(field))
        if text:
            warm_bits.append(text)
    parts = ["cold" + (" " + ", ".join(cold_bits) if cold_bits else ""),
             "warm" + (" " + ", ".join(warm_bits) if warm_bits else "")]
    if entry.get("pass") is not None:
        parts.append("correctness " + ("pass" if entry["pass"] else "FAIL"))
    return f"- {name}: " + "; ".join(parts)


def _cold_warm_lines(entries: list[dict] | None) -> list[str]:
    """The protocol template's cold vs warm start evidence, as recorded (RSI-029)."""
    lines = ["## Cold and warm start (B02)"]
    entries = entries or []
    if not any(e.get("recorded") for e in entries):
        lines.append("- not recorded in this round — no <profile>/raw/B02/<engine>/summary.json "
                     "(BENCHMARK_PROTOCOL.md publication template: cold vs warm)")
        return lines
    lines.append("- B02 start-to-ready: cold starts from a clean state, warm restarts the same "
                 "deployment; p50 [min-max] across starts, n starts, from each engine's "
                 "<profile>/raw/B02/<engine>/summary.json")
    for entry in entries:
        lines.append(_cold_warm_line(entry))
    return lines


def _mib_text(label: str, dist: dict | None) -> str | None:
    """A recorded B01 memory distribution as ``<label> p50 X [min-max] MiB (n N)``."""
    if not dist or dist.get("p50") is None or dist.get("min") is None or dist.get("max") is None:
        return None
    return (f"{label} p50 {_fmt(float(dist['p50']))} "
            f"[{_fmt(float(dist['min']))}-{_fmt(float(dist['max']))}] MiB (n {dist.get('n')})")


def _idle_line(entry: dict) -> str:
    """One profile/engine pair's recorded B01 idle baseline (RSI-031)."""
    name = f"{entry['profile']}/{entry['engine']}"
    if not entry.get("recorded"):
        return f"- {name}: not recorded"
    bits = []
    idle = []
    if entry.get("idle_seconds") is not None:
        span = f"idle {_fmt(float(entry['idle_seconds']))} s"
        if entry.get("interval_s") is not None:
            span += f" at {_fmt(float(entry['interval_s']))} s intervals"
        if entry.get("samples") is not None:
            span += f" ({entry['samples']} samples)"
        idle.append(span)
    memory = [text for text in (_mib_text(label, entry.get(field))
                                for label, field in (("core RSS", "core_rss_mib"),
                                                     ("total mem", "total_mem_mib")))
              if text]
    start = [f"{label} {_fmt(float(entry[field]))} ms"
             for label, field in (("startup", "startup_ms"), ("start-to-ready", "startup_ready_ms"))
             if entry.get(field) is not None]
    bits += [", ".join(group) for group in (idle, memory, start) if group]
    health = entry.get("health") or {}
    if health.get("checked") is not None:
        bits.append(f"health {health.get('ok')}/{health['checked']} ok")
    comps = entry.get("components") or {}
    if comps:
        bits.append("components " + ", ".join(
            f"{key} {_fmt(float(value))}" if isinstance(value, (int, float)) else f"{key} {value}"
            for key, value in comps.items()))
    if entry.get("pass") is not None:
        bits.append("correctness " + ("pass" if entry["pass"] else "FAIL"))
    return f"- {name}: " + "; ".join(bits)


def _idle_lines(entries: list[dict] | None) -> list[str]:
    """The protocol template's idle core-vs-total memory evidence, as recorded (RSI-031)."""
    lines = ["## Idle baseline (B01)"]
    entries = entries or []
    if not any(e.get("recorded") for e in entries):
        lines.append("- not recorded in this round — no <profile>/raw/B01/<engine>/summary.json "
                     "(BENCHMARK_PROTOCOL.md publication template: core vs total memory)")
        return lines
    lines.append("- B01 idle baseline: idle sampled per profile and engine; core RSS and total "
                 "memory p50 [min-max] across samples, startup and start-to-ready ms, health "
                 "checks ok/checked and last components, from each engine's "
                 "<profile>/raw/B01/<engine>/summary.json")
    for entry in entries:
        lines.append(_idle_line(entry))
    return lines


def _failed_text(record: dict) -> str:
    """A cell's failed attempts, with the recorded expected-by-design flag (RSI-033)."""
    text = str(record["failed_attempts"])
    expected, recorded = record.get("expected_by_design") or 0, record.get("recorded") or 0
    if record["failed_attempts"] and expected:
        if expected == recorded:
            return text + " (expected by design)"
        return text + f" (expected by design in {expected} of {recorded} repeats)"
    return text


def _effects_line(cell: dict) -> str:
    """One cell's recorded task runtime effects (RSI-033)."""
    name = f"{cell['profile']}/{cell['workload']}/{cell['engine']}"
    record = cell.get("effects") or {}
    if not record.get("recorded"):
        return (f"  - {name}: not recorded — no repeat recorded attempts, effects, "
                "runs or run states in its summary.json")
    states = ", ".join(f"{s} {record['run_states'][s]}" for s in sorted(record["run_states"]))
    text = (f"  - {name}: attempts {record['attempts']}, effects {record['effects']}, "
            f"failed attempts {_failed_text(record)}; runs triggered "
            f"{record['runs_triggered']}, seen {record['runs_seen']}; run states "
            f"{states or 'none'}")
    if record["recorded"] < (record.get("repeats") or 0):
        text += f" (recorded in {record['recorded']} of {record['repeats']} repeats)"
    return text


def _effects_lines(cells: list[dict]) -> list[str]:
    """Every cell's recorded task runtime effects, under Correctness (RSI-033)."""
    lines = ["- task runtime effects per cell (summed over the cell's repeats, from each "
             "repeat's summary.json: attempts, effects, failed attempts, the runs the driver "
             "triggered and saw, and the run states):"]
    lines += [_effects_line(c) for c in cells]
    return lines


def _window_scope_lines(cells: list[dict]) -> list[str]:
    """The runs a cell's repeat booked outside its window (RSI-036).

    ``summarize.py`` records ``pre_window_runs`` for every repeat (cron
    catch-up runs booked before the window opened: counted for correctness,
    excluded from latency) and, since RSI-012, ``post_window_runs`` /
    ``post_window_attempts`` for runs created after the window closed.  They
    explain why a cell's ``attempts`` exceed its ``runs_seen``, so the cells
    that recorded a pre-window run are named with the others counted as zero;
    the post-window line appears only where a repeat recorded a nonzero count.
    """
    pre_hits: list[str] = []
    pre_zero = 0
    post_hits: list[str] = []
    for cell in cells:
        record = cell.get("effects") or {}
        name = f"{cell['profile']}/{cell['workload']}/{cell['engine']}"
        repeats = record.get("repeats") or 0
        n = record.get("pre_window_recorded") or 0
        if n:
            total = record.get("pre_window_runs") or 0
            if total:
                per = total / n
                per_text = f"{per:.0f}" if float(per).is_integer() else f"{per:.1f}"
                pre_hits.append(f"{name} {total} ({per_text} per repeat, recorded in {n} of "
                                f"{repeats} repeats)")
            else:
                pre_zero += 1
        m = record.get("post_window_recorded") or 0
        if m and (record.get("post_window_runs") or record.get("post_window_attempts")):
            post_hits.append(f"{name} {record.get('post_window_runs') or 0} run(s), "
                             f"{record.get('post_window_attempts') or 0} attempt(s) "
                             f"(recorded in {m} of {repeats} repeats)")
    lines: list[str] = []
    if pre_hits:
        tail = f"; 0 in the other {pre_zero} recorded cell(s)" if pre_zero else ""
        lines.append("- pre-window catch-up runs (each repeat's summary.json `pre_window_runs`; "
                     "booked by the engine before the window opened — counted for correctness, "
                     "excluded from latency): " + ", ".join(pre_hits) + tail)
    if post_hits:
        lines.append("- post-window runs excluded from latency (each repeat's summary.json "
                     "`post_window_runs`/`post_window_attempts`, kept by summarize.py "
                     "post_window when a drain-first close leaves runs created after the "
                     "window): " + ", ".join(post_hits))
    return lines


def _drain_line(record: dict) -> str:
    """One cell's recorded cron window drain outcome (RSI-034)."""
    name = f"{record['profile']}/{record['workload']}/{record['engine']}"
    bits = [f"{record['drained']}/{record['recorded']} repeats drained"]
    waits = record.get("waited_ms") or []
    if waits:
        bits.append(f"waited ms p50 {_fmt(statistics.median(waits))} "
                    f"[{_fmt(min(waits))}-{_fmt(max(waits))}]")
    bits.append(f"still pending {record['still_pending']}")
    text = f"  - {name}: " + "; ".join(bits)
    if record["recorded"] < (record.get("repeats") or 0):
        text += f" (recorded in {record['recorded']} of {record['repeats']} repeats)"
    return text


def _drain_lines(cells: list[dict] | None) -> list[str]:
    """Every cell's recorded cron window drain, under Correctness (RSI-034)."""
    recorded = [c for c in (cells or []) if (c.get("drain") or {}).get("recorded")]
    if not recorded:
        return ["- cron window drain: not recorded in this round — no repeat's window.json "
                "records a drain (cron windows only, ADR-041)"]
    lines = ["- cron window drain per cell (from each repeat's window.json drain: repeats "
             "drained, waited ms p50 [min-max] across repeats, runs still pending):"]
    lines += [_drain_line(c["drain"]) for c in recorded]
    return lines


def _unsupported_lines(entries: list[dict] | None) -> list[str]:
    """The protocol template's unsupported cases, as recorded (RSI-030)."""
    entries = entries or []
    if not entries:
        return ["- unsupported cases (N/A): none recorded"]
    lines = [f"- unsupported cases (N/A): {len(entries)} recorded — a cell the driver "
             "refused as not supported, never a measured cell"]
    for e in entries:
        lines.append(f"  - {e['profile']}/{e['workload']}/{e['engine']}/"
                     f"repeat-{e['repeat']:02d}: {e['note']}")
    return lines


def _num_text(value) -> str:
    """2.0 -> "2", 1.5 -> "1.5": the recorded JSON value as written (RSI-032)."""
    number = float(value)
    return str(int(number)) if number.is_integer() else str(number)


def _workload_line(record: dict | None) -> str:
    """One cell's recorded measurement scope (RSI-032)."""
    record = record or {}
    if not record.get("recorded"):
        reason = record.get("error") or "no recorded window.json/summary.json"
        return f"- workload: not recorded — {reason}"
    parts = []
    if record.get("kind"):
        parts.append(str(record["kind"]))
    pipes = [str(p) for p in (record.get("pipelines") or [])]
    if len(pipes) <= MAX_LISTED_PIPELINES:
        parts.append("pipelines " + (", ".join(pipes) if pipes else "none"))
    else:
        parts.append(f"pipelines {len(pipes)} ({pipes[0]} … {pipes[-1]})")
    if record.get("minutes") is not None:
        parts.append(f"window {_num_text(record['minutes'])} min")
    if record.get("rate") is not None:
        parts.append(f"rate {_num_text(record['rate'])}/min")
    if record.get("runs") is not None:
        number = int(record["runs"])
        parts.append(f"{number} run{'s' if number != 1 else ''} per pipeline")
    return "- workload: " + "; ".join(parts)


def _repeat_min_lines(record: dict | None) -> list[str]:
    """Each cell's repeat count against the protocol's repeat minimum (RSI-038)."""
    lines = ["## Repeat counts vs the protocol minimum",
             f"Protocol (BENCHMARK_PROTOCOL.md \"Run sequence\" step 3; PLAN.md Procedure step 3): "
             f"at least {PROTOCOL_MIN_REPEATS} independent repeats per scenario/config, "
             f"{PROTOCOL_PREFERRED_REPEATS} preferred."]
    if not record:
        lines.append("- repeats vs the protocol minimum: not recorded")
        return lines
    lines.append(f"- {len(record['below'])} of {record['cells']} cell(s) below the minimum of "
                 f"{record['minimum']}; {record['at_minimum']} at {record['minimum']}-"
                 f"{record['preferred'] - 1}; {record['at_preferred']} at "
                 f"{record['preferred']} or more")
    if not record["below"]:
        lines.append(f"- every one of {record['cells']} cell(s) meets the protocol minimum of "
                     f"{record['minimum']} repeat(s)")
    for b in record["below"]:
        one = "repeat" if b["repeats"] == 1 else "repeats"
        lines.append(f"- {b['profile']}/{b['workload']}/{b['engine']}: {b['repeats']} {one} "
                     f"— below the protocol minimum {record['minimum']} "
                     f"(preferred {record['preferred']})")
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
    lines += _repeat_min_lines(result.get("repeat_minimum"))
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
        lines.append(_workload_line(c.get("workload_scope")))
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
    lines += _effects_lines(result["cells"])
    lines += _window_scope_lines(result["cells"])
    lines += _drain_lines(result["cells"])
    lines += _unsupported_lines(result.get("unsupported"))
    lines.append("")
    lines += _cold_warm_lines(result.get("cold_warm"))
    lines.append("")
    lines += _idle_lines(result.get("idle"))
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
