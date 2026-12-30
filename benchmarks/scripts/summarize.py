#!/usr/bin/env python3
"""Turn one measured window into metrics, a correctness verdict and a CSV row.

  summarize.py --results RESULTS_DIR --sink SINK_DIR \
      --engine-version 3.1.7 --commit SHA --profile single-host-local [--samples samples.csv]

Reads RESULTS_DIR/{window.json, runs.jsonl, attempts.csv} and SINK/effects.jsonl.
Writes RESULTS_DIR/summary.json and appends one line in the
BENCHMARK_PROTOCOL data schema to RESULTS_DIR/../results.csv.

Metrics (all from raw samples; n is reported with every percentile):

  first_task_ms     run due -> first attempt start of the run's root tasks
  first_user_ms     run due -> payload user code start of the first task
                    (engine-neutral: the payload's own clock)
  dispatch_ms       task ready -> attempt start (engine fields, see collect.py)
  handoff_ms        latest upstream attempt end -> downstream attempt start
  handoff_user_ms   latest upstream payload end -> downstream payload start
  overhead_ms       run elapsed - sum of payload durations on the longest path
  retry_gap_ms      failed attempt end -> next attempt start (w3)
  timeout_ms        attempt start -> attempt end for timed-out attempts (w3)

A cron window measures the runs due at or before it closed: runs the unpaused
cron schedule creates while a drain-first Airflow close drains (ADR-041) are
exported by collect.py inside its margin but counted only as
`post_window_runs` / `post_window_attempts`, never in correctness or a metric.

Unknown values are null, never 0.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import sys
from collections import defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "payload"))

import bench_spec  # noqa: E402

OK_STATES = {"succeeded", "success"}
# Attempts that really failed.  In-flight, queued and up_for_retry states are not
# failures: a window collected while a chain is still running is a window that was
# not waited for (bug 5), not a failed repeat.
FAIL_STATES = {"failed", "upstream_failed"}


def failed_attempt_count(attempts: list[dict]) -> int:
    return sum(1 for x in attempts if x.get("state") in FAIL_STATES)


def before_window(due_ms, window_start_ms) -> bool:
    """A cron run due before the window opened is a catch-up, not a measurement (bug 4)."""
    return due_ms is not None and window_start_ms is not None and due_ms < window_start_ms


def post_window(x: dict, win: dict) -> bool:
    """A cron window measures the runs due at or before it closed (ADR-041, RSI-012).

    A drain-first Airflow close keeps the DAGs unpaused while the in-flight runs
    drain, so the cron schedule keeps creating DagRuns after ``end_ms`` and the
    pause then freezes them ``running``; collect.py exports them inside its
    +-330 s margin.  They are not runs of this window: their state, unstarted
    tasks and latency samples must not reach the correctness gate or a metric."""
    return (win.get("kind") == "cron" and win.get("end_ms") is not None
            and x["run_due_ms"] is not None and x["run_due_ms"] > win["end_ms"])


SCHEMA = ["run_id", "engine", "version", "commit", "profile", "workload", "repeat",
          "concurrency", "started_at", "elapsed_ms", "core_idle_mib", "total_idle_mib",
          "total_peak_mib", "cpu_seconds", "tasks_completed", "runs_completed",
          "p50_queue_ms", "p95_queue_ms", "p99_queue_ms", "recovery_ms", "correctness_pass",
          "failed_tasks", "duplicate_effects", "lost_runs", "measurement_status",
          "raw_log_path"]


def pct(values: list[float], p: float) -> float | None:
    """Nearest-rank percentile; None for an empty list."""
    if not values:
        return None
    s = sorted(values)
    k = max(1, math.ceil(p / 100 * len(s)))
    return s[k - 1]


def dist(values: list[float]) -> dict:
    return {"n": len(values), "p50": pct(values, 50), "p95": pct(values, 95),
            "p99": pct(values, 99), "min": min(values) if values else None,
            "max": max(values) if values else None}


def num(x: str) -> int | None:
    return int(float(x)) if x not in ("", None) else None


def load_effects(sink: Path, pipelines: set[str]) -> list[dict]:
    path = sink / "effects.jsonl"
    if not path.exists():
        return []
    out = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                e = json.loads(line)
                if e["pipeline"] in pipelines:
                    out.append(e)
    return out


def match_effects(attempts: list[dict], effects: list[dict]) -> None:
    """Attach each successful attempt's payload record (user_start/end in ms)."""
    pool = defaultdict(list)
    for e in effects:
        pool[(e["pipeline"], e["task_id"], e["item"])].append(e)
    for a in attempts:
        if a["state"] not in OK_STATES or a["start_ms"] is None or a["end_ms"] is None:
            continue
        item = f"{int(a['map_index']):03d}" if a["map_index"] not in ("", None) else None
        cands = pool.get((a["pipeline"], a["task_id"], item), [])
        best = None
        for e in cands:
            us = e["user_start_ns"] / 1e6
            if a["start_ms"] - 2000 <= us <= a["end_ms"] + 2000:
                if best is None or abs(us - a["start_ms"]) < abs(best["user_start_ns"] / 1e6 - a["start_ms"]):
                    best = e
        if best is not None:
            cands.remove(best)
            a["user_start_ms"] = best["user_start_ns"] / 1e6
            a["user_end_ms"] = best["user_end_ns"] / 1e6
            a["result_hash"] = best["result_hash"]


def longest_path_seconds(p: bench_spec.PipelineDef) -> float:
    memo: dict[str, float] = {}
    by_id = {t.task_id: t for t in p.tasks}

    def f(tid: str) -> float:
        if tid not in memo:
            t = by_id[tid]
            memo[tid] = t.duration_s + max((f(d) for d in t.depends_on), default=0.0)
        return memo[tid]

    return max(f(t.task_id) for t in p.tasks)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--results", required=True)
    ap.add_argument("--sink", required=True)
    ap.add_argument("--engine-version", default="")
    ap.add_argument("--commit", default="")
    ap.add_argument("--profile", default="")
    ap.add_argument("--samples", help="resource samples CSV from sample_resources.py")
    ap.add_argument("--spec")
    ap.add_argument("--status", default="measured",
                    help="measurement_status for the CSV row (e.g. smoke, measured)")
    a = ap.parse_args(argv)

    res = Path(a.results)
    win = json.loads((res / "window.json").read_text())
    spec = bench_spec.load_spec(a.spec)
    pdefs = {p.name: p for p in bench_spec.pipelines(spec, only=[win["workload"]])}
    runs_triggered = [json.loads(x) for x in (res / "runs.jsonl").read_text().splitlines() if x]

    attempts: list[dict] = []
    with open(res / "attempts.csv", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            for k in ("run_due_ms", "run_created_ms", "run_start_ms", "run_end_ms", "ready_ms",
                      "queued_ms", "start_ms", "end_ms", "attempt"):
                r[k] = num(r[k])
            attempts.append(r)
    effects = load_effects(Path(a.sink), set(win["pipelines"]))
    # Every exported attempt consumes its own effect first (a post-window run that
    # finished a task before the pause wrote one), then the window's runs are kept.
    match_effects(attempts, effects)
    post_window_rows = [x for x in attempts if post_window(x, win)]
    attempts = [x for x in attempts if not post_window(x, win)]

    # Key by (pipeline, run_id): Airflow names scheduled runs by their logical date
    # (scheduled__<ts>), so DAGs firing on the same tick share a run_id.
    by_run: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for x in attempts:
        by_run[(x["pipeline"], x["run_id"])].append(x)

    first_task, first_user, dispatch, handoff, handoff_user = [], [], [], [], []
    overhead, retry_gap, timeout_obs = [], [], []
    run_states: dict[tuple[str, str], str] = {}
    pre_window = 0
    for key, xs in by_run.items():
        pdef = pdefs.get(xs[0]["pipeline"])
        if pdef is None:
            continue
        run_states[key] = xs[0]["run_state"]
        roots = {t.task_id for t in pdef.tasks if not t.depends_on}
        due = xs[0]["run_due_ms"]
        if win["kind"] == "cron" and before_window(due, win["start_ms"]):
            # Catch-up run booked before the window opened: counted for correctness,
            # left out of latency (its clock starts before the window, bug 4).
            pre_window += 1
            continue
        firsts = [x for x in xs if x["task_id"] in roots and x["attempt"] == 1 and x["start_ms"]]
        if due is not None and firsts:
            first_task.append(min(x["start_ms"] for x in firsts) - due)
            us = [x["user_start_ms"] for x in firsts if "user_start_ms" in x]
            if us:
                first_user.append(min(us) - due)
        for x in xs:
            if x["ready_ms"] is not None and x["start_ms"] is not None:
                dispatch.append(x["start_ms"] - x["ready_ms"])
        ok = {}
        for x in xs:
            if x["state"] in OK_STATES:
                ok.setdefault(x["task_id"], []).append(x)
        for t in pdef.tasks:
            if not t.depends_on or t.task_id not in ok:
                continue
            ups = [u for d in t.depends_on for u in ok.get(d, [])]
            if not ups or len({u["task_id"] for u in ups}) < len(t.depends_on):
                continue
            down = min(ok[t.task_id], key=lambda x: x["start_ms"] or 0)
            up_end = max(u["end_ms"] for u in ups if u["end_ms"] is not None)
            if down["start_ms"] is not None:
                handoff.append(down["start_ms"] - up_end)
            if "user_start_ms" in down and all("user_end_ms" in u for u in ups):
                handoff_user.append(down["user_start_ms"] - max(u["user_end_ms"] for u in ups))
        run_end = xs[0]["run_end_ms"]
        if due is not None and run_end is not None and xs[0]["run_state"] in OK_STATES:
            overhead.append(run_end - due - longest_path_seconds(pdef) * 1000)
        per_task = defaultdict(list)
        for x in xs:
            per_task[x["task_id"]].append(x)
        with_timeout = {t.task_id for t in pdef.tasks if t.timeout_s}
        for tid, tries in per_task.items():
            tries.sort(key=lambda x: x["attempt"])
            for prev, nxt in zip(tries, tries[1:]):
                if prev["end_ms"] is not None and nxt["start_ms"] is not None:
                    retry_gap.append(nxt["start_ms"] - prev["end_ms"])
            if tid in with_timeout:
                for x in tries:
                    if (x["state"] not in OK_STATES and x["start_ms"] is not None
                            and x["end_ms"] is not None):
                        timeout_obs.append(x["end_ms"] - x["start_ms"])

    # Correctness: every effect has the expected hash; no task ran its payload
    # to completion more often than successful attempts say.
    bad_hash = [e for e in effects if e["result_hash"] != bench_spec.result_hash(
        e["pipeline"], e["task_id"], e["item"], spec["seed"])]
    # tasks that only emit an item list (emits_items) run no
    # payload and write no effect; exclude them from the payload accounting.
    producer = {(p.name, t.task_id) for p in pdefs.values() for t in p.tasks
                if t.emits_items is not None}
    ok_attempts = sum(1 for x in attempts if x["state"] in OK_STATES
                      and (x["pipeline"], x["task_id"]) not in producer)
    unmatched_ok = sum(1 for x in attempts if x["state"] in OK_STATES
                       and "user_start_ms" not in x
                       and (x["pipeline"], x["task_id"]) not in producer)
    post_window_effects = sum(1 for x in post_window_rows if "user_start_ms" in x
                              and (x["pipeline"], x["task_id"]) not in producer)
    duplicate_effects = max(0, len(effects) - ok_attempts - post_window_effects)
    lost = [r for r in runs_triggered if r.get("final_state") is None and r.get("timed_out_waiting")]
    known_runs = {x["run_id"] for x in attempts}
    if win["kind"] != "cron":
        missing = [r for r in runs_triggered if r["engine_run_id"] not in known_runs]
    else:
        missing = []
    expected_fail = win["workload"] in ("w3_retry_timeout", "w6_notify_branches")
    failed_tasks = failed_attempt_count(attempts)
    # Task instances exported with an empty start_ms had not started when the
    # window was collected (collect.py keeps them, with their queued/scheduled
    # state, so a stalled or non-drained window does not read as all-success).
    tasks_not_started = sum(1 for x in attempts if x["start_ms"] is None)
    correctness = (not bad_hash and unmatched_ok == 0 and duplicate_effects == 0 and not lost
                   and not missing
                   and (expected_fail or all(s in OK_STATES for s in run_states.values())))

    samples = None
    if a.samples and Path(a.samples).exists():
        samples = summarize_samples(Path(a.samples))

    summary = {
        "window": win,
        "runs_triggered": len(runs_triggered),
        "runs_seen": len(run_states),
        "pre_window_runs": pre_window,
        "post_window_runs": len({(x["pipeline"], x["run_id"]) for x in post_window_rows}),
        "post_window_attempts": len(post_window_rows),
        "run_states": {s: list(run_states.values()).count(s) for s in set(run_states.values())},
        "attempts": len(attempts),
        "effects": len(effects),
        "metrics_ms": {
            "first_task_ms": dist(first_task), "first_user_ms": dist(first_user),
            "dispatch_ms": dist(dispatch), "handoff_ms": dist(handoff),
            "handoff_user_ms": dist(handoff_user), "overhead_ms": dist(overhead),
            "retry_gap_ms": dist(retry_gap), "timeout_ms": dist(timeout_obs),
        },
        "correctness": {"pass": correctness, "bad_hash": len(bad_hash),
                        "successful_attempts_without_effect": unmatched_ok,
                        "duplicate_effects": duplicate_effects,
                        "runs_not_finished": len(lost), "runs_missing_in_engine": len(missing),
                        "failed_attempts": failed_tasks,
                        "tasks_not_started": tasks_not_started,
                        "failures_expected_by_design": expected_fail},
        "resources": samples,
    }
    (res / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")

    dur_ms = win["end_ms"] - win["start_ms"]
    row = {
        "run_id": res.name, "engine": win["engine"], "version": a.engine_version,
        "commit": a.commit, "profile": a.profile, "workload": win["workload"],
        "repeat": win.get("repeat", 0),
        "concurrency": ";".join(str(pdefs[p].concurrency) for p in win["pipelines"]
                                if pdefs[p].concurrency) or None,
        "started_at": win["start_ms"], "elapsed_ms": dur_ms,
        "core_idle_mib": None, "total_idle_mib": None,
        "total_peak_mib": samples["total_peak_mib"] if samples else None,
        "cpu_seconds": samples["total_cpu_seconds"] if samples else None,
        "tasks_completed": ok_attempts,
        "runs_completed": sum(1 for s in run_states.values() if s in OK_STATES),
        "p50_queue_ms": pct(dispatch, 50), "p95_queue_ms": pct(dispatch, 95),
        "p99_queue_ms": pct(dispatch, 99), "recovery_ms": None,
        "correctness_pass": correctness, "failed_tasks": failed_tasks,
        "duplicate_effects": duplicate_effects, "lost_runs": len(lost) + len(missing),
        "measurement_status": a.status, "raw_log_path": str(res),
    }
    out_csv = res.parent / "results.csv"
    new = not out_csv.exists()
    with open(out_csv, "a", newline="", encoding="utf-8") as f:
        wr = csv.DictWriter(f, fieldnames=SCHEMA)
        if new:
            wr.writeheader()
        wr.writerow({k: ("null" if v is None else v) for k, v in row.items()})
    print(json.dumps({"correctness": summary["correctness"]["pass"],
                      "first_task_ms": summary["metrics_ms"]["first_task_ms"],
                      "handoff_ms": summary["metrics_ms"]["handoff_ms"]}, indent=2))
    return 0


def summarize_samples(path: Path) -> dict:
    """Samples CSV: ts_ms,component,cpu_seconds_total,mem_bytes."""
    per: dict[str, list[tuple[int, float, int]]] = defaultdict(list)
    with open(path, encoding="utf-8") as f:
        for r in csv.DictReader(f):
            per[r["component"]].append((int(r["ts_ms"]), float(r["cpu_seconds_total"] or 0),
                                        int(r["mem_bytes"] or 0)))
    comps = {}
    totals_by_ts: dict[int, int] = defaultdict(int)
    cpu_total = 0.0
    for c, xs in per.items():
        xs.sort()
        mem = [m / 2**20 for _, _, m in xs]
        cpu = xs[-1][1] - xs[0][1] if len(xs) > 1 else None
        if cpu is not None:
            cpu_total += cpu
        comps[c] = {"samples": len(xs), "mem_mib": dist(mem), "cpu_seconds": cpu}
        for ts, _, m in xs:
            totals_by_ts[ts // 1000] += m
    total = [v / 2**20 for v in totals_by_ts.values()]
    return {"components": comps, "total_mem_mib": dist(total),
            "total_peak_mib": max(total) if total else None,
            "total_cpu_seconds": cpu_total if per else None}


if __name__ == "__main__":
    sys.exit(main())
