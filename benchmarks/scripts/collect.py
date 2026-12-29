#!/usr/bin/env python3
"""Export attempt-level timings from an engine's own state into one CSV schema.

  collect.py rustflow --db STATE_DIR/rustflow.db --window RESULTS/window.json --out RESULTS/attempts.csv
  collect.py airflow  --psql "docker compose -f X exec -T postgres psql -U airflow -d airflow" \
                      --window RESULTS/window.json --out RESULTS/attempts.csv

Both engines' rows use these columns (epoch milliseconds, empty = unknown):

  engine, pipeline, run_id, trigger, run_due_ms, run_created_ms, run_start_ms,
  run_end_ms, run_state, task_id, map_index, attempt, state, ready_ms,
  queued_ms, start_ms, end_ms

Field meaning per engine (documented, not assumed equal):

  run_due_ms   RustFlow: logical_end for scheduled runs, created_at for manual
               Airflow:  dag_run.run_after
  ready_ms     RustFlow: task_instance.eligible_at (only kept for the current
               attempt; earlier attempts leave it empty)
               Airflow:  task_instance.scheduled_dttm (dependencies met)
  queued_ms    RustFlow: same as start_ms (claim and start are one step)
               Airflow:  queued_dttm (handed to the executor)
  start_ms     RustFlow: attempt.started_at (claim, just before spawn)
               Airflow:  start_date (task runner started in the worker)

The Airflow export is read-only SQL; it runs inside a read-only transaction.
Only runs that overlap the measured window, of the window's pipelines, are
exported.

Airflow task instances that never started are exported too, with an empty
start_ms/end_ms and their recorded state (queued, scheduled, running, or empty
for `none`): without them a non-drained window (runs still running, tasks that
never started) reads as an all-success attempts.csv. A row whose start_ms is
empty is a task instance that had not started when the window was collected;
it is not an attempt and is left out of every latency metric.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import re
import shlex
import sqlite3
import subprocess
import sys
from pathlib import Path

COLUMNS = ["engine", "pipeline", "run_id", "trigger", "run_due_ms", "run_created_ms",
           "run_start_ms", "run_end_ms", "run_state", "task_id", "map_index", "attempt",
           "state", "ready_ms", "queued_ms", "start_ms", "end_ms"]

# A RustFlow mapped copy's task ID is <task>[<index>] (RF-117).
COPY_ID_RE = re.compile(r"^(.+)\[(\d+)\]$")

# Collect a little before and after the window so runs that straddle it are kept.
# 330s so Airflow cron catch-up runs of every-5-minute DAGs are
# included in attempts.csv instead of being counted as duplicate effects.
MARGIN_MS = 330_000


def base_task_id(task_id: str) -> str:
    """The task ID of a mapped copy: ``work[3]`` -> ``work`` (RF-117)."""
    m = COPY_ID_RE.match(task_id)
    return m.group(1) if m else task_id


def copy_map_index(task_id: str) -> str:
    """The copy index of a RustFlow mapped copy ID, or "" for a plain task."""
    m = COPY_ID_RE.match(task_id)
    return m.group(2) if m else ""


def rustflow_rows(db: str, pipelines: list[str], since_ms: int, until_ms: int) -> list[dict]:
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    marks = ",".join("?" for _ in pipelines)
    q = f"""
      SELECT r.workflow, r.run_id, r.trigger_kind, r.logical_end, r.created_at,
             r.started_at AS run_started, r.ended_at AS run_ended, r.state AS run_state,
             a.task_id, a.number, a.state AS attempt_state, a.started_at, a.ended_at,
             ti.eligible_at, ti.attempts AS ti_attempts
        FROM run r
        JOIN attempt a ON a.run_id = r.run_id
        JOIN task_instance ti ON ti.run_id = a.run_id AND ti.task_id = a.task_id
       WHERE r.workflow IN ({marks})
         AND r.created_at BETWEEN ? AND ?
       ORDER BY r.created_at, a.task_id, a.number
    """
    out = []
    for row in con.execute(q, [*pipelines, since_ms - MARGIN_MS, until_ms + MARGIN_MS]):
        scheduled = row["trigger_kind"] == "schedule"
        current = row["number"] == row["ti_attempts"]
        out.append({
            "engine": "rustflow",
            "pipeline": row["workflow"],
            "run_id": row["run_id"],
            "trigger": "schedule" if scheduled else "manual",
            "run_due_ms": row["logical_end"] if scheduled else row["created_at"],
            "run_created_ms": row["created_at"],
            "run_start_ms": row["run_started"],
            "run_end_ms": row["run_ended"],
            "run_state": row["run_state"],
            "task_id": base_task_id(row["task_id"]),
            "map_index": copy_map_index(row["task_id"]),
            "attempt": row["number"],
            "state": row["attempt_state"],
            "ready_ms": row["eligible_at"] if current else "",
            "queued_ms": row["started_at"],
            "start_ms": row["started_at"],
            "end_ms": row["ended_at"],
        })
    # Tasks that never got an attempt (upstream_failed, canceled) are not
    # attempts; they are counted from the run state, not exported here.
    con.close()
    return out


AIRFLOW_SQL = """
BEGIN TRANSACTION READ ONLY;
WITH tries AS (
  SELECT dag_id, run_id, task_id, map_index, try_number, state,
         {sched} AS scheduled_dttm, queued_dttm, start_date, end_date
    FROM task_instance
  UNION ALL
  SELECT dag_id, run_id, task_id, map_index, try_number, state,
         {hsched} AS scheduled_dttm, queued_dttm, start_date, end_date
    FROM task_instance_history
)
SELECT t.dag_id, t.run_id, dr.run_type,
       (extract(epoch from dr.run_after) * 1000)::bigint,
       (extract(epoch from dr.queued_at) * 1000)::bigint,
       (extract(epoch from dr.start_date) * 1000)::bigint,
       (extract(epoch from dr.end_date) * 1000)::bigint,
       dr.state, t.task_id, t.map_index, t.try_number, t.state,
       (extract(epoch from t.scheduled_dttm) * 1000)::bigint,
       (extract(epoch from t.queued_dttm) * 1000)::bigint,
       (extract(epoch from t.start_date) * 1000)::bigint,
       (extract(epoch from t.end_date) * 1000)::bigint
  FROM tries t
  JOIN dag_run dr ON dr.dag_id = t.dag_id AND dr.run_id = t.run_id
 WHERE t.dag_id = ANY(string_to_array('{dags}', ','))
   AND dr.run_after BETWEEN to_timestamp({since} / 1000.0) AND to_timestamp({until} / 1000.0)
 ORDER BY dr.run_after, t.task_id, t.map_index, t.try_number;
COMMIT;
"""

COLUMNS_SQL = """
SELECT table_name || '.' || column_name FROM information_schema.columns
 WHERE table_name IN ('task_instance', 'task_instance_history')
   AND column_name = 'scheduled_dttm';
"""


def psql(cmd: str, sql: str) -> str:
    argv = shlex.split(cmd) + ["--csv", "-q", "-t", "-v", "ON_ERROR_STOP=1"]
    p = subprocess.run(argv, input=sql, capture_output=True, text=True, timeout=600)
    if p.returncode != 0:
        raise SystemExit(f"psql failed ({p.returncode}): {p.stderr.strip()[:2000]}")
    return p.stdout


def airflow_rows(cmd: str, pipelines: list[str], since_ms: int, until_ms: int) -> list[dict]:
    for p in pipelines:  # names go into SQL text; keep them to the generated charset
        if not all(c.isalnum() or c in "_-." for c in p):
            raise SystemExit(f"unexpected pipeline name {p!r}")
    have = set(psql(cmd, COLUMNS_SQL).split())
    sql = AIRFLOW_SQL.format(
        sched="scheduled_dttm" if "task_instance.scheduled_dttm" in have else "NULL::timestamptz",
        hsched=("scheduled_dttm" if "task_instance_history.scheduled_dttm" in have
                else "NULL::timestamptz"),
        dags=",".join(pipelines), since=since_ms - MARGIN_MS, until=until_ms + MARGIN_MS)
    out = []
    for rec in csv.reader(io.StringIO(psql(cmd, sql))):
        if len(rec) != 16:
            continue  # BEGIN/COMMIT echo lines
        (dag, run, rtype, due, created, rstart, rend, rstate, task, mi, tryn, state,
         ready, queued, start, end) = rec
        out.append({
            "engine": "airflow", "pipeline": dag, "run_id": run,
            "trigger": "schedule" if rtype == "scheduled" else "manual",
            "run_due_ms": due, "run_created_ms": created, "run_start_ms": rstart,
            "run_end_ms": rend, "run_state": rstate, "task_id": task,
            "map_index": "" if mi == "-1" else mi, "attempt": tryn, "state": state,
            "ready_ms": ready, "queued_ms": queued, "start_ms": start, "end_ms": end,
        })
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("engine", choices=["rustflow", "airflow"])
    ap.add_argument("--db", help="rustflow: path to rustflow.db")
    ap.add_argument("--psql", help="airflow: command that runs psql against the metadata DB")
    ap.add_argument("--window", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    win = json.loads(Path(a.window).read_text())
    if a.engine == "rustflow":
        if not a.db:
            ap.error("--db is required")
        rows = rustflow_rows(a.db, win["pipelines"], win["start_ms"], win["end_ms"])
    else:
        if not a.psql:
            ap.error("--psql is required")
        rows = airflow_rows(a.psql, win["pipelines"], win["start_ms"], win["end_ms"])
    with open(a.out, "w", newline="", encoding="utf-8") as f:
        wr = csv.DictWriter(f, fieldnames=COLUMNS)
        wr.writeheader()
        wr.writerows(rows)
    print(f"{a.engine}: {len(rows)} attempts -> {a.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
