#!/usr/bin/env python3
"""Drive one benchmark workload against RustFlow or Apache Airflow.

Usage examples:
  driver.py rustflow --url http://127.0.0.1:8080 --token-file STATE/api-token \
      --workload w1_sequential --pipelines w1_seq_d1s --out RESULTS_DIR
  driver.py airflow --url http://127.0.0.1:8080 --user admin --password admin \
      --workload w4_short_tasks_load --rate 30 --out RESULTS_DIR

Arrival kinds (from workloads.json):
  serial   trigger a run, wait until it ends, repeat runs_per_repeat times
  poisson  trigger runs at random intervals (seeded) for duration_minutes
  cron     (w5) let the engine's own scheduler run for observe_minutes

Writes RESULTS_DIR/runs.jsonl (one line per triggered run) and
RESULTS_DIR/window.json (start/end of the measured window, epoch ms).
Standard library only.
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "payload"))

import bench_spec  # noqa: E402


def now_ms() -> int:
    return time.time_ns() // 1_000_000


class Http:
    def __init__(self, base: str, timeout: float = 30.0):
        self.base = base.rstrip("/")
        self.timeout = timeout
        self.headers: dict[str, str] = {}

    def call(self, method: str, path: str, body: dict | None = None,
             headers: dict | None = None) -> tuple[int, dict]:
        data = json.dumps(body).encode() if body is not None else None
        h = {"Accept": "application/json", **self.headers, **(headers or {})}
        if data is not None:
            h["Content-Type"] = "application/json"
        req = urllib.request.Request(self.base + path, data=data, method=method, headers=h)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                raw = r.read()
                return r.status, (json.loads(raw) if raw else {})
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                return e.code, json.loads(raw) if raw else {}
            except ValueError:
                return e.code, {"raw": raw.decode(errors="replace")[:500]}


class RustFlow:
    TERMINAL = {"succeeded", "failed", "canceled", "needs_review"}

    def __init__(self, url: str, token_file: str):
        self.http = Http(url)
        token = Path(token_file).read_text().strip()
        self.http.headers["Authorization"] = f"Bearer {token}"

    def ready(self, pipelines: list[str], timeout_s: float) -> None:
        deadline = time.monotonic() + timeout_s
        while True:
            st, body = self.http.call("GET", "/api/v1/workflows")
            names = {w["name"] for w in body.get("workflows", [])} if st == 200 else set()
            if set(pipelines) <= names:
                return
            if time.monotonic() > deadline:
                raise SystemExit(f"rustflow: pipelines not loaded: {sorted(set(pipelines) - names)}")
            time.sleep(0.5)

    def trigger(self, pipeline: str, key: str) -> str:
        st, body = self.http.call("POST", f"/api/v1/workflows/{pipeline}/runs",
                                  headers={"Idempotency-Key": key})
        if st not in (200, 201):
            raise RuntimeError(f"rustflow trigger {pipeline}: {st} {body}")
        return body["run_id"]

    def state(self, pipeline: str, run_id: str) -> str:
        st, body = self.http.call("GET", f"/api/v1/runs/{run_id}")
        if st != 200:
            raise RuntimeError(f"rustflow run {run_id}: {st} {body}")
        return body["state"]

    def set_paused(self, pipeline: str, paused: bool) -> None:
        st, body = self.http.call("POST", f"/api/v1/workflows/{pipeline}/{'pause' if paused else 'resume'}")
        if st not in (200, 404):  # 404: pipeline has no schedule
            raise RuntimeError(f"rustflow pause {pipeline}: {st} {body}")

    def terminal(self, state: str) -> bool:
        return state in self.TERMINAL

    def pending_runs(self, pipelines: list[str]) -> list[dict]:
        """Runs of these pipelines that have not reached a terminal state yet."""
        out: list[dict] = []
        for p in pipelines:
            st, body = self.http.call("GET", f"/api/v1/runs?workflow={p}&limit=1000")
            if st != 200:
                raise RuntimeError(f"rustflow runs {p}: {st} {body}")
            out += [r for r in body.get("runs", []) if not self.terminal(r.get("state", ""))]
        return out


class Airflow:
    TERMINAL = {"success", "failed"}

    def __init__(self, url: str, user: str | None, password: str | None):
        self.http = Http(url)
        if user:
            st, body = self.http.call("POST", "/auth/token",
                                      {"username": user, "password": password or ""})
            if st not in (200, 201) or "access_token" not in body:
                raise SystemExit(f"airflow: token request failed: {st} {body}")
            self.http.headers["Authorization"] = f"Bearer {body['access_token']}"

    def ready(self, pipelines: list[str], timeout_s: float) -> None:
        deadline = time.monotonic() + timeout_s
        missing = list(pipelines)
        while missing:
            missing = [p for p in missing if self.http.call("GET", f"/api/v2/dags/{p}")[0] != 200]
            if not missing:
                return
            if time.monotonic() > deadline:
                raise SystemExit(f"airflow: DAGs not parsed: {missing}")
            time.sleep(2)

    def trigger(self, pipeline: str, key: str) -> str:
        st, body = self.http.call("POST", f"/api/v2/dags/{pipeline}/dagRuns",
                                  {"dag_run_id": key, "logical_date": None})
        if st not in (200, 201):
            raise RuntimeError(f"airflow trigger {pipeline}: {st} {body}")
        return body["dag_run_id"]

    def state(self, pipeline: str, run_id: str) -> str:
        st, body = self.http.call("GET", f"/api/v2/dags/{pipeline}/dagRuns/{run_id}")
        if st != 200:
            raise RuntimeError(f"airflow run {pipeline}/{run_id}: {st} {body}")
        return body["state"]

    def set_paused(self, pipeline: str, paused: bool) -> None:
        st, body = self.http.call("PATCH", f"/api/v2/dags/{pipeline}?update_mask=is_paused",
                                  {"is_paused": paused})
        if st != 200:
            raise RuntimeError(f"airflow pause {pipeline}: {st} {body}")

    def terminal(self, state: str) -> bool:
        return state in self.TERMINAL

    def pending_runs(self, pipelines: list[str]) -> list[dict]:
        """DAG runs of these DAGs that have not reached a terminal state yet."""
        out: list[dict] = []
        for p in pipelines:
            st, body = self.http.call("GET", f"/api/v2/dags/{p}/dagRuns?limit=200")
            if st != 200:
                raise RuntimeError(f"airflow runs {p}: {st} {body}")
            out += [dict(r, pipeline=p) for r in body.get("dag_runs", [])
                    if r.get("state") not in self.TERMINAL]
        return out


def run_ref(run: dict) -> tuple[str, str]:
    """Identity of a pending-run row: (pipeline, engine run id)."""
    rid = run.get("run_id") or run.get("dag_run_id") or run.get("id") or ""
    return (run.get("pipeline") or "", rid)


def wait_drained(engine, pipelines: list[str], timeout_s: float, poll_s: float = 2.0,
                 targets: set | None = None) -> dict:
    """Wait until every run of these pipelines is terminal, so a cron window is not
    collected with runs still in flight (bug 5).  Returns what happened either way.

    targets: when given, the (pipeline, run) refs that were pending when the window
    closed.  Runs created later are ignored: an unpaused cron schedule keeps creating
    them, so only the snapshot can be waited for (ADR-041)."""
    t0 = time.monotonic()
    while True:
        try:
            pending = engine.pending_runs(pipelines)
        except Exception as e:  # keep the window; report the failure
            return {"drained": False, "waited_ms": int((time.monotonic() - t0) * 1000),
                    "still_pending": None, "error": f"{e}"}
        if targets is not None:
            pending = [r for r in pending if run_ref(r) in targets]
        waited_ms = int((time.monotonic() - t0) * 1000)
        if not pending:
            return {"drained": True, "waited_ms": waited_ms, "still_pending": 0}
        if time.monotonic() - t0 > timeout_s:
            return {"drained": False, "waited_ms": waited_ms, "still_pending": len(pending)}
        time.sleep(poll_s)


def close_cron_window(engine, names: list[str], timeout_s: float,
                      engine_name: str) -> tuple[dict, list[str]]:
    """Close a cron window: drain the runs still in flight, then pause the pipelines.

    RustFlow's pause only stops new runs, so pausing first and draining after is
    right there.  An Airflow pause also freezes scheduling of task instances that
    are already queued (ADR-041: 19 ready task instances stayed `scheduled` for
    900 s after the pause), so for Airflow the runs that existed when the window
    closed are drained FIRST, with the DAGs still unpaused, and the DAGs are
    paused afterwards.  Returns (drain, pause_errors)."""
    pause_errors: list[str] = []

    def pause() -> None:
        for p in names:
            try:
                engine.set_paused(p, True)
            except Exception as e:  # keep going; record it
                pause_errors.append(f"{p}: {e}")

    if engine_name != "airflow":
        pause()
        return wait_drained(engine, names, timeout_s), pause_errors

    try:
        targets = {run_ref(r) for r in engine.pending_runs(names)}
    except Exception as e:  # keep the window; pause anyway
        pause()
        return ({"drained": False, "waited_ms": 0, "still_pending": None, "error": f"{e}"},
                pause_errors)
    drain = wait_drained(engine, names, timeout_s, targets=targets)
    drain["targets"] = len(targets)
    pause()
    return drain, pause_errors


def wait_all(engine, runs: list[dict], timeout_s: float, poll_s: float = 1.0) -> None:
    deadline = time.monotonic() + timeout_s
    pending = [r for r in runs if "final_state" not in r]
    last_note = time.monotonic()
    while pending:
        if time.monotonic() - last_note > 30:
            last_note = time.monotonic()
            print(f"waiting for {len(pending)} runs, e.g. {pending[0]['pipeline']}/"
                  f"{pending[0]['engine_run_id']}", flush=True)
        for r in pending:
            s = engine.state(r["pipeline"], r["engine_run_id"])
            if engine.terminal(s):
                r["final_state"] = s
                r["seen_terminal_ms"] = now_ms()
        pending = [r for r in runs if "final_state" not in r]
        if pending and time.monotonic() > deadline:
            for r in pending:
                r["final_state"] = None
                r["timed_out_waiting"] = True
            return
        if pending:
            time.sleep(poll_s)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("engine", choices=["rustflow", "airflow"])
    ap.add_argument("--url", required=True)
    ap.add_argument("--token-file", help="rustflow API token file")
    ap.add_argument("--user", help="airflow user (simple auth manager)")
    ap.add_argument("--password", help="airflow password")
    ap.add_argument("--workload", required=True)
    ap.add_argument("--pipelines", help="comma list; default: every pipeline of the workload")
    ap.add_argument("--rate", type=float, help="poisson: runs per minute (one of the spec's values)")
    ap.add_argument("--runs", type=int, help="serial: override runs_per_repeat (smoke tests)")
    ap.add_argument("--minutes", type=float, help="override duration/observe minutes (smoke tests)")
    ap.add_argument("--repeat", type=int, default=0, help="repeat index, used in run keys and the seed")
    ap.add_argument("--ready-timeout", type=float, default=300)
    ap.add_argument("--run-timeout", type=float, default=3600)
    ap.add_argument("--spec")
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)

    spec = bench_spec.load_spec(a.spec)
    w = spec["workloads"][a.workload]
    pls = bench_spec.pipelines(spec, only=[a.workload])
    if a.pipelines:
        wanted = a.pipelines.split(",")
        unknown = set(wanted) - {p.name for p in pls}
        if unknown:
            ap.error(f"unknown pipelines for {a.workload}: {sorted(unknown)}")
        pls = [p for p in pls if p.name in wanted]
    names = [p.name for p in pls]
    if a.engine == "rustflow" and not all(p.rustflow_supported for p in pls):
        print(f"N/A: {a.workload} is not supported by RustFlow yet ({w.get('rustflow')})",
              file=sys.stderr)
        return 3

    if a.engine == "rustflow":
        if not a.token_file:
            ap.error("--token-file is required for rustflow")
        engine = RustFlow(a.url, a.token_file)
    else:
        engine = Airflow(a.url, a.user, a.password)

    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    engine.ready(names, a.ready_timeout)
    runs: list[dict] = []
    kind = "cron" if a.workload == "w5_cron_fleet" else w["arrival"]["kind"]
    window = {"engine": a.engine, "workload": a.workload, "pipelines": names, "kind": kind,
              "repeat": a.repeat}
    tag = f"{a.workload}-r{a.repeat:02d}-{now_ms()}"
    if kind == "cron":
        # Align the cron window to start at second 30 of a minute so the last
        # scheduled chain (3 x 3s) finishes before the window ends.  Keep the DAGs /
        # pipelines paused until the window opens: unpausing (Airflow) or loading
        # unpaused (RustFlow) before it books catch-up runs whose latency would be
        # measured against the window clock (bug 4).
        for p in names:
            engine.set_paused(p, True)
        _now = time.time()
        _target = (int(_now // 60) + 1) * 60 + 30
        if _target - _now < 5:
            _target += 60
        time.sleep(_target - _now)

    def trigger(p: str, i: int) -> None:
        key = f"bench-{tag}-{p}-{i:05d}"
        t0 = now_ms()
        rid = engine.trigger(p, key)
        runs.append({"pipeline": p, "key": key, "engine_run_id": rid, "triggered_ms": t0})

    if a.engine == "airflow" and kind != "cron":
        for p in names:
            engine.set_paused(p, False)

    window["start_ms"] = now_ms()
    try:
        if kind == "serial":
            n = a.runs or w["runs_per_repeat"]
            for p in names:
                for i in range(n):
                    trigger(p, i)
                    wait_all(engine, runs, a.run_timeout)
        elif kind == "poisson":
            rates = w["arrival"]["runs_per_minute"]
            rate = a.rate if a.rate is not None else rates[0]
            minutes = a.minutes if a.minutes is not None else w["arrival"]["duration_minutes"]
            rng = random.Random(f"{spec['seed']}|{a.workload}|{rate}|{a.repeat}")
            window.update(rate_per_minute=rate, minutes=minutes)
            t_end = time.monotonic() + minutes * 60
            next_at = time.monotonic() + rng.expovariate(rate / 60.0)
            i = 0
            while next_at < t_end:
                time.sleep(max(0.0, next_at - time.monotonic()))
                trigger(rng.choice(names), i)
                i += 1
                next_at += rng.expovariate(rate / 60.0)
            wait_all(engine, runs, a.run_timeout)
        elif kind == "cron":
            minutes = a.minutes if a.minutes is not None else w["observe_minutes"]
            window["minutes"] = minutes
            for p in names:
                engine.set_paused(p, False)
            time.sleep(minutes * 60)
        else:
            raise SystemExit(f"unknown arrival kind {kind}")
    finally:
        window["end_ms"] = now_ms()
        if kind == "cron":
            # Drain then pause for Airflow, pause then drain for RustFlow (ADR-041).
            window["drain"], pause_errors = close_cron_window(engine, names, a.run_timeout,
                                                              a.engine)
            if pause_errors:
                window.setdefault("pause_errors", []).extend(pause_errors)
        else:
            for p in names:
                try:
                    engine.set_paused(p, True)
                except Exception as e:  # keep going; record it
                    window.setdefault("pause_errors", []).append(f"{p}: {e}")
        with open(out / "runs.jsonl", "w", encoding="utf-8") as f:
            for r in runs:
                f.write(json.dumps(r, sort_keys=True) + "\n")
        (out / "window.json").write_text(json.dumps(window, indent=2) + "\n", encoding="utf-8")

    failed = [r for r in runs if r.get("timed_out_waiting")]
    print(f"{a.engine} {a.workload}: {len(runs)} runs triggered, {len(failed)} not finished in time")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
