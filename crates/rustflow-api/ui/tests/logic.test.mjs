// RF-008: tests for the dashboard's pure helpers (specs/RF-008-logs-and-dashboard.md,
// section Dashboard). Run with: node --test crates/rustflow-api/ui/tests/logic.test.mjs
import { test } from "node:test";
import assert from "node:assert/strict";
import {
  layout,
  formatDuration,
  durationMs,
  stateLabel,
  stateClass,
  logsPath,
  datasetSource,
  triggerWait,
  LOG_PAGE,
} from "../logic.mjs";

test("a task's column is one more than its deepest dependency; rows follow task-id order", () => {
  const g = layout([
    { task_id: "check", depends_on: ["extract"] },
    { task_id: "extract", depends_on: [] },
    { task_id: "load", depends_on: ["check", "extract"] },
    { task_id: "side", depends_on: [] },
  ]);
  const pos = Object.fromEntries(g.nodes.map((n) => [n.id, [n.col, n.row]]));
  assert.deepEqual(pos, { extract: [0, 0], side: [0, 1], check: [1, 0], load: [2, 0] });
  assert.equal(g.cols, 3);
  assert.equal(g.rows, 2);
  assert.deepEqual(
    g.edges.map((e) => `${e.from}>${e.to}`).sort(),
    ["check>load", "extract>check", "extract>load"],
  );
});

test("an empty graph and unknown dependencies do not break the layout", () => {
  assert.deepEqual(layout([]), { nodes: [], edges: [], cols: 0, rows: 0 });
  const g = layout([{ task_id: "a", depends_on: ["ghost"] }]);
  assert.deepEqual(g.nodes, [{ id: "a", col: 0, row: 0 }]);
  assert.deepEqual(g.edges, []);
});

test("a cycle (which validation rejects) still terminates", () => {
  const g = layout([
    { task_id: "a", depends_on: ["b"] },
    { task_id: "b", depends_on: ["a"] },
  ]);
  assert.equal(g.nodes.length, 2);
});

test("durations read naturally", () => {
  assert.equal(formatDuration(null), "—");
  assert.equal(formatDuration(-5), "—");
  assert.equal(formatDuration(850), "850 ms");
  assert.equal(formatDuration(12_340), "12.3 s");
  assert.equal(formatDuration(245_000), "4 min 05 s");
  assert.equal(formatDuration(7_380_000), "2 h 03 min");
});

test("durations come from RFC 3339 times, open ones up to now", () => {
  assert.equal(durationMs("2026-12-18T08:00:00.000Z", "2026-12-18T08:00:02.500Z"), 2500);
  const now = Date.parse("2026-12-18T08:01:00.000Z");
  assert.equal(durationMs("2026-12-18T08:00:00.000Z", null, now), 60_000);
  assert.equal(durationMs(null, null, now), null);
});

test("states have readable labels and classes", () => {
  assert.equal(stateLabel("needs_review"), "Needs review");
  assert.equal(stateLabel("upstream_failed"), "Upstream failed");
  assert.equal(stateLabel("succeeded"), "Succeeded");
  assert.equal(stateLabel(undefined), "Not started");
  assert.equal(stateClass("timed_out"), "state-timed_out");
  assert.equal(stateClass("skipped"), "state-skipped");
  assert.equal(stateClass("mapped"), "state-mapped");
  assert.equal(stateClass("<script>"), "state-unknown");
});

test("log pages use after and the page size", () => {
  assert.equal(LOG_PAGE, 200);
  assert.equal(logsPath(17, null), "/api/v1/attempts/17/logs?limit=200");
  assert.equal(logsPath(17, 199), "/api/v1/attempts/17/logs?limit=200&after=199");
  assert.throws(() => logsPath("1/../x", null));
});

test("a dataset's latest event names its producer, or reads external", () => {
  assert.equal(datasetSource(null), "external");
  assert.equal(datasetSource({ event_id: 1, workflow: null, run_id: null, task_id: null }), "external");
  assert.equal(datasetSource({ event_id: 2, workflow: "etl", run_id: null, task_id: null }), "etl");
  assert.equal(datasetSource({ event_id: 3, workflow: "etl", run_id: "r1", task_id: "load" }), "etl / load (run r1)");
  assert.equal(datasetSource({ event_id: 4, workflow: "etl", run_id: "r1", task_id: null }), "etl (run r1)");
});

test("a trigger says what it waits for and with which mode", () => {
  assert.equal(triggerWait({ datasets: ["a", "b"], mode: "all" }), "all of: a, b");
  assert.equal(triggerWait({ datasets: ["a"], mode: "any" }), "any of: a");
  assert.equal(triggerWait({ datasets: [], mode: "all" }), "all of: ");
});
