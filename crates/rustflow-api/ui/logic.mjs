// RustFlow dashboard: pure helpers, shared by the page and its tests.
// See specs/RF-008-logs-and-dashboard.md, section Dashboard.

/** Chunks asked for per log page. */
export const LOG_PAGE = 200;

/**
 * Layered layout of a graph [{task_id, depends_on}]: a task's column is one
 * more than its deepest known dependency; within a column, rows follow
 * task-id order. Unknown dependencies are ignored, and a cycle (which
 * validation rejects) cannot loop forever.
 */
export function layout(graph) {
  const deps = new Map();
  for (const t of graph) deps.set(t.task_id, t.depends_on || []);
  const col = new Map();
  const visiting = new Set();
  const depth = (id) => {
    if (col.has(id)) return col.get(id);
    if (visiting.has(id)) return 0;
    visiting.add(id);
    let c = 0;
    for (const d of deps.get(id) || []) {
      if (deps.has(d)) c = Math.max(c, depth(d) + 1);
    }
    visiting.delete(id);
    col.set(id, c);
    return c;
  };
  const ids = [...deps.keys()].sort();
  const perCol = new Map();
  const nodes = [];
  for (const id of ids) {
    const c = depth(id);
    const row = perCol.get(c) || 0;
    perCol.set(c, row + 1);
    nodes.push({ id, col: c, row });
  }
  nodes.sort((a, b) => a.col - b.col || a.row - b.row);
  const edges = [];
  for (const id of ids) {
    for (const d of deps.get(id)) {
      if (deps.has(d)) edges.push({ from: d, to: id });
    }
  }
  const cols = nodes.length ? Math.max(...nodes.map((n) => n.col)) + 1 : 0;
  const rows = nodes.length ? Math.max(...perCol.values()) : 0;
  return { nodes, edges, cols, rows };
}

/** A duration in milliseconds as text, "—" if unknown. */
export function formatDuration(ms) {
  if (ms === null || ms === undefined || !Number.isFinite(ms) || ms < 0) return "—";
  if (ms < 1000) return `${Math.round(ms)} ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(1)} s`;
  const totalS = Math.floor(ms / 1000);
  if (totalS < 3600) {
    const m = Math.floor(totalS / 60);
    const s = totalS % 60;
    return `${m} min ${String(s).padStart(2, "0")} s`;
  }
  const h = Math.floor(totalS / 3600);
  const m = Math.floor((totalS % 3600) / 60);
  return `${h} h ${String(m).padStart(2, "0")} min`;
}

/** Milliseconds between two RFC 3339 times; an open end counts up to now. */
export function durationMs(start, end, nowMs = Date.now()) {
  if (!start) return null;
  const a = Date.parse(start);
  const b = end ? Date.parse(end) : nowMs;
  if (Number.isNaN(a) || Number.isNaN(b)) return null;
  return b - a;
}

const STATES = [
  "queued",
  "pending",
  "ready",
  "running",
  "retry_wait",
  "succeeded",
  "failed",
  "upstream_failed",
  "canceled",
  "needs_review",
  "skipped",
  "mapped",
  "timed_out",
  "lost",
];

/** A state name as words: "needs_review" becomes "Needs review". */
export function stateLabel(state) {
  if (!state) return "Not started";
  const words = String(state).replace(/_/g, " ");
  return words.charAt(0).toUpperCase() + words.slice(1);
}

/** The CSS class for a state; unknown states share one class. */
export function stateClass(state) {
  return STATES.includes(state) ? `state-${state}` : "state-unknown";
}

/** The API path of one page of an attempt's logs. */
export function logsPath(attemptId, after) {
  if (!Number.isInteger(attemptId) || attemptId <= 0) {
    throw new Error("attempt ID must be a positive integer");
  }
  let path = `/api/v1/attempts/${attemptId}/logs?limit=${LOG_PAGE}`;
  if (after !== null && after !== undefined) {
    if (!Number.isInteger(after) || after < 0) throw new Error("after must be a non-negative integer");
    path += `&after=${after}`;
  }
  return path;
}

/**
 * Where a dataset's latest event came from (RF-121, ADR-028): "external" when
 * no workflow produced it, otherwise the workflow, the task when known and
 * the run when known.
 */
export function datasetSource(last) {
  if (!last || !last.workflow) return "external";
  let out = last.workflow;
  if (last.task_id) out += ` / ${last.task_id}`;
  if (last.run_id) out += ` (run ${last.run_id})`;
  return out;
}

/** What a dataset-triggered pipeline waits for: "all of: a, b" or "any of: a, b" (RF-121). */
export function triggerWait(trigger) {
  const names = ((trigger && trigger.datasets) || []).join(", ");
  const mode = trigger && trigger.mode === "any" ? "any of" : "all of";
  return `${mode}: ${names}`;
}
