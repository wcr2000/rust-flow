// RustFlow dashboard (RF-008). Original design, no third-party code.
// Every value from the API is inserted as text; nothing is parsed as HTML.
// See specs/RF-008-logs-and-dashboard.md, section Dashboard.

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
} from "/ui/logic.mjs";

const TOKEN_KEY = "rustflow.token";
const SVG_NS = "http://www.w3.org/2000/svg";
const SAFE = /^[A-Za-z0-9._:-]+$/;
const OPEN_RUN_STATES = new Set(["queued", "running"]);

const $ = (id) => document.getElementById(id);

class SignedOut extends Error {}

// A response that arrives after the user has moved to another page.
class Stale extends Error {}

// Bumped on every navigation, so a slow answer for an older page is dropped
// instead of drawing over the newer one.
let routeGen = 0;

// ---- DOM helpers (text only) ----

function el(tag, attrs = {}, ...children) {
  const node = document.createElement(tag);
  setAttrs(node, attrs);
  append(node, children);
  return node;
}

function svg(tag, attrs = {}, ...children) {
  const node = document.createElementNS(SVG_NS, tag);
  setAttrs(node, attrs);
  append(node, children);
  return node;
}

function setAttrs(node, attrs) {
  for (const [k, v] of Object.entries(attrs)) {
    if (v === undefined || v === null || v === false) continue;
    if (k === "onclick") node.addEventListener("click", v);
    else node.setAttribute(k, v === true ? "" : String(v));
  }
}

function append(node, children) {
  for (const c of children.flat()) {
    if (c === null || c === undefined || c === false) continue;
    node.append(c instanceof Node ? c : document.createTextNode(String(c)));
  }
}

function link(href, text) {
  return el("a", { href }, text);
}

function badge(state) {
  return el("span", { class: `badge ${stateClass(state)}` }, stateLabel(state));
}

function time(value) {
  if (!value) return el("span", { class: "muted" }, "—");
  const d = new Date(value);
  return el("time", { datetime: value, title: value }, Number.isNaN(d.getTime()) ? value : d.toLocaleString());
}

function table(headers, rows) {
  if (!rows.length) return el("p", { class: "muted" }, "Nothing yet.");
  return el(
    "table",
    {},
    el("thead", {}, el("tr", {}, headers.map((h) => el("th", { scope: "col" }, h)))),
    el("tbody", {}, rows),
  );
}

function panel(title, ...children) {
  return el("section", { class: "panel" }, title ? el("h2", {}, title) : null, children);
}

function show(...children) {
  const view = $("view");
  view.replaceChildren(...children.flat().filter(Boolean));
}

function showError(message) {
  show(panel("Something went wrong", el("p", { class: "error", role: "alert" }, message)));
}

// ---- API ----

async function api(path, method = "GET") {
  const gen = routeGen;
  const token = sessionStorage.getItem(TOKEN_KEY);
  if (!token) {
    showTokenForm();
    throw new SignedOut();
  }
  let res;
  try {
    res = await fetch(path, {
      method,
      headers: { Authorization: `Bearer ${token}` },
      cache: "no-store",
      credentials: "omit",
    });
  } catch (e) {
    if (gen !== routeGen) throw new Stale();
    throw e;
  }
  // Checked before anything else, so an old answer (even a 401 for an old
  // token) never touches the page or the token the user has now.
  if (gen !== routeGen) throw new Stale();
  if (res.status === 401) {
    sessionStorage.removeItem(TOKEN_KEY);
    showTokenForm("The token was not accepted.");
    throw new SignedOut();
  }
  let body = null;
  try {
    body = await res.json();
  } catch {
    body = null;
  }
  if (gen !== routeGen) throw new Stale();
  if (!res.ok) {
    const message = body && body.error && body.error.message;
    throw new Error(message ? String(message) : `The request failed (${res.status}).`);
  }
  return body;
}

function segment(s) {
  if (typeof s !== "string" || !SAFE.test(s)) throw new Error("That address is not valid.");
  return s;
}

// ---- token form ----

function showTokenForm(message) {
  $("token-view").hidden = false;
  $("sign-out").hidden = true;
  $("view").replaceChildren();
  const error = $("token-error");
  error.hidden = !message;
  error.textContent = message || "";
  $("token-input").focus();
}

function hideTokenForm() {
  $("token-view").hidden = true;
  $("sign-out").hidden = false;
}

// ---- graph ----

function graphView(graph, states) {
  const g = layout(graph);
  if (!g.nodes.length) return el("p", { class: "muted" }, "No tasks.");
  const W = 170;
  const H = 46;
  const GX = 60;
  const GY = 22;
  const pos = new Map(g.nodes.map((n) => [n.id, { x: 10 + n.col * (W + GX), y: 10 + n.row * (H + GY) }]));
  const width = 20 + g.cols * W + (g.cols - 1) * GX;
  const height = 20 + g.rows * H + (g.rows - 1) * GY;
  const root = svg("svg", {
    width,
    height,
    viewBox: `0 0 ${width} ${height}`,
    role: "img",
    "aria-label": "Task graph",
  });
  root.append(
    svg(
      "defs",
      {},
      svg(
        "marker",
        { id: "arrow", viewBox: "0 0 10 10", refX: 10, refY: 5, markerWidth: 7, markerHeight: 7, orient: "auto" },
        svg("path", { d: "M0,0 L10,5 L0,10 z", class: "arrow" }),
      ),
    ),
  );
  for (const e of g.edges) {
    const a = pos.get(e.from);
    const b = pos.get(e.to);
    const x1 = a.x + W;
    const y1 = a.y + H / 2;
    const x2 = b.x;
    const y2 = b.y + H / 2;
    const mid = (x1 + x2) / 2;
    root.append(
      svg("path", {
        class: "edge",
        d: `M${x1},${y1} C${mid},${y1} ${mid},${y2} ${x2},${y2}`,
        "marker-end": "url(#arrow)",
      }),
    );
  }
  for (const n of g.nodes) {
    const p = pos.get(n.id);
    const state = states ? states.get(n.id) : null;
    const group = svg("g", { class: `node ${states ? stateClass(state) : ""}` });
    const label = n.id.length > 22 ? `${n.id.slice(0, 21)}…` : n.id;
    group.append(
      svg("title", {}, states ? `${n.id}: ${stateLabel(state)}` : n.id),
      svg("rect", { x: p.x, y: p.y, width: W, height: H, rx: 6 }),
      svg("text", { x: p.x + 10, y: p.y + (states ? 19 : 28) }, label),
    );
    if (states) group.append(svg("text", { class: "sub", x: p.x + 10, y: p.y + 36 }, stateLabel(state)));
    root.append(group);
  }
  return el("div", { class: "graph" }, root);
}

// ---- views ----

async function workflowsView() {
  const [wf, runs] = await Promise.all([api("/api/v1/workflows"), api("/api/v1/runs?limit=50")]);
  const latest = new Map();
  for (const r of runs.runs) if (!latest.has(r.workflow)) latest.set(r.workflow, r);
  const wfRows = wf.workflows.map((w) => {
    const last = latest.get(w.name);
    return el(
      "tr",
      {},
      el("td", {}, link(`#/workflows/${w.name}`, w.name)),
      el("td", {}, w.tasks),
      el("td", {}, w.schedule ? `${w.schedule} (${w.timezone})` : el("span", { class: "muted" }, "Manual only")),
      el("td", {}, w.paused ? "Paused" : w.schedule ? "Active" : "—"),
      el("td", {}, last ? [badge(last.state), " ", link(`#/runs/${last.run_id}`, "open")] : el("span", { class: "muted" }, "No runs yet")),
    );
  });
  show(
    el("h1", {}, "Workflows"),
    panel(null, table(["Workflow", "Tasks", "Schedule", "Schedule state", "Latest run"], wfRows)),
    panel("Recent runs", runsTable(runs.runs, true)),
  );
}

function runsTable(runs, withWorkflow) {
  const rows = runs.map((r) =>
    el(
      "tr",
      {},
      el("td", { class: "mono" }, link(`#/runs/${r.run_id}`, r.run_id)),
      withWorkflow ? el("td", {}, link(`#/workflows/${r.workflow}`, r.workflow)) : null,
      el("td", {}, r.trigger),
      el("td", {}, badge(r.state)),
      el("td", {}, time(r.created_at)),
      el("td", {}, formatDuration(durationMs(r.started_at, r.ended_at))),
    ),
  );
  const headers = ["Run", "Trigger", "State", "Created", "Duration"];
  if (withWorkflow) headers.splice(1, 0, "Workflow");
  return table(headers, rows);
}

async function workflowView(name) {
  name = segment(name);
  const [wf, runs] = await Promise.all([
    api(`/api/v1/workflows/${name}`),
    api(`/api/v1/runs?workflow=${name}&limit=50`),
  ]);
  show(
    el("div", { class: "crumbs" }, link("#/", "Workflows"), " / ", wf.name),
    el("h1", {}, wf.name),
    panel(
      null,
      el(
        "dl",
        { class: "facts" },
        el("dt", {}, "Tasks"),
        el("dd", {}, wf.tasks),
        el("dt", {}, "Schedule"),
        el("dd", {}, wf.schedule ? `${wf.schedule} (${wf.timezone})` : "Manual only"),
        el("dt", {}, "Schedule state"),
        el("dd", {}, wf.paused ? "Paused" : wf.schedule ? "Active" : "—"),
      ),
    ),
    panel("Graph", graphView(wf.graph, null)),
    panel("Runs", runsTable(runs.runs, false)),
  );
}

async function runView(id, attemptId) {
  id = segment(id);
  const [run, graph, tasks] = await Promise.all([
    api(`/api/v1/runs/${id}`),
    api(`/api/v1/runs/${id}/graph`),
    api(`/api/v1/runs/${id}/tasks`),
  ]);
  const states = new Map(tasks.tasks.map((t) => [t.task_id, t.state]));
  const canCancel = OPEN_RUN_STATES.has(run.state) && !run.cancel_requested;
  const cancel = el("button", { type: "button", class: "danger", disabled: !canCancel }, "Cancel run");
  cancel.addEventListener("click", () => cancelRun(run.run_id));
  const refresh = el("button", { type: "button", class: "quiet" }, "Refresh");
  refresh.addEventListener("click", () => route());

  const rows = [];
  for (const t of tasks.tasks) {
    rows.push(
      el(
        "tr",
        {},
        el("th", { scope: "row" }, t.task_id),
        el("td", {}, badge(t.state)),
        el("td", { colspan: 6, class: "muted" }, `${t.attempts} of ${t.max_attempts} attempts used`),
      ),
    );
    for (const a of t.attempt_history) {
      rows.push(
        el(
          "tr",
          {},
          el("td", { class: "muted" }, `Attempt ${a.number}`),
          el("td", {}, badge(a.state)),
          el("td", {}, time(a.started_at)),
          el("td", {}, time(a.ended_at)),
          el("td", {}, formatDuration(durationMs(a.started_at, a.ended_at))),
          el("td", {}, a.exit_code === null ? "—" : a.exit_code),
          el("td", {}, a.error || ""),
          el("td", {}, link(`#/runs/${run.run_id}/attempts/${a.attempt_id}`, "Logs")),
        ),
      );
    }
  }

  const parts = [
    el("div", { class: "crumbs" }, link("#/", "Workflows"), " / ", link(`#/workflows/${run.workflow}`, run.workflow), " / ", run.run_id),
    el("h1", {}, "Run ", el("span", { class: "mono" }, run.run_id), " ", badge(run.state)),
    panel(
      null,
      el(
        "dl",
        { class: "facts" },
        el("dt", {}, "Workflow"),
        el("dd", {}, run.workflow),
        el("dt", {}, "Trigger"),
        el("dd", {}, run.trigger),
        el("dt", {}, "Run key"),
        el("dd", { class: "mono" }, run.run_key),
        el("dt", {}, "Created"),
        el("dd", {}, time(run.created_at)),
        el("dt", {}, "Started"),
        el("dd", {}, time(run.started_at)),
        el("dt", {}, "Ended"),
        el("dd", {}, time(run.ended_at)),
        el("dt", {}, "Duration"),
        el("dd", {}, formatDuration(durationMs(run.started_at, run.ended_at))),
        run.cancel_requested ? [el("dt", {}, "Cancel"), el("dd", {}, "Requested")] : null,
      ),
      el("div", { class: "row-actions" }, cancel, refresh),
    ),
    panel("Graph", graphView(graph.graph, states)),
    panel(
      "Tasks and attempts",
      table(["Task", "State", "Started", "Ended", "Duration", "Exit code", "Error", ""], rows),
    ),
  ];
  if (attemptId !== undefined) parts.push(await logsPanel(attemptId));
  show(parts);
}

async function datasetsView() {
  const data = await api("/api/v1/datasets");
  const datasetRows = data.datasets.map((d) =>
    el(
      "tr",
      {},
      el("td", { class: "mono" }, d.name),
      el("td", {}, d.events),
      el("td", {}, time(d.last.at)),
      el("td", {}, datasetSource(d.last)),
    ),
  );
  const triggerRows = data.triggers.map((t) =>
    el(
      "tr",
      {},
      el("td", {}, link(`#/workflows/${t.workflow}`, t.workflow)),
      el("td", {}, triggerWait(t)),
      el("td", {}, t.paused ? "Paused" : "Active"),
      el("td", {}, t.updated.length ? t.updated.join(", ") : el("span", { class: "muted" }, "Nothing new")),
    ),
  );
  const refresh = el("button", { type: "button", class: "quiet" }, "Refresh");
  refresh.addEventListener("click", () => route());
  show(
    el("h1", {}, "Datasets"),
    panel(null, table(["Dataset", "Events", "Last update", "Source"], datasetRows)),
    panel(
      "Dataset triggers",
      table(["Workflow", "Waits for", "State", "Updated since last run"], triggerRows),
      el("div", { class: "row-actions" }, refresh),
    ),
  );
}

async function cancelRun(runId) {
  if (!confirm(`Cancel run ${runId}? Running tasks are stopped.`)) return;
  try {
    await api(`/api/v1/runs/${segment(runId)}/cancel`, "POST");
    await route();
  } catch (e) {
    if (!(e instanceof SignedOut || e instanceof Stale)) showError(e.message);
  }
}

// Logs come a page at a time from GET /api/v1/attempts/{id}/logs?limit=…&after=…
// (built by logsPath), continuing after the last chunk shown.
async function logsPanel(attemptIdText) {
  const attemptId = Number(segment(attemptIdText));
  const out = el("pre", { class: "logs", tabindex: 0 });
  const more = el("button", { type: "button", class: "quiet" }, "Load more");
  const status = el("span", { class: "muted" });
  let after = null;

  async function load() {
    more.disabled = true;
    const page = await api(logsPath(attemptId, after));
    for (const c of page.chunks) {
      const span = el("span", { class: c.stream });
      if (c.stream !== "stdout") span.append(el("span", { class: "tag" }, `[${c.stream}] `));
      span.append(document.createTextNode(c.text));
      if (c.stream === "system" && !c.text.endsWith("\n")) span.append(document.createTextNode("\n"));
      out.append(span);
    }
    if (page.next !== null && page.next !== undefined) after = page.next;
    const full = page.chunks.length === LOG_PAGE;
    more.hidden = !full;
    more.disabled = false;
    status.textContent = full ? "" : out.childNodes.length ? "End of stored output." : "No output was stored.";
  }

  more.addEventListener("click", () =>
    load().catch((e) => {
      if (!(e instanceof SignedOut || e instanceof Stale)) status.textContent = e.message;
    }),
  );
  await load();
  return panel(`Logs of attempt ${attemptId}`, out, el("div", { class: "row-actions" }, more, status));
}

// ---- routing ----

async function route() {
  routeGen += 1;
  if (!sessionStorage.getItem(TOKEN_KEY)) {
    showTokenForm();
    return;
  }
  hideTokenForm();
  const parts = location.hash.replace(/^#\/?/, "").split("/").filter(Boolean);
  try {
    if (parts.length === 0) await workflowsView();
    else if (parts[0] === "workflows" && parts.length === 2) await workflowView(parts[1]);
    else if (parts[0] === "datasets" && parts.length === 1) await datasetsView();
    else if (parts[0] === "runs" && parts.length === 2) await runView(parts[1]);
    else if (parts[0] === "runs" && parts.length === 4 && parts[2] === "attempts") await runView(parts[1], parts[3]);
    else showError("There is no such page.");
  } catch (e) {
    if (!(e instanceof SignedOut || e instanceof Stale)) showError(e.message);
  }
}

$("token-form").addEventListener("submit", (event) => {
  event.preventDefault();
  const value = $("token-input").value.trim();
  $("token-input").value = "";
  if (!value) return;
  sessionStorage.setItem(TOKEN_KEY, value);
  route();
});

$("sign-out").addEventListener("click", () => {
  routeGen += 1;
  sessionStorage.removeItem(TOKEN_KEY);
  showTokenForm();
});

window.addEventListener("hashchange", route);
route();
