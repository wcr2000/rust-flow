//! Routing, authentication and the endpoint handlers.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard};

use rustflow_core::{
    DEFAULT_PROJECT, Json, ParsedTimestamp, UnixMillis, parse_timestamp, random_hex,
};
use rustflow_dag::{PipelineSpec, is_hook_task_id, load_pipeline};
use rustflow_scheduler::{
    BackfillReport, BackfillRequest, MAX_BACKFILL_RUNS, ParamInput, Resolution, ResumeOutcome,
    SchedulerError, backfill_schedule, create_manual_run_with_params, pause_dataset_trigger,
    pause_schedule, resolve_task, resume_dataset_trigger, resume_schedule, unserved_requirements,
};
use rustflow_storage::{
    AttemptRecord, CreatedRun, LATEST_SCHEMA_VERSION, MissedBatch, Role, RunRecord, Scope, Store,
    StoreError, TaskRecord, TokenAuditRecord, TokenLimits, TokenRecord, VariableRecord,
    WorkerRecord,
};

use crate::http::{Request, Response};
use crate::json::{Obj, array, push_str};
use crate::token::Token;
use crate::ui;

/// Default and largest page size for `GET /runs`.
const RUNS_DEFAULT_LIMIT: u32 = 50;
/// Default page size for logs.
const LOGS_DEFAULT_LIMIT: u32 = 200;
/// Default page size for token-management audit events.
const TOKEN_AUDIT_DEFAULT_LIMIT: u32 = 50;
/// Largest page size for any list.
const MAX_LIMIT: u32 = 1000;
/// Longest accepted `Idempotency-Key`.
const MAX_KEY_LEN: usize = 128;

/// Everything the API serves from: the store, the token and the loaded
/// pipelines (name → pipeline text). Shared between connection threads.
#[derive(Debug)]
pub struct ApiState {
    store: Mutex<Store>,
    token: Token,
    workflows: Mutex<BTreeMap<String, String>>,
}

impl ApiState {
    /// Serve from `store`, accepting `token`. Changes are recorded with the
    /// actor `api`.
    pub fn new(mut store: Store, token: Token) -> Self {
        store.set_actor("api");
        Self {
            store: Mutex::new(store),
            token,
            workflows: Mutex::new(BTreeMap::new()),
        }
    }

    /// Replace the loaded pipelines (name → pipeline text).
    pub fn set_workflows(&self, workflows: BTreeMap<String, String>) {
        *lock(&self.workflows) = workflows;
    }

    /// Run `f` with the store locked.
    pub fn with_store<R>(&self, f: impl FnOnce(&mut Store) -> R) -> R {
        f(&mut lock(&self.store))
    }

    fn workflow_text(&self, name: &str) -> Option<String> {
        lock(&self.workflows).get(name).cloned()
    }
}

/// Lock a mutex, using the data even if another thread panicked while
/// holding it: every change to the store is a transaction, so its state is
/// consistent either way.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// An error answer: status, stable code and a message without internal
/// details.
struct ApiError {
    status: u16,
    code: &'static str,
    message: String,
    extra_headers: Vec<(String, String)>,
}

impl ApiError {
    fn new(status: u16, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
            extra_headers: Vec::new(),
        }
    }
    fn bad(message: impl Into<String>) -> Self {
        Self::new(400, "invalid_request", message)
    }
    fn not_found(what: impl Into<String>) -> Self {
        Self::new(404, "not_found", format!("not found: {}", what.into()))
    }
    fn conflict(message: impl Into<String>) -> Self {
        Self::new(409, "conflict", message)
    }
    fn forbidden(message: impl Into<String>) -> Self {
        Self::new(403, "forbidden", message)
    }
}

impl From<StoreError> for ApiError {
    fn from(e: StoreError) -> Self {
        match e {
            StoreError::NotFound(what) => Self::not_found(what),
            StoreError::Invalid(why) => Self::bad(why),
            e @ (StoreError::Conflict(_)
            | StoreError::InvalidTransition { .. }
            | StoreError::AttemptsExhausted { .. }) => Self::conflict(e.to_string()),
            e if e.is_database_failure() => {
                Self::new(503, "unavailable", "the store is not available")
            }
            _ => Self::new(500, "internal", "internal error"),
        }
    }
}

impl From<SchedulerError> for ApiError {
    fn from(e: SchedulerError) -> Self {
        match e {
            SchedulerError::Store(s) => s.into(),
            SchedulerError::Pipeline(d) => Self::new(422, "invalid_pipeline", d.to_string()),
            SchedulerError::InvalidToken(_) => {
                Self::bad("Idempotency-Key must be 1-128 characters of [A-Za-z0-9._:-]")
            }
            SchedulerError::InvalidParams(why) => Self::new(422, "invalid_params", why),
            SchedulerError::InvalidBackfill(why) => Self::new(422, "invalid_backfill", why),
            _ => Self::new(500, "internal", "internal error"),
        }
    }
}

type ApiResult = Result<(u16, String), ApiError>;

fn safe_request_id(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_' || b == b'-')
}

/// Characters allowed in path segments and query values.
fn safe_value(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".-_:".contains(&b))
}

/// Answer one request. Pure apart from the store: the server and the tests
/// both call this.
pub fn handle(state: &ApiState, req: &Request, now: UnixMillis) -> Response {
    let request_id = match req.header("X-Request-Id") {
        Ok(Some(id)) if safe_request_id(id) => id.to_owned(),
        _ => random_hex(8),
    };
    let (path, query) = match req.target.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (req.target.as_str(), None),
    };
    // Dashboard files (RF-008) need no token: they hold no data, and every
    // call they make to the API carries the token.
    if let Some(asset) = ui::asset(path)
        && req.method == "GET"
        && query.is_none_or(str::is_empty)
    {
        let mut headers = vec![
            ("Content-Type".to_owned(), asset.content_type.to_owned()),
            ("X-Request-Id".to_owned(), request_id),
        ];
        headers.extend(
            ui::SECURITY_HEADERS
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned())),
        );
        return Response {
            status: 200,
            headers,
            body: asset.body.to_owned(),
        };
    }
    // Prometheus metrics (RF-131): plain text, behind the token like the API;
    // a scoped token also needs the `metrics` scope (RF-105 part 7, ADR-034).
    let result = if path == "/metrics" {
        let checked = authenticate(state, req, now)
            .and_then(|auth| check_scope(&auth, Scope::Metrics))
            .and_then(|()| only(req, "GET"))
            .and_then(|()| no_query(query));
        match checked {
            Ok(()) => {
                let body = state.with_store(|st| crate::metrics::render(st, now));
                return Response {
                    status: 200,
                    headers: vec![
                        (
                            "Content-Type".to_owned(),
                            "text/plain; version=0.0.4; charset=utf-8".to_owned(),
                        ),
                        ("X-Request-Id".to_owned(), request_id),
                        ("Cache-Control".to_owned(), "no-store".to_owned()),
                    ],
                    body,
                };
            }
            Err(e) => Err(e),
        }
    } else {
        dispatch(state, req, path, query, now)
    };
    let mut headers = vec![
        ("Content-Type".to_owned(), "application/json".to_owned()),
        ("X-Request-Id".to_owned(), request_id.clone()),
        ("Cache-Control".to_owned(), "no-store".to_owned()),
    ];
    match result {
        Ok((status, body)) => Response {
            status,
            headers,
            body,
        },
        Err(e) => {
            headers.extend(e.extra_headers);
            let body = Obj::new()
                .raw(
                    "error",
                    &Obj::new()
                        .str("code", e.code)
                        .str("message", &e.message)
                        .str("request_id", &request_id)
                        .finish(),
                )
                .finish();
            Response {
                status: e.status,
                headers,
                body,
            }
        }
    }
}

fn dispatch(
    state: &ApiState,
    req: &Request,
    path: &str,
    query: Option<&str>,
    now: UnixMillis,
) -> ApiResult {
    // A dashboard file asked for with another method or a query.
    if ui::asset(path).is_some() {
        only(req, "GET")?;
        no_query(query)?;
    }
    // Health checks and dashboard files are the only paths without a token.
    match path {
        "/api/v1/health/live" => {
            only(req, "GET")?;
            no_query(query)?;
            return Ok((200, "{\"status\":\"ok\"}".to_owned()));
        }
        "/api/v1/health/ready" => {
            only(req, "GET")?;
            no_query(query)?;
            // Ready means the schema is the one this build expects and the
            // run table answers a query.
            let ready = state.with_store(|st| {
                matches!(st.schema_version(), Ok(v) if v == LATEST_SCHEMA_VERSION)
                    && st.runs(None, 1).is_ok()
            });
            return if ready {
                Ok((200, "{\"status\":\"ok\"}".to_owned()))
            } else {
                Err(ApiError::new(
                    503,
                    "unavailable",
                    "the store is not available",
                ))
            };
        }
        _ => {}
    }
    let auth = authenticate(state, req, now)?;
    let role = auth.role;

    let segments: Vec<&str> = path.split('/').skip(1).collect();
    for s in &segments {
        // `[` and `]` appear in the IDs of mapped copies (RF-117).
        let ok = s
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:-[]".contains(&b));
        if !s.is_empty() && (!ok || *s == "." || *s == "..") {
            return Err(ApiError::bad(
                "path segments may contain only [A-Za-z0-9._:-] and the brackets of mapped copy IDs",
            ));
        }
    }
    let route = match segments.as_slice() {
        ["api", "v1", rest @ ..] => rest,
        _ => return Err(ApiError::not_found("no such endpoint")),
    };
    // Token management and the token audit trail need admin; other reads
    // need any role and other mutations need operator or admin (RF-105).
    let needed = if matches!(route, ["tokens", ..] | ["audit", ..]) {
        Role::Admin
    } else if req.method == "GET" {
        Role::Viewer
    } else {
        Role::Operator
    };
    if !role.allows(needed) {
        return Err(ApiError::forbidden(match needed {
            Role::Admin => "this endpoint needs an admin token",
            Role::Operator => "this action needs an operator or admin token",
            Role::Viewer => "this endpoint needs a valid token",
        }));
    }
    // A scoped token may call only its groups; the check runs after the role
    // check and before the handler's method and query validation (RF-105
    // part 7, ADR-034).
    if let Some(group) = route_group(route) {
        check_scope(&auth, group)?;
    }
    match route {
        ["workflows"] => {
            only(req, "GET")?;
            no_query(query)?;
            list_workflows(state, &auth)
        }
        ["workflows", name] => {
            only(req, "GET")?;
            no_query(query)?;
            get_workflow(state, name, &auth)
        }
        ["workflows", name, "runs"] => {
            only(req, "POST")?;
            no_query(query)?;
            create_run(state, req, name, &auth, now)
        }
        ["workflows", name, action @ ("pause" | "resume")] => {
            only(req, "POST")?;
            no_query(query)?;
            set_paused(state, name, *action == "pause", &auth, now)
        }
        ["workflows", name, "backfill"] => {
            only(req, "POST")?;
            no_query(query)?;
            backfill(state, req, name, &auth, now)
        }
        ["datasets"] => {
            only(req, "GET")?;
            no_query(query)?;
            list_datasets(state, &auth)
        }
        ["datasets", "events"] => {
            only(req, "POST")?;
            no_query(query)?;
            record_dataset_event(state, req, &auth, now)
        }
        ["workers", "unserved"] => {
            only(req, "GET")?;
            no_query(query)?;
            unserved_workers(state, now)
        }
        ["workers"] => {
            only(req, "GET")?;
            no_query(query)?;
            list_workers(state, now)
        }
        ["tokens"] => {
            no_query(query)?;
            match req.method.as_str() {
                "GET" => list_tokens(state),
                "POST" => create_token(state, req, now),
                _ => {
                    let mut e = ApiError::new(
                        405,
                        "method_not_allowed",
                        "this endpoint accepts GET and POST only",
                    );
                    e.extra_headers
                        .push(("Allow".to_owned(), "GET, POST".to_owned()));
                    Err(e)
                }
            }
        }
        ["tokens", name, "rotate"] => {
            only(req, "POST")?;
            no_query(query)?;
            rotate_token(state, req, name, now)
        }
        ["tokens", name] => {
            no_query(query)?;
            match req.method.as_str() {
                "DELETE" => revoke_token(state, name, now),
                "PATCH" => patch_token(state, req, name, now),
                _ => {
                    let mut e = ApiError::new(
                        405,
                        "method_not_allowed",
                        "this endpoint accepts DELETE and PATCH only",
                    );
                    e.extra_headers
                        .push(("Allow".to_owned(), "DELETE, PATCH".to_owned()));
                    Err(e)
                }
            }
        }
        ["audit", "tokens"] => {
            only(req, "GET")?;
            let q = Query::parse(query, &["name", "limit"])?;
            let limit = q.limit(TOKEN_AUDIT_DEFAULT_LIMIT)?;
            list_token_audit(state, q.get("name"), limit)
        }
        ["variables"] => {
            only(req, "GET")?;
            no_query(query)?;
            list_variables(state)
        }
        ["variables", name] => {
            no_query(query)?;
            match req.method.as_str() {
                "GET" => get_variable(state, name),
                "PUT" => set_variable(state, req, name, now),
                "DELETE" => delete_variable(state, name, now),
                _ => {
                    let mut e = ApiError::new(
                        405,
                        "method_not_allowed",
                        "this endpoint accepts GET, PUT and DELETE only",
                    );
                    e.extra_headers
                        .push(("Allow".to_owned(), "GET, PUT, DELETE".to_owned()));
                    Err(e)
                }
            }
        }
        ["runs"] => {
            only(req, "GET")?;
            let q = Query::parse(query, &["workflow", "limit"])?;
            let limit = q.limit(RUNS_DEFAULT_LIMIT)?;
            list_runs(state, q.get("workflow"), limit, &auth)
        }
        ["runs", id] => {
            only(req, "GET")?;
            no_query(query)?;
            get_run_detail(state, id, &auth)
        }
        ["runs", id, "graph"] => {
            only(req, "GET")?;
            no_query(query)?;
            run_graph(state, id, &auth)
        }
        ["runs", id, "tasks"] => {
            only(req, "GET")?;
            no_query(query)?;
            list_tasks(state, id, &auth)
        }
        ["runs", id, "tasks", task, "output"] => {
            only(req, "GET")?;
            no_query(query)?;
            task_output(state, id, task, &auth)
        }
        ["runs", id, "cancel"] => {
            only(req, "POST")?;
            no_query(query)?;
            cancel_run(state, id, now, &auth)
        }
        ["runs", id, "tasks", task, action] if Resolution::parse(action).is_some() => {
            only(req, "POST")?;
            no_query(query)?;
            let resolution =
                Resolution::parse(action).ok_or_else(|| ApiError::not_found("action"))?;
            decide(state, id, task, resolution, now, &auth)
        }
        ["attempts", id, "logs"] => {
            only(req, "GET")?;
            let q = Query::parse(query, &["after", "limit"])?;
            let attempt: i64 = id
                .parse()
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(|| ApiError::bad("attempt ID must be a positive integer"))?;
            let after = match q.get("after") {
                None => None,
                Some(v) => Some(
                    v.parse::<u32>()
                        .map_err(|_| ApiError::bad("after must be a non-negative integer"))?,
                ),
            };
            let limit = q.limit(LOGS_DEFAULT_LIMIT)?;
            logs(state, attempt, after, limit, &auth)
        }
        _ => Err(ApiError::not_found("no such endpoint")),
    }
}

/// The caller a request authenticated as: its role, for a named token created
/// with scopes the API groups it may call (RF-105 part 7, ADR-034) and for a
/// named token created with projects the projects it may reach (part 8,
/// ADR-035).
struct Auth {
    role: Role,
    scopes: Option<Vec<Scope>>,
    projects: Option<Vec<String>>,
}

impl Auth {
    /// Whether this token reaches `project`; an unrestricted token (the
    /// bootstrap token, a token without a projects allowlist) reaches all.
    fn allows_project(&self, project: &str) -> bool {
        self.projects
            .as_deref()
            .is_none_or(|allowed| allowed.iter().any(|p| p == project))
    }
}

fn authenticate(state: &ApiState, req: &Request, now: UnixMillis) -> Result<Auth, ApiError> {
    let candidate = match req.header("Authorization") {
        Ok(Some(value)) => match value.split_once(' ') {
            Some((scheme, token)) if scheme.eq_ignore_ascii_case("bearer") => Some(token),
            _ => None,
        },
        _ => None,
    };
    let Some(candidate) = candidate else {
        return Err(unauthorized());
    };
    // The bootstrap token (`--token-file` / `RUSTFLOW_API_TOKEN`) always
    // acts as admin and is not stored in the token table; it is unscoped.
    if state.token.matches(candidate) {
        return Ok(Auth {
            role: Role::Admin,
            scopes: None,
            projects: None,
        });
    }
    match state.with_store(|st| st.token_for_bearer(candidate, now))? {
        Some(record) => Ok(Auth {
            role: record.role,
            scopes: record.scopes,
            projects: record.projects,
        }),
        None => Err(unauthorized()),
    }
}

/// The API group a route belongs to (RF-105 part 7, ADR-034); `None` for a
/// path that matches no group or route.
fn route_group(route: &[&str]) -> Option<Scope> {
    match route {
        ["workflows", ..] => Some(Scope::Workflows),
        ["runs", ..] | ["attempts", _, "logs"] => Some(Scope::Runs),
        ["variables", ..] => Some(Scope::Variables),
        ["datasets", ..] => Some(Scope::Datasets),
        ["workers", ..] => Some(Scope::Workers),
        ["tokens", ..] | ["audit", "tokens"] => Some(Scope::Tokens),
        _ => None,
    }
}

/// Refuse a scoped token outside its groups; an unscoped token keeps its
/// role's full access.
fn check_scope(auth: &Auth, group: Scope) -> Result<(), ApiError> {
    let Some(scopes) = auth.scopes.as_deref() else {
        return Ok(());
    };
    if scopes.contains(&group) {
        Ok(())
    } else {
        Err(ApiError::forbidden(format!(
            "this token's scopes do not allow {}",
            group.as_str()
        )))
    }
}

/// Refuse a token whose projects allowlist omits `project`; a known record
/// outside the allowlist is `403 forbidden` naming its project (RF-105
/// part 8, ADR-035).
fn check_project(auth: &Auth, project: &str) -> Result<(), ApiError> {
    if auth.allows_project(project) {
        Ok(())
    } else {
        Err(ApiError::forbidden(format!(
            "this token's projects do not allow {project}"
        )))
    }
}

/// Refuse a token whose projects allowlist omits the project of the run
/// `id`; an unknown run is left to the handler's own `404` (RF-105 part 8,
/// ADR-035).
fn check_run_project(state: &ApiState, auth: &Auth, id: &str) -> Result<(), ApiError> {
    match state.with_store(|st| st.run_project(id))? {
        Some(project) => check_project(auth, &project),
        None => Ok(()),
    }
}

/// Refuse a token whose projects allowlist omits the project of the run
/// the attempt `attempt` belongs to; an unknown attempt is left to the
/// handler's own `404` (RF-105 part 8, ADR-035).
fn check_attempt_project(state: &ApiState, auth: &Auth, attempt: i64) -> Result<(), ApiError> {
    let run_id = state.with_store(|st| st.attempt(attempt).map(|found| found.map(|a| a.run_id)))?;
    let Some(run_id) = run_id else {
        return Ok(());
    };
    check_run_project(state, auth, &run_id)
}

/// The project of the workflow `name` names: the loaded pipeline's label,
/// or the newest stored version's when the pipeline is not loaded; `None`
/// when the name is unknown.
fn workflow_project(state: &ApiState, name: &str) -> Option<String> {
    if let Some(spec) = state
        .workflow_text(name)
        .and_then(|text| load_pipeline(&text).ok())
    {
        return Some(spec.project);
    }
    state
        .with_store(|st| st.workflow_project(name))
        .ok()
        .flatten()
}

fn unauthorized() -> ApiError {
    let mut e = ApiError::new(401, "unauthorized", "a valid bearer token is required");
    e.extra_headers
        .push(("WWW-Authenticate".to_owned(), "Bearer".to_owned()));
    e
}

fn only(req: &Request, method: &'static str) -> Result<(), ApiError> {
    if req.method == method {
        Ok(())
    } else {
        let mut e = ApiError::new(
            405,
            "method_not_allowed",
            format!("this endpoint accepts {method} only"),
        );
        e.extra_headers
            .push(("Allow".to_owned(), method.to_owned()));
        Err(e)
    }
}

fn no_query(query: Option<&str>) -> Result<(), ApiError> {
    Query::parse(query, &[]).map(|_| ())
}

/// Validated query parameters.
struct Query<'a>(Vec<(&'a str, &'a str)>);

impl<'a> Query<'a> {
    fn parse(query: Option<&'a str>, allowed: &[&str]) -> Result<Self, ApiError> {
        let mut out: Vec<(&str, &str)> = Vec::new();
        let Some(q) = query else {
            return Ok(Self(out));
        };
        if q.is_empty() {
            return Ok(Self(out));
        }
        for pair in q.split('&') {
            let (k, v) = pair
                .split_once('=')
                .ok_or_else(|| ApiError::bad("query parameters must be NAME=VALUE"))?;
            if !allowed.contains(&k) {
                return Err(ApiError::bad("unknown query parameter"));
            }
            if out.iter().any(|(seen, _)| *seen == k) {
                return Err(ApiError::bad("query parameter given more than once"));
            }
            if !safe_value(v) {
                return Err(ApiError::bad(
                    "query values may contain only [A-Za-z0-9._:-]",
                ));
            }
            out.push((k, v));
        }
        Ok(Self(out))
    }

    fn get(&self, k: &str) -> Option<&'a str> {
        self.0.iter().find(|(name, _)| *name == k).map(|(_, v)| *v)
    }

    fn limit(&self, default: u32) -> Result<u32, ApiError> {
        match self.get("limit") {
            None => Ok(default),
            Some(v) => v
                .parse::<u32>()
                .ok()
                .filter(|n| (1..=MAX_LIMIT).contains(n))
                .ok_or_else(|| ApiError::bad("limit must be an integer from 1 to 1000")),
        }
    }
}

// ---- handlers ----

/// Loaded pipelines in the token's projects (all of them for an unrestricted
/// token), each carrying its `project` after `name` (RF-105 part 8, ADR-035).
fn list_workflows(state: &ApiState, auth: &Auth) -> ApiResult {
    let loaded = lock(&state.workflows).clone();
    let mut items = Vec::new();
    for (name, text) in &loaded {
        let Ok(spec) = load_pipeline(text) else {
            continue;
        };
        if !auth.allows_project(&spec.project) {
            continue;
        }
        items.push(workflow_obj(state, name, &spec)?.finish());
    }
    Ok((200, Obj::new().raw("workflows", &array(items)).finish()))
}

/// Name, project, task count, schedule, time zone and paused flag of a
/// workflow.
fn workflow_obj(state: &ApiState, name: &str, spec: &PipelineSpec) -> Result<Obj, ApiError> {
    let schedule = spec.schedule.as_deref();
    let timezone = schedule.map(|_| spec.timezone.as_deref().unwrap_or("UTC"));
    let (sched, consumer) = state.with_store(|st| -> Result<_, StoreError> {
        Ok((st.schedule(name)?, st.consumer(name)?))
    })?;
    let paused = sched.is_some_and(|s| s.paused) || consumer.is_some_and(|c| c.paused);
    let trigger = spec.trigger.as_ref().map_or_else(
        || "null".to_owned(),
        |t| {
            Obj::new()
                .raw("datasets", &array(t.datasets.iter().map(|d| json_str(d))))
                .str("mode", t.mode.as_str())
                .finish()
        },
    );
    Ok(Obj::new()
        .str("name", name)
        .str("project", &spec.project)
        .int("tasks", i64::try_from(spec.tasks.len()).unwrap_or(i64::MAX))
        .opt_str("schedule", schedule)
        .opt_str("timezone", timezone)
        .raw("trigger", &trigger)
        .bool("paused", paused))
}

fn json_str(s: &str) -> String {
    let mut out = String::new();
    crate::json::push_str(&mut out, s);
    out
}

/// Datasets with their latest event, and dataset-triggered pipelines with
/// the datasets updated since their last run (RF-121). A token restricted to
/// some projects sees only the events produced in those projects plus
/// external events, and only the triggers of those projects (RF-105 part 8,
/// ADR-035); an unrestricted token sees everything.
fn list_datasets(state: &ApiState, auth: &Auth) -> ApiResult {
    let body = state.with_store(|st| -> Result<String, ApiError> {
        let visible = match auth.projects.as_deref() {
            None => st.datasets()?,
            Some(projects) => st.datasets_in_projects(projects)?,
        };
        let datasets = visible.into_iter().map(|d| {
            Obj::new()
                .str("name", &d.name)
                .int("events", i64::try_from(d.events).unwrap_or(i64::MAX))
                .raw(
                    "last",
                    &Obj::new()
                        .int("event_id", d.last.event_id)
                        .opt_str("workflow", d.last.workflow.as_deref())
                        .opt_str("run_id", d.last.run_id.as_deref())
                        .opt_str("task_id", d.last.task_id.as_deref())
                        .time("at", d.last.created_at)
                        .finish(),
                )
                .finish()
        });
        let datasets: Vec<String> = datasets.collect();
        let mut triggers = Vec::new();
        for c in st.consumers()? {
            // A trigger's project is the one on its own version's snapshot.
            let project = load_pipeline(&c.snapshot)
                .map_or_else(|_| DEFAULT_PROJECT.to_owned(), |spec| spec.project);
            if !auth.allows_project(&project) {
                continue;
            }
            let updated = st.dataset_updates(&c.datasets, c.cursor)?;
            triggers.push(
                Obj::new()
                    .str("workflow", &c.workflow)
                    .raw("datasets", &array(c.datasets.iter().map(|d| json_str(d))))
                    .str("mode", c.mode.as_str())
                    .bool("paused", c.paused)
                    .int("cursor", c.cursor)
                    .raw(
                        "updated",
                        &array(updated.iter().map(|u| json_str(&u.dataset))),
                    )
                    .finish(),
            );
        }
        Ok(Obj::new()
            .raw("datasets", &array(datasets))
            .raw("triggers", &array(triggers))
            .finish())
    })?;
    Ok((200, body))
}

/// Record a dataset event from outside RustFlow (RF-121, ADR-017). The body
/// is a JSON object whose only field is `dataset`; the event has no
/// producing pipeline, run or task. A token restricted to some projects is
/// refused (RF-105 part 8, ADR-035): one event can start workflows in any
/// project.
fn record_dataset_event(
    state: &ApiState,
    req: &Request,
    auth: &Auth,
    now: UnixMillis,
) -> ApiResult {
    if auth.projects.is_some() {
        return Err(ApiError::forbidden(
            "this token's projects do not allow dataset events",
        ));
    }
    let body = std::str::from_utf8(&req.body)
        .map_err(|_| ApiError::bad("the request body is not UTF-8"))?;
    let doc = Json::parse(body).map_err(|e| ApiError::bad(format!("request body: {e}")))?;
    let Json::Object(members) = &doc else {
        return Err(ApiError::bad("the request body must be a JSON object"));
    };
    if let Some((k, _)) = members.iter().find(|(k, _)| k.as_str() != "dataset") {
        return Err(ApiError::bad(format!(
            "unknown field `{k}` in the request body; expected `dataset`"
        )));
    }
    let dataset = match doc.get("dataset") {
        Some(Json::String(s)) => s.clone(),
        Some(_) => return Err(ApiError::bad("`dataset` must be a string")),
        None => return Err(ApiError::bad("`dataset` is required")),
    };
    let event = state.with_store(|st| st.record_external_dataset_event(&dataset, now))?;
    Ok((
        201,
        Obj::new()
            .int("event_id", event.event_id)
            .str("dataset", &event.dataset)
            .opt_str("workflow", event.workflow.as_deref())
            .opt_str("run_id", event.run_id.as_deref())
            .opt_str("task_id", event.task_id.as_deref())
            .time("at", event.created_at)
            .finish(),
    ))
}

/// Every named API token (RF-105), by name; never a value or hash.
fn list_tokens(state: &ApiState) -> ApiResult {
    let tokens = state.with_store(|st| st.tokens())?;
    let items = tokens.iter().map(token_json);
    Ok((200, Obj::new().raw("tokens", &array(items)).finish()))
}

fn token_json(t: &TokenRecord) -> String {
    Obj::new()
        .str("name", &t.name)
        .str("role", t.role.as_str())
        .raw("scopes", &scopes_json(t.scopes.as_deref()))
        .raw("projects", &projects_json(t.projects.as_deref()))
        .time("created_at", t.created_at)
        .opt_time("expires_at", t.expires_at)
        .opt_time("revoked_at", t.revoked_at)
        .finish()
}

/// A token's projects as JSON: `null` when the token reaches every project,
/// otherwise the sorted project names (RF-105 part 8, ADR-035).
fn projects_json(projects: Option<&[String]>) -> String {
    match projects {
        None => "null".to_owned(),
        Some(projects) => {
            let mut names: Vec<String> = projects
                .iter()
                .map(|project| format!("\"{}\"", project.escape_default()))
                .collect();
            names.sort();
            array(names)
        }
    }
}

/// A token's scopes as JSON: `null` when unscoped, otherwise the sorted
/// scope names (RF-105 part 7, ADR-034).
fn scopes_json(scopes: Option<&[Scope]>) -> String {
    match scopes {
        None => "null".to_owned(),
        Some(scopes) => {
            let mut names: Vec<String> = scopes
                .iter()
                .map(|scope| format!("\"{}\"", scope.as_str()))
                .collect();
            names.sort();
            array(names)
        }
    }
}

fn create_token(state: &ApiState, req: &Request, now: UnixMillis) -> ApiResult {
    let body = std::str::from_utf8(&req.body)
        .map_err(|_| ApiError::bad("the request body is not UTF-8"))?;
    let doc = Json::parse(body).map_err(|e| ApiError::bad(format!("request body: {e}")))?;
    let Json::Object(members) = &doc else {
        return Err(ApiError::bad("the request body must be a JSON object"));
    };
    if let Some((k, _)) = members.iter().find(|(k, _)| {
        !matches!(
            k.as_str(),
            "name" | "role" | "expires_at" | "scopes" | "projects"
        )
    }) {
        return Err(ApiError::bad(format!(
            "unknown field `{k}` in the request body; expected `name`, `role`, `expires_at`, `scopes` and `projects`"
        )));
    }
    let name = match doc.get("name") {
        Some(Json::String(s)) => s.clone(),
        Some(_) => return Err(ApiError::bad("`name` must be a string")),
        None => return Err(ApiError::bad("`name` is required")),
    };
    let role = match doc.get("role") {
        Some(Json::String(s)) => Role::parse(s)
            .ok_or_else(|| ApiError::bad("`role` must be `admin`, `operator` or `viewer`"))?,
        Some(_) => return Err(ApiError::bad("`role` must be a string")),
        None => return Err(ApiError::bad("`role` is required")),
    };
    let expires_at = match doc.get("expires_at") {
        None | Some(Json::Null) => None,
        Some(Json::String(s)) => match parse_timestamp(s) {
            Some(ParsedTimestamp::Instant(at)) => Some(at),
            _ => {
                return Err(ApiError::bad(
                    "`expires_at` must be an RFC 3339 timestamp with a `Z` or `±HH:MM` offset",
                ));
            }
        },
        Some(_) => {
            return Err(ApiError::bad(
                "`expires_at` must be a string (an RFC 3339 timestamp) or null",
            ));
        }
    };
    let scopes = match doc.get("scopes") {
        None | Some(Json::Null) => None,
        Some(Json::Array(items)) => {
            let mut parsed = Vec::with_capacity(items.len());
            for item in items {
                let Json::String(name) = item else {
                    return Err(ApiError::bad(
                        "`scopes` must be an array of scope names, not other values",
                    ));
                };
                let scope = Scope::parse(name).ok_or_else(|| {
                    ApiError::bad(format!(
                        "`scopes` names an unknown scope `{name}`; expected `workflows`, `runs`, `variables`, `datasets`, `workers`, `tokens` or `metrics`"
                    ))
                })?;
                if parsed.contains(&scope) {
                    return Err(ApiError::bad(format!(
                        "`scopes` repeats the scope `{name}`"
                    )));
                }
                parsed.push(scope);
            }
            if parsed.is_empty() {
                return Err(ApiError::bad(
                    "`scopes` must name at least one scope when present",
                ));
            }
            Some(parsed)
        }
        Some(_) => {
            return Err(ApiError::bad(
                "`scopes` must be an array of scope names or null",
            ));
        }
    };
    let projects = match doc.get("projects") {
        None | Some(Json::Null) => None,
        Some(Json::Array(items)) => {
            let mut parsed: Vec<String> = Vec::with_capacity(items.len());
            for item in items {
                let Json::String(name) = item else {
                    return Err(ApiError::bad(
                        "`projects` must be an array of project names, not other values",
                    ));
                };
                if !rustflow_core::is_project_name(name) {
                    return Err(ApiError::bad(format!(
                        "`projects` names an invalid project `{name}`; expected 1 to {} characters of A-Z, a-z, 0-9, `_` or `-`",
                        rustflow_core::MAX_PROJECT_NAME_LEN
                    )));
                }
                if parsed.contains(name) {
                    return Err(ApiError::bad(format!(
                        "`projects` repeats the project `{name}`"
                    )));
                }
                parsed.push(name.clone());
            }
            if parsed.is_empty() {
                return Err(ApiError::bad(
                    "`projects` must name at least one project when present",
                ));
            }
            Some(parsed)
        }
        Some(_) => {
            return Err(ApiError::bad(
                "`projects` must be an array of project names or null",
            ));
        }
    };
    let value =
        Token::generate().map_err(|_| ApiError::new(500, "internal", "cannot generate a token"))?;
    let limits = TokenLimits {
        scopes: scopes.as_deref(),
        projects: projects.as_deref(),
    };
    let record = state.with_store(|st| {
        st.create_token_with_limits(&name, role, value.expose(), expires_at, limits, now)
    })?;
    Ok((
        201,
        Obj::new()
            .str("name", &record.name)
            .str("role", record.role.as_str())
            .raw("scopes", &scopes_json(record.scopes.as_deref()))
            .raw("projects", &projects_json(record.projects.as_deref()))
            .str("token", value.expose())
            .time("created_at", record.created_at)
            .opt_time("expires_at", record.expires_at)
            .finish(),
    ))
}

/// Replace a token's value and expiry under the same name (RF-105 part 4,
/// ADR-026). The body is optional: an empty body or `{}` rotated it without
/// an expiry; otherwise it is a JSON object with only `expires_at`. Only
/// the response carries the new value.
fn rotate_token(state: &ApiState, req: &Request, name: &str, now: UnixMillis) -> ApiResult {
    let body = std::str::from_utf8(&req.body)
        .map_err(|_| ApiError::bad("the request body is not UTF-8"))?
        .trim();
    let expires_at = if body.is_empty() {
        None
    } else {
        let doc = Json::parse(body).map_err(|e| ApiError::bad(format!("request body: {e}")))?;
        let Json::Object(members) = &doc else {
            return Err(ApiError::bad("the request body must be a JSON object"));
        };
        if let Some((k, _)) = members
            .iter()
            .find(|(k, _)| !matches!(k.as_str(), "expires_at"))
        {
            return Err(ApiError::bad(format!(
                "unknown field `{k}` in the request body; expected `expires_at`"
            )));
        }
        match doc.get("expires_at") {
            None | Some(Json::Null) => None,
            Some(Json::String(s)) => match parse_timestamp(s) {
                Some(ParsedTimestamp::Instant(at)) => Some(at),
                _ => {
                    return Err(ApiError::bad(
                        "`expires_at` must be an RFC 3339 timestamp with a `Z` or `±HH:MM` offset",
                    ));
                }
            },
            Some(_) => {
                return Err(ApiError::bad(
                    "`expires_at` must be a string (an RFC 3339 timestamp) or null",
                ));
            }
        }
    };
    let value =
        Token::generate().map_err(|_| ApiError::new(500, "internal", "cannot generate a token"))?;
    match state.with_store(|st| st.rotate_token(name, value.expose(), expires_at, now))? {
        Some(record) => Ok((
            200,
            Obj::new()
                .str("name", &record.name)
                .str("role", record.role.as_str())
                .raw("scopes", &scopes_json(record.scopes.as_deref()))
                .raw("projects", &projects_json(record.projects.as_deref()))
                .str("token", value.expose())
                .time("created_at", record.created_at)
                .opt_time("expires_at", record.expires_at)
                .time("rotated_at", now)
                .finish(),
        )),
        None => Err(ApiError::not_found(format!("token `{name}`"))),
    }
}

/// Change what a named token is called or may do in place (RF-105 parts 5 and
/// 6, ADR-029, ADR-031). The body is a JSON object with `role` or `name`; the
/// token's value, expiry and creation time stay. Setting the role it already
/// has or the name it already has writes nothing.
fn patch_token(state: &ApiState, req: &Request, name: &str, now: UnixMillis) -> ApiResult {
    let body = std::str::from_utf8(&req.body)
        .map_err(|_| ApiError::bad("the request body is not UTF-8"))?;
    let doc = Json::parse(body).map_err(|e| ApiError::bad(format!("request body: {e}")))?;
    let Json::Object(members) = &doc else {
        return Err(ApiError::bad("the request body must be a JSON object"));
    };
    if let Some((k, _)) = members
        .iter()
        .find(|(k, _)| !matches!(k.as_str(), "role" | "name"))
    {
        return Err(ApiError::bad(format!(
            "unknown field `{k}` in the request body; expected `role` or `name`"
        )));
    }
    let has_role = members.iter().any(|(k, _)| k == "role");
    let has_name = members.iter().any(|(k, _)| k == "name");
    match (has_role, has_name) {
        (true, true) => Err(ApiError::bad(
            "the request body takes `role` or `name`, not both",
        )),
        (false, false) => Err(ApiError::bad("`role` or `name` is required")),
        (true, false) => {
            let role = match doc.get("role") {
                Some(Json::String(s)) => Role::parse(s).ok_or_else(|| {
                    ApiError::bad("`role` must be `admin`, `operator` or `viewer`")
                })?,
                Some(_) => return Err(ApiError::bad("`role` must be a string")),
                None => return Err(ApiError::bad("`role` is required")),
            };
            match state.with_store(|st| st.set_token_role(name, role, now))? {
                Some(record) => Ok((200, token_json(&record))),
                None => Err(ApiError::not_found(format!("token `{name}`"))),
            }
        }
        (false, true) => {
            let new_name = match doc.get("name") {
                Some(Json::String(s)) => s.clone(),
                Some(_) => return Err(ApiError::bad("`name` must be a string")),
                None => return Err(ApiError::bad("`name` is required")),
            };
            match state.with_store(|st| st.rename_token(name, &new_name, now))? {
                Some(record) => Ok((200, token_json(&record))),
                None => Err(ApiError::not_found(format!("token `{name}`"))),
            }
        }
    }
}

fn revoke_token(state: &ApiState, name: &str, now: UnixMillis) -> ApiResult {
    match state.with_store(|st| st.revoke_token(name, now))? {
        Some(record) => Ok((
            200,
            Obj::new()
                .str("name", &record.name)
                .bool("revoked", true)
                .time("revoked_at", record.revoked_at.unwrap_or(record.created_at))
                .finish(),
        )),
        None => Err(ApiError::not_found(format!("token `{name}`"))),
    }
}

/// Token-management audit events (RF-105 part 3), oldest first, for one
/// token or every token when `name` is `None`; never a value or hash.
fn list_token_audit(state: &ApiState, name: Option<&str>, limit: u32) -> ApiResult {
    let events = state.with_store(|st| st.token_audit(name, limit))?;
    let items = events.iter().map(token_audit_json);
    Ok((200, Obj::new().raw("events", &array(items)).finish()))
}

fn token_audit_json(e: &TokenAuditRecord) -> String {
    Obj::new()
        .int("id", e.id)
        .str("name", &e.name)
        .str("action", e.action.as_str())
        .time("at", e.at)
        .str("actor", &e.actor)
        .str("role", e.role.as_str())
        .opt_time("expires_at", e.expires_at)
        .finish()
}

/// Standing workers (RF-113, ADR-016): every registered worker with its
/// pools, bundle label (ADR-021), slots and when it was last heard; `stale`
/// marks a worker nothing has been heard from for more than
/// `WORKER_STALE_AFTER_MS`.
fn list_workers(state: &ApiState, now: UnixMillis) -> ApiResult {
    let workers = state.with_store(|st| st.workers())?;
    let items = workers.iter().map(|w| worker_json(w, now));
    Ok((200, Obj::new().raw("workers", &array(items)).finish()))
}

/// Ready tasks no live worker serves (RF-113, ADR-024): the pool and bundle
/// each group needs and how many ready tasks wait on it, ordered by pool and
/// then bundle with no bundle first.
fn unserved_workers(state: &ApiState, now: UnixMillis) -> ApiResult {
    let unserved = state.with_store(|st| unserved_requirements(st, now))?;
    let items = unserved.iter().map(|u| {
        Obj::new()
            .str("pool", &u.pool)
            .opt_str("bundle", u.bundle.as_deref())
            .int(
                "ready_tasks",
                i64::try_from(u.ready_tasks).unwrap_or(i64::MAX),
            )
            .finish()
    });
    Ok((200, Obj::new().raw("unserved", &array(items)).finish()))
}

fn worker_json(w: &WorkerRecord, now: UnixMillis) -> String {
    let pools = array(w.pools.iter().map(|p| {
        let mut s = String::new();
        push_str(&mut s, p);
        s
    }));
    Obj::new()
        .str("worker_id", &w.worker_id)
        .raw("pools", &pools)
        .opt_str("bundle", w.bundle.as_deref())
        .int("slots", i64::from(w.slots))
        .time("started_at", w.started_at)
        .time("last_seen_at", w.last_seen_at)
        .bool("stale", w.is_stale(now))
        .finish()
}

/// Every stored variable (RF-116 part 3), by name. Variables are
/// non-secret, so values are returned in full.
fn list_variables(state: &ApiState) -> ApiResult {
    let vars = state.with_store(|st| st.variables())?;
    let items = vars.iter().map(variable_json);
    Ok((200, Obj::new().raw("variables", &array(items)).finish()))
}

fn variable_json(v: &VariableRecord) -> String {
    Obj::new()
        .str("name", &v.name)
        .str("value", &v.value)
        .time("updated_at", v.updated_at)
        .opt_time("last_used_at", v.last_used_at)
        .finish()
}

fn get_variable(state: &ApiState, name: &str) -> ApiResult {
    match state.with_store(|st| st.variable(name))? {
        Some(v) => Ok((200, variable_json(&v))),
        None => Err(ApiError::not_found(format!("variable `{name}`"))),
    }
}

fn set_variable(state: &ApiState, req: &Request, name: &str, now: UnixMillis) -> ApiResult {
    let body = std::str::from_utf8(&req.body)
        .map_err(|_| ApiError::bad("the request body is not UTF-8"))?;
    let doc = Json::parse(body).map_err(|e| ApiError::bad(format!("request body: {e}")))?;
    let Json::Object(members) = &doc else {
        return Err(ApiError::bad("the request body must be a JSON object"));
    };
    if let Some((k, _)) = members.iter().find(|(k, _)| k != "value") {
        return Err(ApiError::bad(format!(
            "unknown field `{k}` in the request body; expected `value`"
        )));
    }
    let value = match doc.get("value") {
        Some(Json::String(s)) => s.clone(),
        Some(_) => return Err(ApiError::bad("`value` must be a string")),
        None => return Err(ApiError::bad("`value` is required")),
    };
    let v = state.with_store(|st| st.set_variable(name, &value, now))?;
    Ok((200, variable_json(&v)))
}

fn delete_variable(state: &ApiState, name: &str, now: UnixMillis) -> ApiResult {
    if state.with_store(|st| st.delete_variable(name, now))? {
        Ok((
            200,
            Obj::new().str("name", name).bool("deleted", true).finish(),
        ))
    } else {
        Err(ApiError::not_found(format!("variable `{name}`")))
    }
}

fn get_workflow(state: &ApiState, name: &str, auth: &Auth) -> ApiResult {
    let spec = state
        .workflow_text(name)
        .and_then(|text| load_pipeline(&text).ok())
        .ok_or_else(|| ApiError::not_found(format!("workflow `{name}`")))?;
    check_project(auth, &spec.project)?;
    let body = workflow_obj(state, name, &spec)?
        .raw("graph", &graph_json(&spec))
        .finish();
    Ok((200, body))
}

fn run_graph(state: &ApiState, id: &str, auth: &Auth) -> ApiResult {
    check_run_project(state, auth, id)?;
    let (run, snapshot) = state.with_store(|st| -> Result<_, ApiError> {
        let run = st
            .run(id)?
            .ok_or_else(|| ApiError::not_found(format!("run `{id}`")))?;
        Ok((run, st.snapshot(id)?))
    })?;
    let spec = snapshot
        .and_then(|text| load_pipeline(&text).ok())
        .ok_or_else(|| {
            ApiError::new(
                500,
                "internal",
                "the run's pipeline snapshot could not be read",
            )
        })?;
    Ok((
        200,
        Obj::new()
            .str("run_id", &run.run_id)
            .str("workflow", &run.workflow)
            .raw("graph", &graph_json(&spec))
            .finish(),
    ))
}

fn create_run(
    state: &ApiState,
    req: &Request,
    name: &str,
    auth: &Auth,
    now: UnixMillis,
) -> ApiResult {
    let text = state
        .workflow_text(name)
        .ok_or_else(|| ApiError::not_found(format!("workflow `{name}`")))?;
    // A token restricted to some projects starts nothing outside them
    // (RF-105 part 8, ADR-035); an unreadable pipeline keeps its own error.
    if let Ok(spec) = load_pipeline(&text) {
        check_project(auth, &spec.project)?;
    }
    let key = match req.header("Idempotency-Key") {
        Err(()) => return Err(ApiError::bad("Idempotency-Key sent more than once")),
        Ok(None) => None,
        Ok(Some(k)) => {
            if k.len() > MAX_KEY_LEN || !safe_value(k) {
                return Err(ApiError::bad(
                    "Idempotency-Key must be 1-128 characters of [A-Za-z0-9._:-]",
                ));
            }
            Some(k)
        }
    };
    // Optional body: {"params": {...}} (RF-119).
    let params = if req.body.iter().all(u8::is_ascii_whitespace) {
        None
    } else {
        let body = std::str::from_utf8(&req.body)
            .map_err(|_| ApiError::bad("the request body is not UTF-8"))?;
        let doc = Json::parse(body).map_err(|e| ApiError::bad(format!("request body: {e}")))?;
        let Json::Object(members) = &doc else {
            return Err(ApiError::bad("the request body must be a JSON object"));
        };
        if let Some((k, _)) = members.iter().find(|(k, _)| k != "params") {
            return Err(ApiError::bad(format!(
                "unknown field `{k}` in the request body; expected `params`"
            )));
        }
        // `"params": null` means the defaults, like no `params` at all.
        doc.get("params").filter(|p| **p != Json::Null).cloned()
    };
    let (status, run) = state.with_store(|st| -> Result<_, ApiError> {
        let input = match &params {
            Some(p) => ParamInput::Json(p),
            None => ParamInput::None,
        };
        let created = create_manual_run_with_params(st, &text, key, input, now)?;
        let status = match created {
            CreatedRun::Created(_) => 201,
            CreatedRun::Existing(_) => 200,
        };
        let run = st
            .run(created.run_id())?
            .ok_or_else(|| ApiError::new(500, "internal", "internal error"))?;
        Ok((status, run))
    })?;
    Ok((status, run_json(&run)))
}

fn set_paused(
    state: &ApiState,
    name: &str,
    pause: bool,
    auth: &Auth,
    now: UnixMillis,
) -> ApiResult {
    if let Some(project) = workflow_project(state, name) {
        check_project(auth, &project)?;
    }
    let body = state.with_store(|st| -> Result<String, ApiError> {
        // A dataset trigger (RF-121) is paused and resumed with the
        // schedule; a pipeline may have either or both.
        let trigger_changed = if st.consumer(name)?.is_some() {
            Some(if pause {
                pause_dataset_trigger(st, name, now)?
            } else {
                resume_dataset_trigger(st, name, now)?
            })
        } else {
            None
        };
        if let Some(changed) = trigger_changed
            && st.schedule(name)?.is_none()
        {
            let obj = Obj::new()
                .str("workflow", name)
                .bool("paused", pause)
                .bool("changed", changed);
            return Ok(if pause {
                obj
            } else {
                obj.raw("missed", "null")
            }
            .finish());
        }
        let trigger_changed = trigger_changed.unwrap_or(false);
        if pause {
            let changed = pause_schedule(st, name, now)? || trigger_changed;
            Ok(Obj::new()
                .str("workflow", name)
                .bool("paused", true)
                .bool("changed", changed)
                .finish())
        } else {
            let (changed, missed) = match resume_schedule(st, name, now)? {
                ResumeOutcome::NotPaused => (trigger_changed, None),
                ResumeOutcome::Resumed(m) => (true, m),
            };
            let missed = missed.map_or_else(|| "null".to_owned(), |m| missed_json(&m));
            Ok(Obj::new()
                .str("workflow", name)
                .bool("paused", false)
                .bool("changed", changed)
                .raw("missed", &missed)
                .finish())
        }
    })?;
    Ok((200, body))
}

fn backfill(
    state: &ApiState,
    req: &Request,
    name: &str,
    auth: &Auth,
    now: UnixMillis,
) -> ApiResult {
    if let Some(project) = workflow_project(state, name) {
        check_project(auth, &project)?;
    }
    let body = std::str::from_utf8(&req.body)
        .map_err(|_| ApiError::bad("the request body is not UTF-8"))?;
    let doc = Json::parse(body).map_err(|e| ApiError::bad(format!("request body: {e}")))?;
    let Json::Object(members) = &doc else {
        return Err(ApiError::bad("the request body must be a JSON object"));
    };
    if let Some((k, _)) = members
        .iter()
        .find(|(k, _)| !matches!(k.as_str(), "from" | "to" | "max_runs" | "dry_run"))
    {
        return Err(ApiError::bad(format!(
            "unknown field `{k}` in the request body; expected from, to, max_runs or dry_run"
        )));
    }
    let text = |field: &str| -> Result<String, ApiError> {
        match doc.get(field) {
            Some(Json::String(s)) if !s.is_empty() => Ok(s.clone()),
            Some(Json::String(_)) => Err(ApiError::bad(format!("`{field}` must not be empty"))),
            Some(_) => Err(ApiError::bad(format!(
                "`{field}` must be a string (a date or an RFC 3339 timestamp)"
            ))),
            None => Err(ApiError::bad(format!("`{field}` is required"))),
        }
    };
    let from = text("from")?;
    let to = text("to")?;
    let max_runs = match doc.get("max_runs") {
        None | Some(Json::Null) => None,
        Some(v @ Json::Number(_)) => match v.as_i64().and_then(|n| u32::try_from(n).ok()) {
            Some(n) if (1..=MAX_BACKFILL_RUNS).contains(&n) => Some(n),
            _ => {
                return Err(ApiError::new(
                    422,
                    "invalid_backfill",
                    format!("max_runs must be from 1 to {MAX_BACKFILL_RUNS}"),
                ));
            }
        },
        Some(_) => return Err(ApiError::bad("`max_runs` must be an integer")),
    };
    let dry_run = match doc.get("dry_run") {
        None | Some(Json::Null) => false,
        Some(Json::Bool(b)) => *b,
        Some(_) => return Err(ApiError::bad("`dry_run` must be true or false")),
    };
    let report = state.with_store(|st| -> Result<BackfillReport, ApiError> {
        let request = BackfillRequest {
            workflow: name.to_owned(),
            from,
            to,
            max_runs,
            dry_run,
        };
        Ok(backfill_schedule(st, &request, now)?)
    })?;
    Ok((200, backfill_json(&report)))
}

fn backfill_json(r: &BackfillReport) -> String {
    let created = array(r.created.iter().map(|c| {
        Obj::new()
            .opt_str("run_id", c.run_id.as_deref())
            .str("run_key", &c.run_key)
            .time("logical_start", c.logical_start)
            .time("logical_end", c.logical_end)
            .finish()
    }));
    let count = |n: u64| i64::try_from(n).unwrap_or(i64::MAX);
    Obj::new()
        .str("workflow", &r.workflow)
        .time("from", r.from)
        .time("to", r.to)
        .bool("dry_run", r.dry_run)
        .int("max_runs", i64::from(r.max_runs))
        .raw("created", &created)
        .int("existing", count(r.existing))
        .int("skipped", count(r.skipped))
        .int("truncated", count(r.truncated))
        .bool("truncated_at_least", r.truncated_at_least)
        .finish()
}

fn list_runs(state: &ApiState, workflow: Option<&str>, limit: u32, auth: &Auth) -> ApiResult {
    // A token restricted to some projects lists only their runs; a
    // `?workflow=NAME` naming another project's workflow is refused naming
    // its project, and an unknown workflow keeps its empty list (RF-105
    // part 8, ADR-035).
    let named = workflow.and_then(|name| workflow_project(state, name));
    if let Some(project) = named {
        check_project(auth, &project)?;
    }
    let runs = match auth.projects.as_deref() {
        None => state.with_store(|st| st.runs(workflow, limit))?,
        Some(projects) => state.with_store(|st| st.runs_in_projects(projects, workflow, limit))?,
    };
    let items = runs.iter().map(run_json);
    Ok((200, Obj::new().raw("runs", &array(items)).finish()))
}

fn list_tasks(state: &ApiState, id: &str, auth: &Auth) -> ApiResult {
    check_run_project(state, auth, id)?;
    let (tasks, attempts) = state.with_store(|st| -> Result<_, ApiError> {
        if st.run(id)?.is_none() {
            return Err(ApiError::not_found(format!("run `{id}`")));
        }
        Ok((st.tasks(id)?, st.attempts(id)?))
    })?;
    let (hooks, tasks): (Vec<TaskRecord>, Vec<TaskRecord>) =
        tasks.into_iter().partition(|t| is_hook_task_id(&t.task_id));
    Ok((
        200,
        Obj::new()
            .str("run_id", id)
            .raw("tasks", &array(task_rows(&tasks, &attempts)))
            .raw("hooks", &array(task_rows(&hooks, &attempts)))
            .finish(),
    ))
}

/// Task objects with their attempt history, in the order given (RF-112:
/// hook rows go under `hooks`, task rows under `tasks`).
fn task_rows(tasks: &[TaskRecord], attempts: &[AttemptRecord]) -> Vec<String> {
    tasks
        .iter()
        .map(|t| {
            let history = attempts
                .iter()
                .filter(|a| a.task_id == t.task_id)
                .map(attempt_json);
            task_obj(t).raw("attempt_history", &array(history)).finish()
        })
        .collect()
}

fn cancel_run(state: &ApiState, id: &str, now: UnixMillis, auth: &Auth) -> ApiResult {
    check_run_project(state, auth, id)?;
    let body = state.with_store(|st| -> Result<String, ApiError> {
        if st.run(id)?.is_none() {
            return Err(ApiError::not_found(format!("run `{id}`")));
        }
        if !st.request_cancel(id, now)? {
            return Err(ApiError::conflict(format!(
                "run `{id}` has already finished"
            )));
        }
        let run = st
            .run(id)?
            .ok_or_else(|| ApiError::not_found(format!("run `{id}`")))?;
        Ok(run_detail_json(st, &run)?)
    })?;
    Ok((202, body))
}

fn decide(
    state: &ApiState,
    id: &str,
    task: &str,
    resolution: Resolution,
    now: UnixMillis,
    auth: &Auth,
) -> ApiResult {
    check_run_project(state, auth, id)?;
    let record = state.with_store(|st| -> Result<_, ApiError> {
        if st.run(id)?.is_none() {
            return Err(ApiError::not_found(format!("run `{id}`")));
        }
        Ok(resolve_task(st, id, task, resolution, now)?)
    })?;
    Ok((200, task_obj(&record).finish()))
}

fn logs(state: &ApiState, attempt: i64, after: Option<u32>, limit: u32, auth: &Auth) -> ApiResult {
    check_attempt_project(state, auth, attempt)?;
    let chunks = state.with_store(|st| -> Result<_, ApiError> {
        if st.attempt(attempt)?.is_none() {
            return Err(ApiError::not_found(format!("attempt {attempt}")));
        }
        Ok(st.logs(attempt, after, limit)?)
    })?;
    let next = chunks.last().map(|c| i64::from(c.seq));
    let items = chunks.iter().map(|c| {
        Obj::new()
            .int("seq", i64::from(c.seq))
            .str("stream", c.stream.as_str())
            .time("at", c.at)
            .str("text", &String::from_utf8_lossy(&c.data))
            .finish()
    });
    Ok((
        200,
        Obj::new()
            .int("attempt_id", attempt)
            .raw("chunks", &array(items))
            .opt_int("next", next)
            .finish(),
    ))
}

// ---- encoders ----

/// Tasks sorted by ID, each with its sorted dependencies.
fn graph_json(spec: &PipelineSpec) -> String {
    let items = spec.tasks.iter().map(|(id, task)| {
        let mut deps: Vec<&str> = task.depends_on.iter().map(|d| d.as_str()).collect();
        deps.sort_unstable();
        deps.dedup();
        let deps: Vec<String> = deps
            .into_iter()
            .map(|d| {
                let mut s = String::new();
                crate::json::push_str(&mut s, d);
                s
            })
            .collect();
        Obj::new()
            .str("task_id", id.as_str())
            .raw("depends_on", &array(deps))
            .finish()
    });
    array(items)
}

/// Everything RustFlow keeps about a run, as JSON: the run's fields (as
/// `GET /runs/{id}`), then `tasks` with their attempts and the `graph` of its
/// pipeline snapshot (empty if the snapshot cannot be read). `None` if there is no such run. Used by
/// `rustflow export` (RF-008).
pub fn run_export_json(store: &Store, run_id: &str) -> Result<Option<String>, StoreError> {
    let Some(run) = store.run(run_id)? else {
        return Ok(None);
    };
    let (hooks, tasks): (Vec<TaskRecord>, Vec<TaskRecord>) = store
        .tasks(run_id)?
        .into_iter()
        .partition(|t| is_hook_task_id(&t.task_id));
    let attempts = store.attempts(run_id)?;
    let graph = store
        .snapshot(run_id)?
        .and_then(|text| load_pipeline(&text).ok())
        .map_or_else(|| "[]".to_owned(), |spec| graph_json(&spec));
    let events = dataset_events_json(store, &run.run_id)?;
    Ok(Some(
        run_obj(&run)
            .raw("dataset_events", &events)
            .raw("tasks", &array(task_rows(&tasks, &attempts)))
            .raw("hooks", &array(task_rows(&hooks, &attempts)))
            .raw("graph", &graph)
            .finish(),
    ))
}

fn task_output(state: &ApiState, run_id: &str, task_id: &str, auth: &Auth) -> ApiResult {
    check_run_project(state, auth, run_id)?;
    let (run, task, output) = state.with_store(|st| -> Result<_, StoreError> {
        Ok((
            st.run(run_id)?,
            st.task(run_id, task_id)?,
            st.output(run_id, task_id)?,
        ))
    })?;
    if run.is_none() {
        return Err(ApiError::not_found(format!("run `{run_id}`")));
    }
    if task.is_none() {
        return Err(ApiError::not_found(format!(
            "task `{task_id}` of run `{run_id}`"
        )));
    }
    let body = match output {
        Some(o) => Obj::new()
            .str("run_id", run_id)
            .str("task_id", task_id)
            .int("attempt_id", o.attempt_id)
            .raw("value", &o.value)
            .time("created_at", o.created_at)
            .finish(),
        None => Obj::new()
            .str("run_id", run_id)
            .str("task_id", task_id)
            .raw("value", "null")
            .finish(),
    };
    Ok((200, body))
}

/// `GET /runs/{id}`: the run's fields plus `cancel_reason` (RF-003,
/// ADR-027): `"timeout"` when its run timeout fired, `"request"` when an
/// operator asked to cancel it, `null` when no cancel was requested.
fn get_run_detail(state: &ApiState, id: &str, auth: &Auth) -> ApiResult {
    check_run_project(state, auth, id)?;
    let body = state.with_store(|st| -> Result<String, ApiError> {
        let run = st
            .run(id)?
            .ok_or_else(|| ApiError::not_found(format!("run `{id}`")))?;
        Ok(run_detail_json(st, &run)?)
    })?;
    Ok((200, body))
}

fn run_detail_json(store: &Store, r: &RunRecord) -> Result<String, StoreError> {
    let reason = if !r.cancel_requested {
        None
    } else if store.timed_out(&r.run_id)? {
        Some("timeout")
    } else {
        Some("request")
    };
    let events = dataset_events_json(store, &r.run_id)?;
    Ok(run_obj(r)
        .opt_str("cancel_reason", reason)
        .raw("dataset_events", &events)
        .finish())
}

/// The dataset events that started a run (RF-121, ADR-030), as a JSON
/// array; empty for a run no dataset started.
fn dataset_events_json(store: &Store, run_id: &str) -> Result<String, StoreError> {
    let events = store.run_dataset_events(run_id)?;
    Ok(array(events.iter().map(|e| {
        Obj::new()
            .int("event_id", e.event_id)
            .str("dataset", &e.dataset)
            .time("at", e.at)
            .finish()
    })))
}

fn run_json(r: &RunRecord) -> String {
    run_obj(r).finish()
}

fn run_obj(r: &RunRecord) -> Obj {
    Obj::new()
        .str("run_id", &r.run_id)
        .str("workflow", &r.workflow)
        .str("run_key", &r.run_key)
        .str("trigger", r.trigger.as_str())
        .str("state", r.state.as_str())
        .bool("cancel_requested", r.cancel_requested)
        .opt_time("logical_start", r.logical_start)
        .opt_time("logical_end", r.logical_end)
        .time("created_at", r.created_at)
        .opt_time("started_at", r.started_at)
        .opt_time("ended_at", r.ended_at)
        .raw("params", r.params.as_deref().unwrap_or("null"))
}

fn task_obj(t: &TaskRecord) -> Obj {
    Obj::new()
        .str("run_id", &t.run_id)
        .str("task_id", &t.task_id)
        .str("state", t.state.as_str())
        .int("attempts", i64::from(t.attempts))
        .int("max_attempts", i64::from(t.max_attempts))
        .opt_time("eligible_at", t.eligible_at)
        .time("updated_at", t.updated_at)
}

fn attempt_json(a: &AttemptRecord) -> String {
    Obj::new()
        .int("attempt_id", a.attempt_id)
        .int("number", i64::from(a.number))
        .str("state", a.state.as_str())
        .str("worker_id", &a.worker_id)
        .time("started_at", a.started_at)
        .opt_time("ended_at", a.ended_at)
        .opt_int("exit_code", a.exit_code.map(i64::from))
        .opt_str("error", a.error.as_deref())
        .finish()
}

fn missed_json(m: &MissedBatch) -> String {
    Obj::new()
        .int("count", i64::try_from(m.count).unwrap_or(i64::MAX))
        .bool("at_least", m.at_least)
        .time("first", m.first)
        .time("last", m.last)
        .str("reason", m.reason.as_str())
        .finish()
}
