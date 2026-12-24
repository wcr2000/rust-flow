//! RF-001: the v1 pipeline schema and its decoder.

use std::borrow::Borrow;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use crate::cron::{CronExpr, valid_timezone_name};
use crate::diagnostic::{Diagnostic, DiagnosticKind as K, Diagnostics};
use crate::template::{Piece, parse_template, resolve_output};
use crate::value::Value;

/// The only schema version this crate understands.
pub const SCHEMA_VERSION: i64 = 1;
/// Maximum length of a pipeline name or task ID.
pub const MAX_ID_LEN: usize = 128;
/// Upper bound for `retry_delay_seconds` (one day).
pub const MAX_RETRY_DELAY_SECONDS: u64 = 86_400;

/// Upper bound for `max_attempts`.
pub const MAX_ATTEMPTS_LIMIT: u32 = 100;

/// Upper bound for `max_active_runs` (RF-115).
pub const MAX_ACTIVE_RUNS_LIMIT: u32 = 1_000;

/// Upper bound for a task's `max_concurrency` (RF-115).
pub const MAX_CONCURRENCY_LIMIT: u32 = 10_000;

/// Default sensor poke interval in seconds (RF-104).
pub const DEFAULT_POKE_INTERVAL_SECONDS: u32 = 30;

/// Upper bound for `sensor.poke_interval_seconds` (one hour, RF-104).
pub const MAX_POKE_INTERVAL_SECONDS: u32 = 3_600;

/// Upper bound for `sensor.timeout_seconds` (seven days, RF-104).
pub const MAX_SENSOR_TIMEOUT_SECONDS: u64 = 604_800;

/// A validated task identifier.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TaskId(String);

impl TaskId {
    /// Parse an identifier, returning `None` if it breaks the identifier rules.
    pub fn parse(s: &str) -> Option<Self> {
        is_identifier(s).then(|| Self(s.to_owned()))
    }

    /// The identifier as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Borrow<str> for TaskId {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TaskId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// An environment variable value for a task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnvValue {
    /// A literal, non-secret value written in the pipeline.
    Literal(String),
    /// Read from the named variable of the runner's environment at execution time.
    FromEnv(String),
    /// A reference to a secret the worker resolves when the task starts (RF-116).
    Secret(SecretRef),
    /// A reference to a stored variable the worker reads when the task starts
    /// (RF-116).
    Variable(String),
    /// A Kubernetes Secret key a pod reads directly (RF-120, ADR-019). The
    /// value never passes through the worker.
    K8sSecret(K8sSecretRef),
}

/// A parsed secret reference `provider:name#field` (RF-116). The worker, not
/// the scheduler, asks the provider for the value when the task starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretRef {
    /// Provider name, for example `env`, `file` or a configured helper.
    pub provider: String,
    /// Secret name inside the provider.
    pub name: String,
    /// Optional field inside a secret that holds several values.
    pub field: Option<String>,
}

/// Upper bound for a secret provider name (RF-116).
pub const MAX_SECRET_PROVIDER_LEN: usize = 32;
/// Upper bound for a secret name (RF-116).
pub const MAX_SECRET_NAME_LEN: usize = 256;
/// Upper bound for a secret field (RF-116).
pub const MAX_SECRET_FIELD_LEN: usize = 64;
/// Upper bound for a variable name (RF-116).
pub const MAX_VARIABLE_NAME_LEN: usize = 64;

/// A parsed Kubernetes Secret reference `name#key` (RF-120, ADR-019). The pod
/// spec names the Secret and key; no worker ever holds the value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct K8sSecretRef {
    /// Secret name: a DNS subdomain of `a-z`, `0-9`, `-` and `.`.
    pub name: String,
    /// Key inside the Secret.
    pub key: String,
}

/// Upper bound for a Kubernetes Secret name (RF-120).
pub const MAX_K8S_SECRET_NAME_LEN: usize = 253;
/// Upper bound for a Kubernetes Secret key (RF-120).
pub const MAX_K8S_SECRET_KEY_LEN: usize = 253;

/// Environment variable prefix reserved for values RustFlow sets (RF-111).
pub const RESERVED_ENV_PREFIX: &str = "RUSTFLOW_";

/// Most parameters a pipeline may declare (RF-119).
pub const MAX_PARAMS: usize = 64;

/// Type of a run parameter (RF-119).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ParamType {
    /// Text.
    String,
    /// A whole number (64-bit).
    Integer,
    /// Any number.
    Number,
    /// `true` or `false`.
    Boolean,
}

impl ParamType {
    /// The name used in pipelines.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::String => "string",
            Self::Integer => "integer",
            Self::Number => "number",
            Self::Boolean => "boolean",
        }
    }

    fn parse(s: &str) -> Option<Self> {
        [Self::String, Self::Integer, Self::Number, Self::Boolean]
            .into_iter()
            .find(|t| t.as_str() == s)
    }
}

/// A typed parameter value (RF-119).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParamValue {
    /// For `string`.
    Str(String),
    /// For `integer`.
    Int(i64),
    /// For `number`: canonical decimal text.
    Num(String),
    /// For `boolean`.
    Bool(bool),
}

impl ParamValue {
    /// The value as it is substituted into commands and environment values.
    pub fn to_text(&self) -> String {
        match self {
            Self::Str(s) | Self::Num(s) => s.clone(),
            Self::Int(n) => n.to_string(),
            Self::Bool(b) => b.to_string(),
        }
    }

    /// The value as a number, for range checks.
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Int(n) => Some(*n as f64),
            Self::Num(s) => s.parse().ok(),
            _ => None,
        }
    }
}

/// A declared run parameter (RF-119).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParamSpec {
    /// Its type.
    pub ty: ParamType,
    /// Used when a run does not give the parameter (always for scheduled runs).
    pub default: ParamValue,
    /// If not empty, the only values allowed.
    pub allowed: Vec<ParamValue>,
    /// Smallest allowed number (numeric types).
    pub min: Option<ParamValue>,
    /// Largest allowed number (numeric types).
    pub max: Option<ParamValue>,
}

impl ParamSpec {
    /// Check a value against the declaration; `Err` says why it is refused.
    pub fn check(&self, v: &ParamValue) -> Result<(), String> {
        if !self.allowed.is_empty() && !self.allowed.contains(v) {
            let list: Vec<String> = self.allowed.iter().map(ParamValue::to_text).collect();
            return Err(format!("must be one of: {}", list.join(", ")));
        }
        let x = v.as_f64();
        if let (Some(x), Some(min)) = (x, self.min.as_ref().and_then(ParamValue::as_f64))
            && x < min
        {
            return Err(format!(
                "must be at least {}",
                self.min
                    .as_ref()
                    .map(ParamValue::to_text)
                    .unwrap_or_default()
            ));
        }
        if let (Some(x), Some(max)) = (x, self.max.as_ref().and_then(ParamValue::as_f64))
            && x > max
        {
            return Err(format!(
                "must be at most {}",
                self.max
                    .as_ref()
                    .map(ParamValue::to_text)
                    .unwrap_or_default()
            ));
        }
        Ok(())
    }
}

/// Convert a document value to a parameter of type `ty`, if it fits.
pub fn param_value(ty: ParamType, v: &Value) -> Option<ParamValue> {
    match (ty, v) {
        (ParamType::String, Value::Str(s)) if !s.contains('\0') => Some(ParamValue::Str(s.clone())),
        (ParamType::Integer, Value::Int(n)) => Some(ParamValue::Int(*n)),
        (ParamType::Number, Value::Int(n)) => Some(ParamValue::Num(n.to_string())),
        (ParamType::Number, Value::Float(f)) if f.is_finite() => {
            // The same canonical form as values given at run time.
            if f.fract() == 0.0 && f.abs() < 9.007_199_254_740_992e15 {
                Some(ParamValue::Num(format!("{}", *f as i64)))
            } else {
                Some(ParamValue::Num(format!("{f}")))
            }
        }
        (ParamType::Boolean, Value::Bool(b)) => Some(ParamValue::Bool(*b)),
        _ => None,
    }
}

/// Default and largest number of mapped copies of one task (RF-117).
pub const DEFAULT_MAX_COPIES: u32 = 1_024;
/// Upper bound for `map.max_copies` (RF-117).
pub const MAX_COPIES_LIMIT: u32 = 10_000;

/// Dynamic task mapping (RF-117): one copy of the task per element of a
/// list that an upstream task outputs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MapSpec {
    /// The upstream task whose output holds the list.
    pub over: TaskId,
    /// Dotted path to the list inside that output; empty for the output
    /// itself.
    pub path: String,
    /// Most copies allowed; more fails the task.
    pub max_copies: u32,
}

/// When a task runs, given how its upstream tasks ended (RF-112).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum TriggerRule {
    /// Every upstream task succeeded (the default).
    #[default]
    AllSuccess,
    /// Every upstream task ended, whatever the outcome.
    AllDone,
    /// At least one upstream task failed (or did not run because of a failure).
    OneFailed,
    /// Every upstream task failed.
    AllFailed,
    /// No upstream task failed; succeeded and skipped are fine.
    NoneFailed,
    /// At least one upstream task succeeded.
    OneSuccess,
}

impl TriggerRule {
    /// Every rule, in declaration order.
    pub const ALL: [Self; 6] = [
        Self::AllSuccess,
        Self::AllDone,
        Self::OneFailed,
        Self::AllFailed,
        Self::NoneFailed,
        Self::OneSuccess,
    ];

    /// The name used in pipelines.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AllSuccess => "all_success",
            Self::AllDone => "all_done",
            Self::OneFailed => "one_failed",
            Self::AllFailed => "all_failed",
            Self::NoneFailed => "none_failed",
            Self::OneSuccess => "one_success",
        }
    }

    /// Parse a name used in pipelines.
    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|r| r.as_str() == s)
    }
}

/// One task of a pipeline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskSpec {
    /// Program and arguments (argv). Never interpreted by a shell.
    pub command: Vec<String>,
    /// Tasks that must succeed before this one is eligible.
    pub depends_on: Vec<TaskId>,
    /// Per-attempt timeout in seconds.
    pub timeout_seconds: Option<u64>,
    /// Maximum number of attempts, including the first.
    pub max_attempts: Option<u32>,
    /// Base delay before the first retry, in seconds (RF-005). Later retries
    /// double it, up to a cap.
    pub retry_delay_seconds: Option<u64>,
    /// Whether running the task twice is harmless (RF-005). Only then is an
    /// attempt with an unknown outcome retried automatically; otherwise it
    /// goes to `needs_review`.
    pub idempotent: bool,
    /// Environment variables to set for the task.
    pub env: BTreeMap<String, EnvValue>,
    /// Most attempts of this task running at once across all runs of the
    /// pipeline (RF-115). `None` means no limit.
    pub max_concurrency: Option<u32>,
    /// When the task runs, given how its upstream tasks ended (RF-112).
    pub trigger_rule: TriggerRule,
    /// A failure of this task does not fail the run (RF-112).
    pub allow_failure: bool,
    /// Run one copy per list element (RF-117).
    pub map: Option<MapSpec>,
    /// Datasets this task updates when it succeeds (RF-121).
    pub produces: Vec<String>,
    /// Worker pool that runs this task (RF-113); `None` means
    /// [`DEFAULT_POOL`].
    pub pool: Option<String>,
    /// Run `command` in a container instead of as a process on the worker
    /// (RF-120, `runtime: container`).
    pub container: Option<ContainerSpec>,
    /// Memory limit for a process task (RF-113, ADR-033): the bytes of
    /// `resources.memory`. `None` means no limit.
    pub memory_bytes: Option<u64>,
    /// Wait for a condition by running `command` as a probe on a fixed
    /// interval (RF-104). `None` means the task runs once.
    pub sensor: Option<SensorSpec>,
}

/// How a task waits for a condition by polling its `command` (RF-104).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SensorSpec {
    /// Time between the end of one poke and the start of the next, in
    /// seconds; 1 to 3600, default 30.
    pub poke_interval_seconds: u32,
    /// Most time from the first poke's start until the task fails, in
    /// seconds; 1 to 604800.
    pub timeout_seconds: u64,
}

/// How a `runtime: container` task runs (RF-120).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContainerSpec {
    /// Image reference, for example `registry.example.com/etl:1.4`.
    pub image: String,
    /// CPU limit as written (`"2"`, `"0.5"`, `"500m"`).
    pub cpu: Option<String>,
    /// CPU limit in thousandths of a core.
    pub cpu_millis: Option<u64>,
    /// Memory limit as written (`"512Mi"`, `"4Gi"`, `"1G"`).
    pub memory: Option<String>,
    /// Memory limit in bytes.
    pub memory_bytes: Option<u64>,
    /// Kubernetes node selector (ignored by local engines).
    pub node_selector: BTreeMap<String, String>,
    /// Labels on the container or pod.
    pub labels: BTreeMap<String, String>,
    /// Kubernetes pod annotations (ignored by local engines).
    pub annotations: BTreeMap<String, String>,
}

/// Parse a CPU quantity (`"2"`, `"0.5"`, `"250m"`) into thousandths of a
/// core; `None` if malformed or outside 10m to 1000 cores (RF-120).
pub fn parse_cpu(s: &str) -> Option<u64> {
    let millis = if let Some(m) = s.strip_suffix('m') {
        if m.is_empty() || !m.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        m.parse::<u64>().ok()?
    } else {
        let (whole, frac) = s.split_once('.').unwrap_or((s, ""));
        if whole.is_empty() && frac.is_empty()
            || !whole.bytes().all(|b| b.is_ascii_digit())
            || !frac.bytes().all(|b| b.is_ascii_digit())
            || frac.len() > 3
        {
            return None;
        }
        let w = if whole.is_empty() {
            0
        } else {
            whole.parse::<u64>().ok()?
        };
        let f = format!("{frac:0<3}").parse::<u64>().ok()?;
        w.checked_mul(1000)?.checked_add(f)?
    };
    (10..=1_000_000).contains(&millis).then_some(millis)
}

/// Parse a memory quantity (`"512Mi"`, `"4Gi"`, `"1G"`, `"1048576"`) into
/// bytes; `None` if malformed or outside 6 MiB to 16 TiB (RF-120).
pub fn parse_memory(s: &str) -> Option<u64> {
    const UNITS: &[(&str, u64)] = &[
        ("Ki", 1 << 10),
        ("Mi", 1 << 20),
        ("Gi", 1 << 30),
        ("Ti", 1 << 40),
        ("k", 1_000),
        ("M", 1_000_000),
        ("G", 1_000_000_000),
        ("T", 1_000_000_000_000),
    ];
    let (digits, factor) = UNITS
        .iter()
        .find_map(|(suffix, f)| s.strip_suffix(suffix).map(|d| (d, *f)))
        .unwrap_or((s, 1));
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let bytes = digits.parse::<u64>().ok()?.checked_mul(factor)?;
    ((6 << 20)..=(1 << 44)).contains(&bytes).then_some(bytes)
}

/// Whether `s` is a valid label or node-selector key (RF-120): an optional
/// DNS prefix and `/`, then 1 to 63 characters of `[A-Za-z0-9._-]` that
/// start and end with a letter or digit.
pub fn is_label_key(s: &str) -> bool {
    let (prefix, name) = match s.rsplit_once('/') {
        Some((p, n)) => (Some(p), n),
        None => (None, s),
    };
    prefix.is_none_or(|p| {
        !p.is_empty()
            && p.len() <= 253
            && p.split('.').all(|part| {
                !part.is_empty()
                    && part.len() <= 63
                    && !part.starts_with('-')
                    && !part.ends_with('-')
                    && part
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            })
    }) && is_label_value(name)
        && !name.is_empty()
}

/// Whether `s` is a valid label value (RF-120): empty, or 1 to 63
/// characters of `[A-Za-z0-9._-]` starting and ending with a letter or digit.
pub fn is_label_value(s: &str) -> bool {
    s.is_empty()
        || s.len() <= 63
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
            && s.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
            && s.as_bytes().last().is_some_and(u8::is_ascii_alphanumeric)
}

/// Pool of a task without `pool` (RF-113).
pub const DEFAULT_POOL: &str = "default";

impl TaskSpec {
    /// The worker pool that runs this task (RF-113).
    pub fn pool(&self) -> &str {
        self.pool.as_deref().unwrap_or(DEFAULT_POOL)
    }
}

/// Whether `s` is a valid pool name (RF-113): 1 to 64 characters of
/// `[A-Za-z0-9_-]`.
pub fn is_pool_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
}

/// Most a bundle label may be (RF-113, ADR-020).
pub const MAX_BUNDLE_LABEL_LEN: usize = 64;

/// Whether `s` is a valid task bundle label (RF-113, ADR-020): 1 to 64
/// characters of `[A-Za-z0-9._-]`.
pub fn is_bundle_label(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= MAX_BUNDLE_LABEL_LEN
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
}

/// Most datasets one task may produce (RF-121).
pub const MAX_PRODUCES: usize = 16;
/// Most datasets one pipeline may wait for (RF-121).
pub const MAX_TRIGGER_DATASETS: usize = 32;
// The dataset-name rule lives in `rustflow-core` so the store, the API and
// the CLI share it with the schema (RF-121, ADR-017).
pub use rustflow_core::{MAX_DATASET_NAME_LEN, is_dataset_name};

/// When a dataset-triggered pipeline starts (RF-121).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DatasetMode {
    /// Every listed dataset has been updated since the last triggered run.
    All,
    /// At least one listed dataset has been updated since then.
    Any,
}

impl DatasetMode {
    /// Stable name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Any => "any",
        }
    }

    /// Parse a name.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "all" => Some(Self::All),
            "any" => Some(Self::Any),
            _ => None,
        }
    }
}

/// `trigger:` of a pipeline started by dataset updates (RF-121).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatasetTrigger {
    /// Datasets waited for, in the order written, without duplicates.
    pub datasets: Vec<String>,
    /// All or any of them.
    pub mode: DatasetMode,
}

/// Task settings given once for every task of a pipeline (RF-115). A task's
/// own value wins over the default.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskDefaults {
    /// Default `timeout_seconds`.
    pub timeout_seconds: Option<u64>,
    /// Default `max_attempts`.
    pub max_attempts: Option<u32>,
    /// Default `retry_delay_seconds`.
    pub retry_delay_seconds: Option<u64>,
    /// Default `idempotent`.
    pub idempotent: Option<bool>,
}

/// Reserved task ID a fired `on_success` hook is recorded under (RF-112,
/// ADR-032). `@` is not allowed in a pipeline task ID, so a hook row never
/// collides with a task and no name is reserved away from authors.
pub const HOOK_ON_SUCCESS: &str = "@on_success";

/// Reserved task ID a fired `on_failure` hook is recorded under (RF-112).
pub const HOOK_ON_FAILURE: &str = "@on_failure";

/// Reserved task ID a fired `on_finish` hook is recorded under (RF-112).
pub const HOOK_ON_FINISH: &str = "@on_finish";

/// Every reserved hook task ID.
pub const HOOK_TASK_IDS: [&str; 3] = [HOOK_ON_SUCCESS, HOOK_ON_FAILURE, HOOK_ON_FINISH];

/// Whether `task_id` is one of the reserved hook task IDs (ADR-032).
pub fn is_hook_task_id(task_id: &str) -> bool {
    HOOK_TASK_IDS.contains(&task_id)
}

/// A pipeline hook: a command run once when a run finishes (RF-112, ADR-032).
/// It is not a task of the DAG: nothing depends on it, it has no trigger
/// rule, map or container, and its outcome never changes the run's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookSpec {
    /// Program and arguments (argv). Never interpreted by a shell.
    pub command: Vec<String>,
    /// Per-attempt timeout in seconds.
    pub timeout_seconds: Option<u64>,
    /// Maximum number of attempts, including the first.
    pub max_attempts: Option<u32>,
    /// Base delay before the first retry, in seconds.
    pub retry_delay_seconds: Option<u64>,
    /// Whether running the hook twice is harmless.
    pub idempotent: bool,
    /// Environment variables to set for the hook.
    pub env: BTreeMap<String, EnvValue>,
}

/// A decoded, schema-valid pipeline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipelineSpec {
    /// Schema version (always 1).
    pub version: u32,
    /// Pipeline name.
    pub name: String,
    /// Project label (RF-105 part 8, ADR-035): 1-64 characters of
    /// `A-Za-z0-9_-`; `default` when the document sets none.
    pub project: String,
    /// Cron expression, checked for syntax (RF-006). `None` means the
    /// pipeline only runs when started by hand.
    pub schedule: Option<String>,
    /// IANA timezone name, checked for syntax (RF-006). `None` means UTC.
    pub timezone: Option<String>,
    /// Whether every missed schedule interval is run, not only the latest
    /// (RF-006). Off by default.
    pub catchup: bool,
    /// Earliest date or instant an interval may start at (RF-102): a bare
    /// `YYYY-MM-DD` (midnight in the pipeline's timezone) or an RFC 3339
    /// timestamp with an explicit offset. `None` starts at registration.
    pub start_date: Option<String>,
    /// Also create the run for the interval that contains registration time
    /// (RF-102). Off by default.
    pub run_immediately: bool,
    /// Task bundle label the pipeline's tasks are deployed from (RF-113,
    /// ADR-020): only a runner started with the same `--bundle` starts them.
    /// `None` means no bundle, and only a runner without one runs it.
    pub bundle: Option<String>,
    /// Most runs of this pipeline active (`running` or `needs_review`) at
    /// once (RF-115). `None` means no limit.
    pub max_active_runs: Option<u32>,
    /// Seconds a run may stay `running` before its timeout fires (RF-003,
    /// ADR-027). `None` means no limit.
    pub run_timeout_seconds: Option<u64>,
    /// Defaults applied to every task (already merged into `tasks`).
    pub defaults: TaskDefaults,
    /// Declared run parameters (RF-119), by name.
    pub params: BTreeMap<String, ParamSpec>,
    /// Tasks keyed by ID, ordered by ID.
    pub tasks: BTreeMap<TaskId, TaskSpec>,
    /// Start runs when datasets are updated (RF-121).
    pub trigger: Option<DatasetTrigger>,
    /// Hook run once when a run ends `succeeded` (RF-112).
    pub on_success: Option<HookSpec>,
    /// Hook run once when a run ends `failed` (RF-112).
    pub on_failure: Option<HookSpec>,
    /// Hook run once when a run ends, succeeded or failed (RF-112).
    pub on_finish: Option<HookSpec>,
}

impl PipelineSpec {
    /// The hook recorded under the reserved `task_id` (`@on_success`,
    /// `@on_failure`, `@on_finish`), if the pipeline declares it (RF-112,
    /// ADR-032). `None` for any other ID, a declared pipeline task included:
    /// hooks live beside `tasks`, never inside it.
    pub fn hook(&self, task_id: &str) -> Option<&HookSpec> {
        match task_id {
            HOOK_ON_SUCCESS => self.on_success.as_ref(),
            HOOK_ON_FAILURE => self.on_failure.as_ref(),
            HOOK_ON_FINISH => self.on_finish.as_ref(),
            _ => None,
        }
    }
}

/// Decode a document tree into a [`PipelineSpec`], collecting every problem.
pub fn decode(value: &Value) -> Result<PipelineSpec, Diagnostics> {
    let mut d = Decoder::default();
    let spec = d.pipeline(value);
    match spec {
        Some(spec) if d.diags.is_empty() => Ok(spec),
        _ => Err(Diagnostics::from_vec(d.diags)),
    }
}

const TOP_FIELDS: &[&str] = &[
    "version",
    "name",
    "project",
    "schedule",
    "timezone",
    "catchup",
    "bundle",
    "start_date",
    "run_immediately",
    "max_active_runs",
    "run_timeout_seconds",
    "defaults",
    "params",
    "tasks",
    "trigger",
    "on_success",
    "on_failure",
    "on_finish",
];
const HOOK_FIELDS: &[&str] = &[
    "command",
    "timeout_seconds",
    "max_attempts",
    "retry_delay_seconds",
    "idempotent",
    "env",
];
const TRIGGER_FIELDS: &[&str] = &["datasets", "mode"];
const PARAM_FIELDS: &[&str] = &["type", "default", "allowed", "min", "max"];
const DEFAULT_FIELDS: &[&str] = &[
    "timeout_seconds",
    "max_attempts",
    "retry_delay_seconds",
    "idempotent",
];
const TASK_FIELDS: &[&str] = &[
    "command",
    "depends_on",
    "timeout_seconds",
    "max_attempts",
    "retry_delay_seconds",
    "idempotent",
    "env",
    "max_concurrency",
    "trigger_rule",
    "allow_failure",
    "map",
    "produces",
    "pool",
    "runtime",
    "image",
    "resources",
    "node_selector",
    "labels",
    "annotations",
    "sensor",
];
const RESOURCE_FIELDS: &[&str] = &["cpu", "memory"];
/// Task fields that only `runtime: container` accepts (RF-120);
/// `resources` is accepted on a process task for `memory` only (ADR-033).
const CONTAINER_FIELDS: &[&str] = &[
    "image",
    "resources",
    "node_selector",
    "labels",
    "annotations",
];
const MAP_FIELDS: &[&str] = &["over", "path", "max_copies"];
const SENSOR_FIELDS: &[&str] = &["poke_interval_seconds", "timeout_seconds"];
const ENV_REF_FIELDS: &[&str] = &["from_env", "secret", "variable", "k8s_secret"];

fn is_identifier(s: &str) -> bool {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    s.len() <= MAX_ID_LEN
        && (first.is_ascii_alphanumeric() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
}

fn is_param_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
}

fn is_env_name(s: &str) -> bool {
    let mut chars = s.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn is_secret_provider(s: &str) -> bool {
    let mut chars = s.chars();
    s.len() <= MAX_SECRET_PROVIDER_LEN
        && matches!(chars.next(), Some(c) if c.is_ascii_lowercase())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '_' | '-'))
}

fn is_secret_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= MAX_SECRET_NAME_LEN
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | '/'))
}

fn is_secret_field(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= MAX_SECRET_FIELD_LEN
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
}

fn is_variable_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= MAX_VARIABLE_NAME_LEN
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
}

fn is_k8s_secret_name(s: &str) -> bool {
    let alnum = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    !s.is_empty()
        && s.len() <= MAX_K8S_SECRET_NAME_LEN
        && s.bytes().all(|b| alnum(b) || matches!(b, b'-' | b'.'))
        && s.as_bytes().first().is_some_and(|b| alnum(*b))
        && s.as_bytes().last().is_some_and(|b| alnum(*b))
}

fn is_k8s_secret_key(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= MAX_K8S_SECRET_KEY_LEN
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
}

/// Parse a Kubernetes Secret reference `name#key` (RF-120). The schema checks
/// the grammar only; whether the task can use the reference is decided when
/// it starts.
fn parse_k8s_secret_ref(s: &str) -> Result<K8sSecretRef, String> {
    let Some((name, key)) = s.split_once('#') else {
        return Err("write it as `secret-name#key`".into());
    };
    if !is_k8s_secret_name(name) {
        return Err(format!(
            "the Secret name must be 1-{MAX_K8S_SECRET_NAME_LEN} characters of a-z, 0-9, `-` or `.`, starting and ending with a letter or digit"
        ));
    }
    if !is_k8s_secret_key(key) {
        return Err(format!(
            "the key after `#` must be 1-{MAX_K8S_SECRET_KEY_LEN} characters of A-Z, a-z, 0-9, `_`, `-` or `.`"
        ));
    }
    Ok(K8sSecretRef {
        name: name.to_owned(),
        key: key.to_owned(),
    })
}

/// Parse a secret reference `provider:name` or `provider:name#field`
/// (RF-116). The error text says what is wrong, never echoes a secret value
/// (it only sees the reference itself).
fn parse_secret_ref(s: &str) -> Result<SecretRef, String> {
    let (base, field) = match s.split_once('#') {
        Some((base, field)) => (base, Some(field)),
        None => (s, None),
    };
    let Some((provider, name)) = base.split_once(':') else {
        return Err("write it as `provider:name` or `provider:name#field`".into());
    };
    if !is_secret_provider(provider) {
        return Err(format!(
            "`{provider}` is not a valid provider name (1-{MAX_SECRET_PROVIDER_LEN} characters of a-z, 0-9, `_` or `-`, starting with a letter)"
        ));
    }
    if !is_secret_name(name) {
        return Err(format!(
            "the secret name must be 1-{MAX_SECRET_NAME_LEN} characters of A-Z, a-z, 0-9, `_`, `-`, `.` or `/`"
        ));
    }
    if let Some(field) = field
        && !is_secret_field(field)
    {
        return Err(format!(
            "the field after `#` must be 1-{MAX_SECRET_FIELD_LEN} characters of A-Z, a-z, 0-9, `_`, `-` or `.`"
        ));
    }
    Ok(SecretRef {
        provider: provider.to_owned(),
        name: name.to_owned(),
        field: field.map(str::to_owned),
    })
}

fn join(path: &str, key: &str) -> String {
    if path.is_empty() {
        key.to_owned()
    } else {
        format!("{path}.{key}")
    }
}

fn index(path: &str, i: usize) -> String {
    format!("{path}[{i}]")
}

#[derive(Default)]
struct Decoder {
    diags: Vec<Diagnostic>,
}

impl Decoder {
    fn push(&mut self, kind: K, path: impl Into<String>, message: String) {
        self.diags.push(Diagnostic::new(kind, path, message));
    }

    fn wrong_type(&mut self, path: &str, expected: &str, got: &Value) {
        let hint = match got {
            Value::Int(_) | Value::Float(_) | Value::Bool(_) if expected.contains("string") => {
                " (quote the value to make it a string)"
            }
            _ => "",
        };
        self.push(
            K::InvalidType,
            path,
            format!("expected {expected}, found {}{hint}", got.type_name()),
        );
    }

    /// Check a mapping's keys: report unknown and duplicate keys, keep the first
    /// occurrence of each allowed key.
    fn fields<'v>(
        &mut self,
        entries: &'v [(String, Value)],
        path: &str,
        allowed: &[&str],
    ) -> BTreeMap<&'v str, &'v Value> {
        let mut out = BTreeMap::new();
        for (key, value) in entries {
            let p = join(path, key);
            if !allowed.contains(&key.as_str()) {
                self.push(
                    K::UnknownField,
                    p,
                    format!(
                        "unknown field `{key}`; expected one of: {}",
                        allowed.join(", ")
                    ),
                );
            } else if out.contains_key(key.as_str()) {
                self.push(
                    K::DuplicateKey,
                    p,
                    format!("`{key}` is given more than once"),
                );
            } else {
                out.insert(key.as_str(), value);
            }
        }
        out
    }

    fn required<'v>(
        &mut self,
        fields: &BTreeMap<&str, &'v Value>,
        path: &str,
        key: &str,
    ) -> Option<&'v Value> {
        let v = fields.get(key).copied();
        if v.is_none() {
            self.push(
                K::MissingField,
                join(path, key),
                format!("missing required field `{key}`"),
            );
        }
        v
    }

    fn non_blank_string(&mut self, v: &Value, path: &str) -> Option<String> {
        match v {
            Value::Str(s) if s.trim().is_empty() => {
                self.push(K::InvalidValue, path, "must not be blank".into());
                None
            }
            Value::Str(s) => Some(s.clone()),
            other => {
                self.wrong_type(path, "a string", other);
                None
            }
        }
    }

    fn int_in_range(&mut self, v: &Value, path: &str, min: i64, max: i64) -> Option<i64> {
        match v {
            Value::Int(n) if (min..=max).contains(n) => Some(*n),
            Value::Int(n) => {
                let range = if max == i64::MAX {
                    format!("at least {min}")
                } else {
                    format!("between {min} and {max}")
                };
                self.push(K::InvalidValue, path, format!("must be {range}, found {n}"));
                None
            }
            other => {
                self.wrong_type(path, "an integer", other);
                None
            }
        }
    }

    fn pipeline(&mut self, root: &Value) -> Option<PipelineSpec> {
        let Value::Map(entries) = root else {
            self.wrong_type("", "a mapping", root);
            return None;
        };
        let f = self.fields(entries, "", TOP_FIELDS);

        let version = match self.required(&f, "", "version") {
            Some(Value::Int(SCHEMA_VERSION)) => Some(1u32),
            Some(Value::Int(n)) => {
                self.push(
                    K::UnsupportedVersion,
                    "version",
                    format!("schema version {n} is not supported; this build supports version {SCHEMA_VERSION}"),
                );
                None
            }
            Some(other) => {
                self.wrong_type("version", "an integer", other);
                None
            }
            None => None,
        };

        let name = self.required(&f, "", "name").and_then(|v| {
            let s = self.non_blank_string(v, "name")?;
            if is_identifier(&s) {
                Some(s)
            } else {
                self.push(K::InvalidValue, "name", identifier_rule(&s));
                None
            }
        });

        let project = match f.get("project") {
            None => Some(rustflow_core::DEFAULT_PROJECT.to_owned()),
            Some(v) => {
                let s = self.non_blank_string(v, "project")?;
                if rustflow_core::is_project_name(&s) {
                    Some(s)
                } else {
                    self.push(
                        K::InvalidValue,
                        "project",
                        format!(
                            "`{s}` is not a valid project name (expected 1-{} characters of [A-Za-z0-9_-])",
                            rustflow_core::MAX_PROJECT_NAME_LEN
                        ),
                    );
                    None
                }
            }
        };

        let schedule = f.get("schedule").map(|v| {
            let s = self.non_blank_string(v, "schedule")?;
            match CronExpr::parse(&s) {
                Ok(_) => Some(s),
                Err(e) => {
                    self.push(
                        K::InvalidValue,
                        "schedule",
                        format!("invalid cron expression: {e}"),
                    );
                    None
                }
            }
        });
        let timezone = f.get("timezone").map(|v| {
            let s = self.non_blank_string(v, "timezone")?;
            if valid_timezone_name(&s) {
                Some(s)
            } else {
                self.push(
                    K::InvalidValue,
                    "timezone",
                    format!("`{s}` is not a valid timezone name (expected an IANA name such as Asia/Bangkok)"),
                );
                None
            }
        });
        let catchup = match f.get("catchup") {
            None => Some(false),
            Some(Value::Bool(b)) => Some(*b),
            Some(other) => {
                self.wrong_type("catchup", "a boolean", other);
                None
            }
        };
        if !f.contains_key("schedule") {
            for key in ["timezone", "catchup", "start_date", "run_immediately"] {
                if f.contains_key(key) {
                    self.push(
                        K::InvalidValue,
                        key,
                        format!("`{key}` has no effect without `schedule`"),
                    );
                }
            }
        }
        let start_date = f.get("start_date").map(|v| {
            let s = self.non_blank_string(v, "start_date")?;
            if rustflow_core::parse_timestamp(&s).is_some() {
                Some(s)
            } else {
                self.push(
                    K::InvalidValue,
                    "start_date",
                    format!(
                        "`{s}` is not a valid start date (expected YYYY-MM-DD, or an RFC 3339 timestamp with Z or an offset, for example 2026-12-01T00:00:00+07:00)"
                    ),
                );
                None
            }
        });
        let run_immediately = match f.get("run_immediately") {
            None => Some(false),
            Some(Value::Bool(b)) => Some(*b),
            Some(other) => {
                self.wrong_type("run_immediately", "a boolean", other);
                None
            }
        };
        let bundle = f.get("bundle").map(|v| {
            let s = self.non_blank_string(v, "bundle")?;
            if is_bundle_label(&s) {
                Some(s)
            } else {
                self.push(
                    K::InvalidValue,
                    "bundle",
                    format!(
                        "`{s}` is not a valid bundle label ([A-Za-z0-9._-], 1-{MAX_BUNDLE_LABEL_LEN} characters)"
                    ),
                );
                None
            }
        });

        let max_active_runs = f.get("max_active_runs").map(|v| {
            self.int_in_range(v, "max_active_runs", 1, i64::from(MAX_ACTIVE_RUNS_LIMIT))
                .map(|n| n as u32)
        });
        let run_timeout_seconds = f.get("run_timeout_seconds").map(|v| {
            self.int_in_range(v, "run_timeout_seconds", 1, i64::MAX)
                .map(|n| n as u64)
        });
        let defaults = match f.get("defaults") {
            None => Some(TaskDefaults::default()),
            Some(v) => self.defaults(v),
        };
        let params = match f.get("params") {
            None => Some(BTreeMap::new()),
            Some(v) => self.params(v),
        };
        let tasks = self
            .required(&f, "", "tasks")
            .and_then(|v| self.tasks(v, defaults.as_ref()));
        if let (Some(tasks), Some(params)) = (&tasks, &params) {
            self.check_placeholders(tasks, params);
        }
        let trigger = match f.get("trigger") {
            None => Some(None),
            Some(v) => self.trigger(v).map(Some),
        };
        if let (Some(tasks), Some(Some(trigger))) = (&tasks, &trigger) {
            for name in &trigger.datasets {
                if let Some((id, _)) = tasks.iter().find(|(_, t)| t.produces.contains(name)) {
                    self.push(
                        K::InvalidValue,
                        "trigger.datasets",
                        format!(
                            "waits for `{name}`, which its own task `{id}` produces; a pipeline cannot trigger itself"
                        ),
                    );
                }
            }
        }

        let on_success = match f.get("on_success") {
            None => Some(None),
            Some(v) => self.hook(v, "on_success").map(Some),
        };
        let on_failure = match f.get("on_failure") {
            None => Some(None),
            Some(v) => self.hook(v, "on_failure").map(Some),
        };
        let on_finish = match f.get("on_finish") {
            None => Some(None),
            Some(v) => self.hook(v, "on_finish").map(Some),
        };
        if let Some(params) = &params {
            for (name, hook) in [
                ("on_success", &on_success),
                ("on_failure", &on_failure),
                ("on_finish", &on_finish),
            ] {
                if let Some(Some(h)) = hook {
                    self.check_hook_placeholders(name, h, params);
                }
            }
        }

        Some(PipelineSpec {
            version: version?,
            name: name?,
            project: project?,
            schedule: schedule.flatten(),
            timezone: timezone.flatten(),
            catchup: catchup?,
            start_date: start_date.flatten(),
            run_immediately: run_immediately?,
            bundle: bundle.flatten(),
            max_active_runs: max_active_runs.flatten(),
            run_timeout_seconds: run_timeout_seconds.flatten(),
            defaults: defaults?,
            params: params?,
            tasks: tasks?,
            trigger: trigger?,
            on_success: on_success?,
            on_failure: on_failure?,
            on_finish: on_finish?,
        })
    }

    /// Decode one hook (`on_success`, `on_failure` or `on_finish`).
    fn hook(&mut self, v: &Value, name: &str) -> Option<HookSpec> {
        let Value::Map(entries) = v else {
            self.wrong_type(name, "a mapping with `command`", v);
            return None;
        };
        let f = self.fields(entries, name, HOOK_FIELDS);
        let command = self
            .required(&f, name, "command")
            .and_then(|v| self.command(v, &join(name, "command")));
        let settings = self.task_settings(&f, name);
        let env = f
            .get("env")
            .map(|v| self.env(v, &join(name, "env")))
            .unwrap_or(Some(BTreeMap::new()));
        Some(HookSpec {
            command: command?,
            timeout_seconds: settings.timeout_seconds,
            max_attempts: settings.max_attempts,
            retry_delay_seconds: settings.retry_delay_seconds,
            idempotent: settings.idempotent.unwrap_or(false),
            env: env?,
        })
    }

    /// A hook command and literal env values may use `${params.NAME}` and
    /// `${run.FIELD}` only: hooks have no upstream tasks and are not mapped.
    fn check_hook_placeholders(
        &mut self,
        name: &str,
        hook: &HookSpec,
        params: &BTreeMap<String, ParamSpec>,
    ) {
        let command_path = join(name, "command");
        let mut texts: Vec<(String, &str)> = hook
            .command
            .iter()
            .enumerate()
            .map(|(i, a)| (index(&command_path, i), a.as_str()))
            .collect();
        for (var, v) in &hook.env {
            if let EnvValue::Literal(text) = v {
                texts.push((join(&join(name, "env"), var), text.as_str()));
            }
        }
        for (path, text) in texts {
            let pieces = match parse_template(text) {
                Ok(p) => p,
                Err(e) => {
                    self.push(K::InvalidValue, path, e.to_string());
                    continue;
                }
            };
            for piece in pieces {
                match piece {
                    Piece::Param(n) if !params.contains_key(&n) => self.push(
                        K::InvalidValue,
                        path.clone(),
                        format!("parameter `{n}` is not declared under `params`"),
                    ),
                    Piece::Output { .. } | Piece::Map { .. } => self.push(
                        K::InvalidValue,
                        path.clone(),
                        format!("`{name}` is a hook, so `${{output.…}}` and `${{map.…}}` placeholders are not allowed there"),
                    ),
                    _ => {}
                }
            }
        }
    }

    fn trigger(&mut self, v: &Value) -> Option<DatasetTrigger> {
        let Value::Map(entries) = v else {
            self.wrong_type("trigger", "a mapping with `datasets`", v);
            return None;
        };
        let errors_before = self.diags.len();
        let f = self.fields(entries, "trigger", TRIGGER_FIELDS);
        let datasets = self
            .required(&f, "trigger", "datasets")
            .and_then(|v| self.dataset_list(v, "trigger.datasets", MAX_TRIGGER_DATASETS));
        if datasets.as_ref().is_some_and(Vec::is_empty) {
            self.push(
                K::InvalidValue,
                "trigger.datasets",
                "must name at least one dataset".into(),
            );
        }
        let mode = match f.get("mode") {
            None => Some(DatasetMode::All),
            Some(Value::Str(s)) => match DatasetMode::parse(s) {
                Some(m) => Some(m),
                None => {
                    self.push(
                        K::InvalidValue,
                        "trigger.mode",
                        format!("unknown mode `{s}`; expected `all` or `any`"),
                    );
                    None
                }
            },
            Some(other) => {
                self.wrong_type("trigger.mode", "`all` or `any`", other);
                None
            }
        };
        if self.diags.len() != errors_before {
            return None;
        }
        Some(DatasetTrigger {
            datasets: datasets?,
            mode: mode?,
        })
    }

    /// A sequence of distinct dataset names, at most `max`.
    fn dataset_list(&mut self, v: &Value, path: &str, max: usize) -> Option<Vec<String>> {
        let Value::Seq(items) = v else {
            self.wrong_type(path, "a sequence of dataset names", v);
            return None;
        };
        let mut ok = true;
        if items.len() > max {
            self.push(
                K::InvalidValue,
                path,
                format!("at most {max} datasets are allowed"),
            );
            ok = false;
        }
        let mut out: Vec<String> = Vec::with_capacity(items.len());
        for (i, item) in items.iter().enumerate() {
            let p = index(path, i);
            match item {
                Value::Str(s) if !is_dataset_name(s) => {
                    self.push(
                        K::InvalidValue,
                        p,
                        format!(
                            "`{s}` is not a valid dataset name ([A-Za-z0-9_.:/-], 1-{MAX_DATASET_NAME_LEN} characters, starting with a letter, digit or `_`)"
                        ),
                    );
                    ok = false;
                }
                Value::Str(s) if out.contains(s) => {
                    self.push(
                        K::InvalidValue,
                        p,
                        format!("`{s}` is listed more than once"),
                    );
                    ok = false;
                }
                Value::Str(s) => out.push(s.clone()),
                other => {
                    self.wrong_type(&p, "a dataset name string", other);
                    ok = false;
                }
            }
        }
        ok.then_some(out)
    }

    fn params(&mut self, v: &Value) -> Option<BTreeMap<String, ParamSpec>> {
        let Value::Map(entries) = v else {
            self.wrong_type("params", "a mapping of parameter names to declarations", v);
            return None;
        };
        let errors_before = self.diags.len();
        if entries.len() > MAX_PARAMS {
            self.push(
                K::InvalidValue,
                "params",
                format!("at most {MAX_PARAMS} parameters are allowed"),
            );
        }
        let mut out = BTreeMap::new();
        for (name, decl) in entries {
            let path = join("params", name);
            if out.contains_key(name) {
                self.push(
                    K::DuplicateKey,
                    path,
                    format!("`{name}` is given more than once"),
                );
                continue;
            }
            if !is_param_name(name) {
                self.push(
                    K::InvalidValue,
                    path,
                    format!(
                        "`{name}` is not a valid parameter name ([A-Za-z0-9_-], 1-64 characters)"
                    ),
                );
                continue;
            }
            if let Some(p) = self.param(decl, &path) {
                out.insert(name.clone(), p);
            }
        }
        (self.diags.len() == errors_before).then_some(out)
    }

    fn param(&mut self, v: &Value, path: &str) -> Option<ParamSpec> {
        let Value::Map(entries) = v else {
            self.wrong_type(path, "a mapping with `type` and `default`", v);
            return None;
        };
        let errors_before = self.diags.len();
        let f = self.fields(entries, path, PARAM_FIELDS);
        let ty = self.required(&f, path, "type").and_then(|v| match v {
            Value::Str(s) => match ParamType::parse(s) {
                Some(t) => Some(t),
                None => {
                    self.push(
                        K::InvalidValue,
                        join(path, "type"),
                        format!("unknown parameter type `{s}`; expected one of: string, integer, number, boolean"),
                    );
                    None
                }
            },
            other => {
                self.wrong_type(&join(path, "type"), "a string", other);
                None
            }
        })?;
        let typed = |d: &mut Self, v: &Value, p: &str| -> Option<ParamValue> {
            let r = param_value(ty, v);
            if r.is_none() {
                d.wrong_type(p, ty.as_str(), v);
            }
            r
        };
        let default = self
            .required(&f, path, "default")
            .and_then(|v| typed(self, v, &join(path, "default")));
        let allowed = match f.get("allowed") {
            None => Vec::new(),
            Some(Value::Seq(items)) if !items.is_empty() => items
                .iter()
                .enumerate()
                .filter_map(|(i, v)| typed(self, v, &index(&join(path, "allowed"), i)))
                .collect(),
            Some(other) => {
                self.wrong_type(
                    &join(path, "allowed"),
                    "a non-empty sequence of values",
                    other,
                );
                Vec::new()
            }
        };
        let numeric = matches!(ty, ParamType::Integer | ParamType::Number);
        let bound = |d: &mut Self, key: &str| -> Option<ParamValue> {
            let v = f.get(key)?;
            if !numeric {
                d.push(
                    K::InvalidValue,
                    join(path, key),
                    format!("`{key}` applies only to integer and number parameters"),
                );
                return None;
            }
            typed(d, v, &join(path, key))
        };
        let min = bound(self, "min");
        let max = bound(self, "max");
        if self.diags.len() != errors_before {
            return None;
        }
        let spec = ParamSpec {
            ty,
            default: default?,
            allowed,
            min,
            max,
        };
        if let Err(why) = spec.check(&spec.default) {
            self.push(
                K::InvalidValue,
                join(path, "default"),
                format!("default {why}"),
            );
            return None;
        }
        Some(spec)
    }

    /// Placeholders in commands and environment values must parse, name
    /// declared parameters, and read outputs only of declared upstream
    /// tasks.
    fn check_placeholders(
        &mut self,
        tasks: &BTreeMap<TaskId, TaskSpec>,
        params: &BTreeMap<String, ParamSpec>,
    ) {
        for (id, task) in tasks {
            let base = join("tasks", id.as_str());
            if let Some(m) = &task.map
                && !task.depends_on.contains(&m.over)
            {
                self.push(
                    K::InvalidValue,
                    join(&join(&base, "map"), "over"),
                    format!(
                        "maps over the output of `{}`, which is not in this task's `depends_on`",
                        m.over
                    ),
                );
            }
            let mut texts: Vec<(String, &str)> = task
                .command
                .iter()
                .enumerate()
                .map(|(i, a)| (index(&join(&base, "command"), i), a.as_str()))
                .collect();
            for (name, v) in &task.env {
                if let EnvValue::Literal(text) = v {
                    texts.push((join(&join(&base, "env"), name), text.as_str()));
                }
            }
            for (path, text) in texts {
                let pieces = match parse_template(text) {
                    Ok(p) => p,
                    Err(e) => {
                        self.push(K::InvalidValue, path, e.to_string());
                        continue;
                    }
                };
                for piece in pieces {
                    match piece {
                        Piece::Param(n) if !params.contains_key(&n) => self.push(
                            K::InvalidValue,
                            path.clone(),
                            format!("parameter `{n}` is not declared under `params`"),
                        ),
                        Piece::Map { .. } if task.map.is_none() => self.push(
                            K::InvalidValue,
                            path.clone(),
                            "`${map.…}` placeholders are only allowed in a task with `map`".into(),
                        ),
                        Piece::Output { task: t, path: p } => {
                            let deps: Vec<&str> =
                                task.depends_on.iter().map(TaskId::as_str).collect();
                            if resolve_output(&t, &p, &deps).is_none() {
                                self.push(
                                    K::InvalidValue,
                                    path.clone(),
                                    format!("reads the output of `{t}`, which is not in this task's `depends_on`"),
                                );
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    /// The shared numeric/boolean task settings, as found in `defaults` and
    /// in a task. Missing keys are `None`; invalid ones are reported.
    fn task_settings(&mut self, f: &BTreeMap<&str, &Value>, path: &str) -> TaskDefaults {
        let timeout_seconds = f.get("timeout_seconds").and_then(|v| {
            self.int_in_range(v, &join(path, "timeout_seconds"), 1, i64::MAX)
                .map(|n| n as u64)
        });
        let max_attempts = f.get("max_attempts").and_then(|v| {
            self.int_in_range(
                v,
                &join(path, "max_attempts"),
                1,
                i64::from(MAX_ATTEMPTS_LIMIT),
            )
            .map(|n| n as u32)
        });
        let retry_delay_seconds = f.get("retry_delay_seconds").and_then(|v| {
            self.int_in_range(
                v,
                &join(path, "retry_delay_seconds"),
                0,
                i64::try_from(MAX_RETRY_DELAY_SECONDS).unwrap_or(i64::MAX),
            )
            .map(|n| n as u64)
        });
        let idempotent = f.get("idempotent").and_then(|v| match v {
            Value::Bool(b) => Some(*b),
            other => {
                self.wrong_type(&join(path, "idempotent"), "a boolean", other);
                None
            }
        });
        TaskDefaults {
            timeout_seconds,
            max_attempts,
            retry_delay_seconds,
            idempotent,
        }
    }

    fn defaults(&mut self, v: &Value) -> Option<TaskDefaults> {
        let Value::Map(entries) = v else {
            self.wrong_type("defaults", "a mapping of task settings", v);
            return None;
        };
        let errors_before = self.diags.len();
        let f = self.fields(entries, "defaults", DEFAULT_FIELDS);
        let d = self.task_settings(&f, "defaults");
        (self.diags.len() == errors_before).then_some(d)
    }

    fn tasks(
        &mut self,
        v: &Value,
        defaults: Option<&TaskDefaults>,
    ) -> Option<BTreeMap<TaskId, TaskSpec>> {
        let Value::Map(entries) = v else {
            self.wrong_type("tasks", "a mapping of task IDs to tasks", v);
            return None;
        };
        if entries.is_empty() {
            self.push(
                K::InvalidValue,
                "tasks",
                "must define at least one task".into(),
            );
            return None;
        }

        // Task IDs that were declared with a valid name, even if the body is
        // invalid. Dependencies on these are not reported as dangling.
        let mut declared: BTreeSet<&str> = BTreeSet::new();
        let mut decoded: BTreeMap<TaskId, TaskSpec> = BTreeMap::new();
        // The first `depends_on` of every task with a valid ID, decoded or not,
        // so a dangling dependency is reported even when other fields fail.
        let mut raw_deps: Vec<(String, &Value)> = Vec::new();
        let mut ok = true;

        for (key, body) in entries {
            let path = join("tasks", key);
            if declared.contains(key.as_str()) {
                self.push(
                    K::DuplicateTaskId,
                    path,
                    format!("task ID `{key}` is defined more than once"),
                );
                ok = false;
                continue;
            }
            let Some(id) = TaskId::parse(key) else {
                self.push(K::InvalidValue, path, identifier_rule(key));
                ok = false;
                continue;
            };
            declared.insert(key.as_str());
            let first_deps = match body {
                Value::Map(fields) => fields.iter().find(|(k, _)| k == "depends_on"),
                _ => None,
            };
            if let Some((_, deps)) = first_deps {
                raw_deps.push((join(&path, "depends_on"), deps));
            }
            match self.task(body, &path, defaults) {
                Some(spec) => {
                    decoded.insert(id, spec);
                }
                None => ok = false,
            }
        }

        for (path, deps) in raw_deps {
            let Value::Seq(items) = deps else { continue };
            for (i, item) in items.iter().enumerate() {
                let Value::Str(dep) = item else { continue };
                if TaskId::parse(dep).is_some() && !declared.contains(dep.as_str()) {
                    self.push(
                        K::DanglingDependency,
                        index(&path, i),
                        format!("depends on `{dep}`, which is not a task in this pipeline"),
                    );
                    ok = false;
                }
            }
        }

        ok.then_some(decoded)
    }

    fn task(&mut self, v: &Value, path: &str, defaults: Option<&TaskDefaults>) -> Option<TaskSpec> {
        let Value::Map(entries) = v else {
            self.wrong_type(path, "a mapping", v);
            return None;
        };
        let errors_before = self.diags.len();
        let f = self.fields(entries, path, TASK_FIELDS);

        let command = self
            .required(&f, path, "command")
            .and_then(|v| self.command(v, &join(path, "command")));
        let depends_on = f
            .get("depends_on")
            .map(|v| self.depends_on(v, &join(path, "depends_on")))
            .unwrap_or(Some(Vec::new()));
        let own = self.task_settings(&f, path);
        let env = f
            .get("env")
            .map(|v| self.env(v, &join(path, "env")))
            .unwrap_or(Some(BTreeMap::new()));
        let max_concurrency = f.get("max_concurrency").and_then(|v| {
            self.int_in_range(
                v,
                &join(path, "max_concurrency"),
                1,
                i64::from(MAX_CONCURRENCY_LIMIT),
            )
            .map(|n| n as u32)
        });

        let trigger_rule = match f.get("trigger_rule") {
            None => Some(TriggerRule::AllSuccess),
            Some(Value::Str(name)) => match TriggerRule::parse(name) {
                Some(r) => Some(r),
                None => {
                    let names: Vec<&str> = TriggerRule::ALL.iter().map(|r| r.as_str()).collect();
                    self.push(
                        K::InvalidValue,
                        join(path, "trigger_rule"),
                        format!(
                            "unknown trigger rule `{name}`; expected one of: {}",
                            names.join(", ")
                        ),
                    );
                    None
                }
            },
            Some(other) => {
                self.wrong_type(&join(path, "trigger_rule"), "a string", other);
                None
            }
        };
        let allow_failure = match f.get("allow_failure") {
            None => Some(false),
            Some(Value::Bool(b)) => Some(*b),
            Some(other) => {
                self.wrong_type(&join(path, "allow_failure"), "a boolean", other);
                None
            }
        };

        let map = match f.get("map") {
            None => Some(None),
            Some(v) => self.map(v, &join(path, "map")).map(Some),
        };
        let pool = match f.get("pool") {
            None => Some(None),
            Some(Value::Str(s)) if is_pool_name(s) => Some(Some(s.clone())),
            Some(Value::Str(s)) => {
                self.push(
                    K::InvalidValue,
                    join(path, "pool"),
                    format!("`{s}` is not a valid pool name ([A-Za-z0-9_-], 1-64 characters)"),
                );
                None
            }
            Some(other) => {
                self.wrong_type(&join(path, "pool"), "a pool name", other);
                None
            }
        };
        let (container, memory_bytes) = self.container(&f, path)?;
        let sensor = self.sensor(&f, path);
        let has_sensor = sensor.as_ref().is_some_and(Option::is_some);
        if has_sensor {
            for key in ["max_attempts", "retry_delay_seconds"] {
                if f.contains_key(key) {
                    self.push(
                        K::InvalidValue,
                        join(path, key),
                        format!(
                            "`{key}` does not apply to a sensor task; a sensor polls every \
                             `sensor.poke_interval_seconds` until `sensor.timeout_seconds`"
                        ),
                    );
                }
            }
            if matches!(f.get("runtime"), Some(Value::Str(s)) if s == "container") {
                self.push(
                    K::InvalidValue,
                    join(path, "sensor"),
                    "a sensor runs its probe as a process on a worker; `runtime: container` \
                     is not supported with `sensor`"
                        .into(),
                );
            }
        }
        let produces = match f.get("produces") {
            None => Some(Vec::new()),
            Some(v) => self.dataset_list(v, &join(path, "produces"), MAX_PRODUCES),
        };
        if f.contains_key("map") && produces.as_ref().is_some_and(|p| !p.is_empty()) {
            self.push(
                K::InvalidValue,
                join(path, "produces"),
                "a mapped task cannot produce datasets yet; let a task that depends on it produce them".into(),
            );
        }

        if self.diags.len() != errors_before {
            return None;
        }
        let d = defaults.cloned().unwrap_or_default();
        Some(TaskSpec {
            command: command?,
            depends_on: depends_on?,
            timeout_seconds: own.timeout_seconds.or(d.timeout_seconds),
            // A sensor polls; the retry settings, own or inherited, do not
            // apply to it (RF-104).
            max_attempts: if has_sensor {
                None
            } else {
                own.max_attempts.or(d.max_attempts)
            },
            retry_delay_seconds: if has_sensor {
                None
            } else {
                own.retry_delay_seconds.or(d.retry_delay_seconds)
            },
            idempotent: own.idempotent.or(d.idempotent).unwrap_or(false),
            env: env?,
            max_concurrency,
            trigger_rule: trigger_rule?,
            allow_failure: allow_failure?,
            map: map?,
            produces: produces?,
            pool: pool?,
            container,
            memory_bytes,
            sensor: sensor?,
        })
    }

    /// `runtime`, the container fields of a task (RF-120) and a process
    /// task's `resources.memory` (RF-113, ADR-033).
    fn container(
        &mut self,
        f: &BTreeMap<&str, &Value>,
        path: &str,
    ) -> Option<(Option<ContainerSpec>, Option<u64>)> {
        let is_container = match f.get("runtime") {
            None => false,
            Some(Value::Str(s)) if s == "process" => false,
            Some(Value::Str(s)) if s == "container" => true,
            Some(Value::Str(s)) => {
                self.push(
                    K::InvalidValue,
                    join(path, "runtime"),
                    format!("unknown runtime `{s}`; expected `process` or `container`"),
                );
                return None;
            }
            Some(other) => {
                self.wrong_type(&join(path, "runtime"), "`process` or `container`", other);
                return None;
            }
        };
        if !is_container {
            let mut ok = true;
            for key in CONTAINER_FIELDS {
                if *key == "resources" {
                    continue;
                }
                if f.contains_key(*key) {
                    self.push(
                        K::InvalidValue,
                        join(path, key),
                        format!("`{key}` needs `runtime: container`"),
                    );
                    ok = false;
                }
            }
            let mut memory_bytes = None;
            if let Some(v) = f.get("resources") {
                let errors_before = self.diags.len();
                let rp = join(path, "resources");
                match v {
                    Value::Map(entries) => {
                        let rf = self.fields(entries, &rp, RESOURCE_FIELDS);
                        if rf.contains_key("cpu") {
                            self.push(
                                K::InvalidValue,
                                join(&rp, "cpu"),
                                "`cpu` needs `runtime: container`; a process task has no CPU limit (ADR-033)"
                                    .into(),
                            );
                        }
                        if rf.contains_key("memory") {
                            memory_bytes = self
                                .quantity(
                                    rf.get("memory").copied(),
                                    &join(&rp, "memory"),
                                    parse_memory,
                                    "a memory amount such as \"512Mi\" or \"4Gi\" (6Mi to 16Ti)",
                                )
                                .map(|(_, n)| n);
                        }
                    }
                    other => self.wrong_type(&rp, "a mapping with `memory`", other),
                }
                if self.diags.len() != errors_before {
                    ok = false;
                }
            }
            return ok.then_some((None, memory_bytes));
        }
        let errors_before = self.diags.len();
        let image = self.required(f, path, "image").and_then(|v| match v {
            Value::Str(s)
                if !s.is_empty()
                    && s.len() <= 512
                    && !s.starts_with('-')
                    && s.bytes().all(|b| b.is_ascii_graphic()) =>
            {
                Some(s.clone())
            }
            Value::Str(s) => {
                self.push(
                    K::InvalidValue,
                    join(path, "image"),
                    format!("`{s}` is not a valid image reference"),
                );
                None
            }
            other => {
                self.wrong_type(&join(path, "image"), "an image reference", other);
                None
            }
        });
        let (mut cpu, mut memory) = (None, None);
        if let Some(v) = f.get("resources") {
            let rp = join(path, "resources");
            match v {
                Value::Map(entries) => {
                    let rf = self.fields(entries, &rp, RESOURCE_FIELDS);
                    cpu = self.quantity(
                        rf.get("cpu").copied(),
                        &join(&rp, "cpu"),
                        parse_cpu,
                        "a CPU amount such as \"2\", \"0.5\" or \"500m\" (10m to 1000)",
                    );
                    memory = self.quantity(
                        rf.get("memory").copied(),
                        &join(&rp, "memory"),
                        parse_memory,
                        "a memory amount such as \"512Mi\" or \"4Gi\" (6Mi to 16Ti)",
                    );
                }
                other => self.wrong_type(&rp, "a mapping with `cpu` and `memory`", other),
            }
        }
        let node_selector = self.string_map(
            f.get("node_selector").copied(),
            &join(path, "node_selector"),
            true,
        );
        let labels = self.string_map(f.get("labels").copied(), &join(path, "labels"), true);
        let annotations = self.string_map(
            f.get("annotations").copied(),
            &join(path, "annotations"),
            false,
        );
        if self.diags.len() != errors_before {
            return None;
        }
        Some((
            Some(ContainerSpec {
                image: image?,
                cpu_millis: cpu.as_ref().map(|(_, n)| *n),
                cpu: cpu.map(|(s, _)| s),
                memory_bytes: memory.as_ref().map(|(_, n)| *n),
                memory: memory.map(|(s, _)| s),
                node_selector: node_selector?,
                labels: labels?,
                annotations: annotations?,
            }),
            None,
        ))
    }

    /// An optional quantity written as a string (or a plain number).
    fn quantity(
        &mut self,
        v: Option<&Value>,
        path: &str,
        parse: fn(&str) -> Option<u64>,
        what: &str,
    ) -> Option<(String, u64)> {
        let text = match v? {
            Value::Str(s) => s.clone(),
            Value::Int(n) => n.to_string(),
            Value::Float(x) => x.to_string(),
            other => {
                self.wrong_type(path, what, other);
                return None;
            }
        };
        match parse(&text) {
            Some(n) => Some((text, n)),
            None => {
                self.push(K::InvalidValue, path, format!("`{text}` is not {what}"));
                None
            }
        }
    }

    /// A mapping of label-style keys to string values; with
    /// `label_values`, values must be valid label values too.
    fn string_map(
        &mut self,
        v: Option<&Value>,
        path: &str,
        label_values: bool,
    ) -> Option<BTreeMap<String, String>> {
        let Some(v) = v else {
            return Some(BTreeMap::new());
        };
        let Value::Map(entries) = v else {
            self.wrong_type(path, "a mapping of names to strings", v);
            return None;
        };
        let mut out = BTreeMap::new();
        let mut ok = true;
        if entries.len() > 64 {
            self.push(
                K::InvalidValue,
                path,
                "at most 64 entries are allowed".into(),
            );
            ok = false;
        }
        for (key, value) in entries {
            let p = join(path, key);
            if !is_label_key(key) {
                self.push(K::InvalidValue, &p, format!("`{key}` is not a valid key"));
                ok = false;
                continue;
            }
            if key.starts_with("rustflow.") {
                self.push(
                    K::InvalidValue,
                    &p,
                    format!("`{key}`: keys starting with `rustflow.` are RustFlow's own"),
                );
                ok = false;
                continue;
            }
            match value {
                Value::Str(s) if label_values && !is_label_value(s) => {
                    self.push(
                        K::InvalidValue,
                        &p,
                        format!("`{s}` is not a valid label value ([A-Za-z0-9._-], at most 63 characters)"),
                    );
                    ok = false;
                }
                Value::Str(s) if s.len() > 4096 || s.contains('\0') => {
                    self.push(
                        K::InvalidValue,
                        &p,
                        "must be at most 4096 characters without NUL".into(),
                    );
                    ok = false;
                }
                Value::Str(s) => {
                    out.insert(key.clone(), s.clone());
                }
                other => {
                    self.wrong_type(&p, "a string", other);
                    ok = false;
                }
            }
        }
        ok.then_some(out)
    }

    fn map(&mut self, v: &Value, path: &str) -> Option<MapSpec> {
        let Value::Map(entries) = v else {
            self.wrong_type(path, "a mapping with `over`", v);
            return None;
        };
        let errors_before = self.diags.len();
        let f = self.fields(entries, path, MAP_FIELDS);
        let over = self.required(&f, path, "over").and_then(|v| match v {
            Value::Str(s) => match TaskId::parse(s) {
                Some(id) => Some(id),
                None => {
                    self.push(K::InvalidValue, join(path, "over"), identifier_rule(s));
                    None
                }
            },
            other => {
                self.wrong_type(&join(path, "over"), "a task ID", other);
                None
            }
        });
        let list_path = match f.get("path") {
            None => Some(String::new()),
            Some(Value::Str(s))
                if !s.is_empty()
                    && s.split('.').all(|p| {
                        !p.is_empty()
                            && p.chars()
                                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
                    }) =>
            {
                Some(s.clone())
            }
            Some(Value::Str(s)) => {
                self.push(
                    K::InvalidValue,
                    join(path, "path"),
                    format!("`{s}` is not a dotted path of [A-Za-z0-9_-] segments"),
                );
                None
            }
            Some(other) => {
                self.wrong_type(&join(path, "path"), "a string", other);
                None
            }
        };
        let max_copies = match f.get("max_copies") {
            None => Some(DEFAULT_MAX_COPIES),
            Some(v) => self
                .int_in_range(v, &join(path, "max_copies"), 1, i64::from(MAX_COPIES_LIMIT))
                .map(|n| n as u32),
        };
        if self.diags.len() != errors_before {
            return None;
        }
        Some(MapSpec {
            over: over?,
            path: list_path?,
            max_copies: max_copies?,
        })
    }

    /// The `sensor` block of a task (RF-104).
    fn sensor(&mut self, f: &BTreeMap<&str, &Value>, path: &str) -> Option<Option<SensorSpec>> {
        let Some(v) = f.get("sensor") else {
            return Some(None);
        };
        let sp = join(path, "sensor");
        let Value::Map(entries) = v else {
            self.wrong_type(&sp, "a mapping with `timeout_seconds`", v);
            return None;
        };
        let errors_before = self.diags.len();
        let sf = self.fields(entries, &sp, SENSOR_FIELDS);
        let poke_interval_seconds = match sf.get("poke_interval_seconds") {
            None => Some(DEFAULT_POKE_INTERVAL_SECONDS),
            Some(v) => self
                .int_in_range(
                    v,
                    &join(&sp, "poke_interval_seconds"),
                    1,
                    i64::from(MAX_POKE_INTERVAL_SECONDS),
                )
                .map(|n| n as u32),
        };
        let timeout_seconds = self.required(&sf, &sp, "timeout_seconds").and_then(|v| {
            self.int_in_range(
                v,
                &join(&sp, "timeout_seconds"),
                1,
                i64::try_from(MAX_SENSOR_TIMEOUT_SECONDS).unwrap_or(i64::MAX),
            )
            .map(|n| n as u64)
        });
        if let (Some(poke), Some(timeout)) = (poke_interval_seconds, timeout_seconds)
            && u64::from(poke) > timeout
        {
            self.push(
                K::InvalidValue,
                join(&sp, "poke_interval_seconds"),
                format!(
                    "`{poke}` is longer than `timeout_seconds` {timeout}; the first poke \
                     could not finish before the wait bound"
                ),
            );
            return None;
        }
        if self.diags.len() != errors_before {
            return None;
        }
        Some(Some(SensorSpec {
            poke_interval_seconds: poke_interval_seconds?,
            timeout_seconds: timeout_seconds?,
        }))
    }

    fn command(&mut self, v: &Value, path: &str) -> Option<Vec<String>> {
        let Value::Seq(items) = v else {
            self.wrong_type(
                path,
                "a sequence of strings (argv), e.g. [\"python\", \"etl.py\"]",
                v,
            );
            return None;
        };
        if items.is_empty() {
            self.push(
                K::InvalidValue,
                path,
                "must contain at least the program to run".into(),
            );
            return None;
        }
        let mut argv = Vec::with_capacity(items.len());
        let mut ok = true;
        for (i, item) in items.iter().enumerate() {
            let p = index(path, i);
            match item {
                Value::Str(s) if i == 0 && s.is_empty() => {
                    self.push(K::InvalidValue, p, "program must not be empty".into());
                    ok = false;
                }
                Value::Str(s) if s.contains('\0') => {
                    self.push(K::InvalidValue, p, "must not contain NUL bytes".into());
                    ok = false;
                }
                Value::Str(s) => argv.push(s.clone()),
                other => {
                    self.wrong_type(&p, "a string", other);
                    ok = false;
                }
            }
        }
        ok.then_some(argv)
    }

    fn depends_on(&mut self, v: &Value, path: &str) -> Option<Vec<TaskId>> {
        let Value::Seq(items) = v else {
            self.wrong_type(path, "a sequence of task IDs", v);
            return None;
        };
        let mut out: Vec<TaskId> = Vec::with_capacity(items.len());
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        let mut ok = true;
        for (i, item) in items.iter().enumerate() {
            let p = index(path, i);
            match item {
                Value::Str(s) => match TaskId::parse(s) {
                    Some(_) if !seen.insert(s.as_str()) => {
                        self.push(
                            K::DuplicateDependency,
                            p,
                            format!("`{s}` is listed more than once"),
                        );
                        ok = false;
                    }
                    Some(id) => out.push(id),
                    None => {
                        self.push(K::InvalidValue, p, identifier_rule(s));
                        ok = false;
                    }
                },
                other => {
                    self.wrong_type(&p, "a task ID string", other);
                    ok = false;
                }
            }
        }
        ok.then_some(out)
    }

    fn env(&mut self, v: &Value, path: &str) -> Option<BTreeMap<String, EnvValue>> {
        let Value::Map(entries) = v else {
            self.wrong_type(path, "a mapping of variable names to values", v);
            return None;
        };
        let mut out = BTreeMap::new();
        let mut ok = true;
        for (name, value) in entries {
            let p = join(path, name);
            if out.contains_key(name) {
                self.push(
                    K::DuplicateKey,
                    p,
                    format!("`{name}` is given more than once"),
                );
                ok = false;
                continue;
            }
            if !is_env_name(name) {
                self.push(
                    K::InvalidValue,
                    p,
                    format!(
                        "`{name}` is not a valid environment variable name ([A-Za-z_][A-Za-z0-9_]*)"
                    ),
                );
                ok = false;
                continue;
            }
            if name.starts_with(RESERVED_ENV_PREFIX) {
                self.push(
                    K::InvalidValue,
                    p,
                    format!(
                        "`{name}`: names starting with {RESERVED_ENV_PREFIX} are set by RustFlow"
                    ),
                );
                ok = false;
                continue;
            }
            let parsed = match value {
                Value::Str(s) if s.contains('\0') => {
                    self.push(K::InvalidValue, p, "must not contain NUL bytes".into());
                    None
                }
                Value::Str(s) => Some(EnvValue::Literal(s.clone())),
                Value::Map(fields) => self.env_ref(fields, &p),
                other => {
                    self.wrong_type(
                        &p,
                        "a string or a reference mapping (`from_env`, `secret`, `variable` or `k8s_secret`)",
                        other,
                    );
                    None
                }
            };
            match parsed {
                Some(e) => {
                    out.insert(name.clone(), e);
                }
                None => ok = false,
            }
        }
        ok.then_some(out)
    }

    fn env_ref(&mut self, entries: &[(String, Value)], path: &str) -> Option<EnvValue> {
        let errors_before = self.diags.len();
        let f = self.fields(entries, path, ENV_REF_FIELDS);
        let present: Vec<&str> = ENV_REF_FIELDS
            .iter()
            .copied()
            .filter(|k| f.contains_key(k))
            .collect();
        let key = match present.as_slice() {
            [key] => *key,
            [] => {
                self.push(
                    K::MissingField,
                    path,
                    "expected exactly one of `from_env`, `secret`, `variable`, `k8s_secret`".into(),
                );
                return None;
            }
            many => {
                self.push(
                    K::InvalidValue,
                    path,
                    format!(
                        "`from_env`, `secret`, `variable` and `k8s_secret` cannot be combined (found {})",
                        many.join(", ")
                    ),
                );
                return None;
            }
        };
        let value = f[key];
        let p = join(path, key);
        let parsed = match key {
            "from_env" => match value {
                Value::Str(s) if is_env_name(s) => Some(EnvValue::FromEnv(s.clone())),
                Value::Str(s) => {
                    self.push(
                        K::InvalidValue,
                        p,
                        format!("`{s}` is not a valid environment variable name ([A-Za-z_][A-Za-z0-9_]*)"),
                    );
                    None
                }
                other => {
                    self.wrong_type(&p, "a string", other);
                    None
                }
            },
            "secret" => match value {
                Value::Str(s) => match parse_secret_ref(s) {
                    Ok(r) => Some(EnvValue::Secret(r)),
                    Err(why) => {
                        self.push(
                            K::InvalidValue,
                            p,
                            format!("`{s}` is not a valid secret reference: {why}"),
                        );
                        None
                    }
                },
                other => {
                    self.wrong_type(
                        &p,
                        "a string (`provider:name` or `provider:name#field`)",
                        other,
                    );
                    None
                }
            },
            "variable" => match value {
                Value::Str(s) if is_variable_name(s) => Some(EnvValue::Variable(s.clone())),
                Value::Str(s) => {
                    self.push(
                        K::InvalidValue,
                        p,
                        format!(
                            "`{s}` is not a valid variable name (1-{MAX_VARIABLE_NAME_LEN} characters of A-Z, a-z, 0-9, `_` or `-`)"
                        ),
                    );
                    None
                }
                other => {
                    self.wrong_type(&p, "a string", other);
                    None
                }
            },
            _ => match value {
                Value::Str(s) => match parse_k8s_secret_ref(s) {
                    Ok(r) => Some(EnvValue::K8sSecret(r)),
                    Err(why) => {
                        self.push(
                            K::InvalidValue,
                            p,
                            format!("`{s}` is not a valid Kubernetes Secret reference: {why}"),
                        );
                        None
                    }
                },
                other => {
                    self.wrong_type(&p, "a string (`secret-name#key`)", other);
                    None
                }
            },
        };
        if self.diags.len() != errors_before {
            return None;
        }
        parsed
    }
}

fn identifier_rule(s: &str) -> String {
    format!(
        "`{s}` is not a valid identifier: use 1-{MAX_ID_LEN} characters of A-Z, a-z, 0-9, `_`, `-` or `.`, starting with a letter, digit or `_`"
    )
}
