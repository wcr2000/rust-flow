//! Pipeline schema (RF-001), DAG validation and deterministic planning (RF-002).
//!
//! A pipeline document is decoded in two layers. A syntax layer ([`parse_yaml`])
//! turns YAML text into
//! a neutral [`Value`] tree that keeps mapping entries in source order,
//! duplicates included. [`decode`] then checks that tree against the v1 schema
//! and returns a typed [`PipelineSpec`] or every problem found as
//! [`Diagnostics`]. [`plan`] validates the dependency graph and builds an
//! [`ExecutionPlan`]. [`load_pipeline`] runs both layers on YAML text.
//!
//! Cron expressions for schedules are in [`cron`] (RF-006).
//!
//! See `specs/RF-001-pipeline-schema.md`, `specs/RF-002-dag-planning.md` and
//! `specs/RF-006-cron-and-manual-runs.md`.

pub mod cron;
mod diagnostic;
mod plan;
mod schema;
pub mod template;
mod value;
mod yaml;

pub use cron::valid_timezone_name;
pub use diagnostic::{Diagnostic, DiagnosticKind, Diagnostics};
pub use plan::{ExecutionPlan, plan};
pub use schema::{
    ContainerSpec, DEFAULT_MAX_COPIES, DEFAULT_POKE_INTERVAL_SECONDS, DEFAULT_POOL, DatasetMode,
    DatasetTrigger, EnvValue, HOOK_ON_FAILURE, HOOK_ON_FINISH, HOOK_ON_SUCCESS, HOOK_TASK_IDS,
    HookSpec, K8sSecretRef, MAX_ACTIVE_RUNS_LIMIT, MAX_ATTEMPTS_LIMIT, MAX_BUNDLE_LABEL_LEN,
    MAX_CONCURRENCY_LIMIT, MAX_COPIES_LIMIT, MAX_DATASET_NAME_LEN, MAX_ID_LEN,
    MAX_K8S_SECRET_KEY_LEN, MAX_K8S_SECRET_NAME_LEN, MAX_PARAMS, MAX_POKE_INTERVAL_SECONDS,
    MAX_PRODUCES, MAX_RETRY_DELAY_SECONDS, MAX_SECRET_FIELD_LEN, MAX_SECRET_NAME_LEN,
    MAX_SECRET_PROVIDER_LEN, MAX_SENSOR_TIMEOUT_SECONDS, MAX_TRIGGER_DATASETS,
    MAX_VARIABLE_NAME_LEN, MapSpec, ParamSpec, ParamType, ParamValue, PipelineSpec,
    RESERVED_ENV_PREFIX, SCHEMA_VERSION, SecretRef, SensorSpec, TaskDefaults, TaskId, TaskSpec,
    TriggerRule, decode, is_bundle_label, is_dataset_name, is_hook_task_id, is_label_key,
    is_label_value, is_pool_name, param_value, parse_cpu, parse_memory,
};
pub use value::Value;
pub use yaml::{MAX_YAML_BYTES, MAX_YAML_DEPTH, load_pipeline, parse_yaml};
