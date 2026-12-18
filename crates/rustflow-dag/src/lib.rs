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
//! See `specs/RF-001-pipeline-schema.md` and `specs/RF-002-dag-planning.md`.

mod diagnostic;
mod plan;
mod schema;
mod value;
mod yaml;

pub use diagnostic::{Diagnostic, DiagnosticKind, Diagnostics};
pub use plan::{ExecutionPlan, plan};
pub use schema::{
    EnvValue, MAX_ATTEMPTS_LIMIT, MAX_ID_LEN, MAX_RETRY_DELAY_SECONDS, PipelineSpec,
    SCHEMA_VERSION, TaskId, TaskSpec, decode,
};
pub use value::Value;
pub use yaml::{MAX_YAML_BYTES, MAX_YAML_DEPTH, load_pipeline, parse_yaml};
