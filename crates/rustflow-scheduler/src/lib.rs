//! Scheduling for RustFlow: retries, failure propagation and lease recovery
//! (RF-005), cron schedules, timezones and manual runs (RF-006), and the
//! runner loop and operator decisions (RF-007).
//!
//! The crate has no threads of its own. A runner calls [`tick`] regularly and
//! [`record_result`] when an attempt ends; both are safe to repeat and to run
//! next to other writers, because every change is a compare-and-set in the
//! store. [`evaluate_schedules`] creates the runs that schedules make due.
//! See `specs/RF-005-retry-and-recovery.md` and
//! `specs/RF-006-cron-and-manual-runs.md`. [`Runner`] is the loop that
//! executes runs with the RF-004 executor (`specs/RF-007-cli-and-api.md`).

mod backfill;
mod datasets;
mod error;
mod evaluate;
mod params;
mod policy;
mod resolve;
mod rules;
mod runner;
pub mod schedule;
mod secrets;
mod tick;
pub mod tz;
mod unserved;

pub use backfill::{
    BackfillReport, BackfillRequest, BackfillRun, MAX_BACKFILL_RUNS, MAX_BACKFILL_TRUNCATED,
    backfill_schedule,
};
pub use datasets::{
    DatasetReport, DatasetRun, dataset_run_key, evaluate_datasets, evaluate_datasets_in,
    pause_dataset_trigger, register_dataset_trigger, resume_dataset_trigger,
};
pub use error::{Result, SchedulerError};
pub use evaluate::{
    MAX_CATCHUP_RUNS, MAX_MISSED_COUNT, MAX_TOKEN_LEN, MissedReport, ParamInput, ResumeOutcome,
    ScheduleReport, ScheduledRun, create_manual_run, create_manual_run_with_params,
    evaluate_schedules, pause_schedule, register_schedule, resume_schedule, valid_token,
};
pub use params::{effective_params, params_from_json, params_from_text};
pub use policy::{
    AttemptEnd, DEFAULT_LEASE, DEFAULT_RETRY_DELAY, MAX_RETRY_DELAY, SensorPolicy, TaskPolicy,
    attempt_bound, decide, decide_sensor, retry_delay,
};
pub use resolve::{Resolution, resolve_task};
pub use rules::resolve_rule;
pub use runner::{
    ContainerConfig, FinishedAttempt, Runner, RunnerConfig, StartedAttempt, StepReport,
    WORKER_HEARTBEAT_MS, container_task_key,
};
pub use rustflow_storage::WaitReason;
pub use rustflow_storage::{MissedBatch, MissedReason, ScheduleRecord};
pub use schedule::schedule_run_key;
pub use secrets::{
    MAX_SECRET_BYTES, ResolvedSecret, SECRET_COMMAND_ENV, SECRET_COMMAND_TIMEOUT, SECRETS_DIR_ENV,
    SecretConfig,
};
pub use tick::{
    RunChange, TaskChange, TickReport, create_run_from_pipeline, record_result,
    record_result_with_output, tick, tick_scoped,
};
pub use unserved::{ScalingSignals, scaling_signals, unserved_requirements};
