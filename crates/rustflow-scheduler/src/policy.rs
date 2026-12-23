//! Pure retry policy: how an attempt ended, what the task becomes, and when
//! it may run again.

use std::time::Duration;

use rustflow_core::{AttemptState, TaskState, UnixMillis};
use rustflow_dag::{HookSpec, MAX_RETRY_DELAY_SECONDS, TaskSpec};
use rustflow_executor::ProcessEnd;
use rustflow_storage::Finish;

/// Base retry delay when a task does not set `retry_delay_seconds`.
pub const DEFAULT_RETRY_DELAY: Duration = Duration::from_secs(10);

/// Longest delay between attempts, jitter included (one day).
pub const MAX_RETRY_DELAY: Duration = Duration::from_secs(MAX_RETRY_DELAY_SECONDS);

/// Lease a runner should take per claim and keep extending with heartbeats.
pub const DEFAULT_LEASE: Duration = Duration::from_secs(30);

/// How an attempt ended, as far as the scheduler can tell.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptEnd {
    /// The process exited with this code.
    Exited(i32),
    /// The process was killed by a signal RustFlow did not send.
    Signaled(i32),
    /// The process could not be started.
    SpawnFailed(String),
    /// The timeout passed and the process was stopped.
    TimedOut,
    /// The attempt was canceled.
    Canceled,
    /// The lease expired without a result (crash or lost runner).
    LeaseExpired,
    /// The process ran but its outcome is unknown.
    Unknown(String),
    /// The process exited with 0 but its output (RF-111) was refused:
    /// too large or not JSON. Decided like a failure.
    BadOutput(String),
}

impl From<&ProcessEnd> for AttemptEnd {
    fn from(end: &ProcessEnd) -> Self {
        match end {
            ProcessEnd::Exited(c) => Self::Exited(*c),
            ProcessEnd::Signaled(s) => Self::Signaled(*s),
            ProcessEnd::TimedOut => Self::TimedOut,
            ProcessEnd::Canceled => Self::Canceled,
            ProcessEnd::SpawnFailed(m) => Self::SpawnFailed(m.clone()),
            ProcessEnd::WaitFailed(m) => Self::Unknown(m.clone()),
        }
    }
}

/// Retry settings of one task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskPolicy {
    /// Attempts including the first.
    pub max_attempts: u32,
    /// Base delay before the first retry.
    pub retry_delay: Duration,
    /// Whether an attempt with an unknown outcome may be retried automatically.
    pub idempotent: bool,
}

impl TaskPolicy {
    /// The policy a pipeline task declares, with the RF-005 defaults.
    pub fn from_spec(spec: &TaskSpec) -> Self {
        Self {
            max_attempts: spec.max_attempts.unwrap_or(1).max(1),
            retry_delay: spec
                .retry_delay_seconds
                .map_or(DEFAULT_RETRY_DELAY, Duration::from_secs),
            idempotent: spec.idempotent,
        }
    }

    /// The policy a hook declares, with the same defaults as a task that
    /// sets none of these (RF-112, ADR-032): one attempt, the default retry
    /// delay and `idempotent: false`.
    pub fn from_hook(hook: &HookSpec) -> Self {
        Self {
            max_attempts: hook.max_attempts.unwrap_or(1).max(1),
            retry_delay: hook
                .retry_delay_seconds
                .map_or(DEFAULT_RETRY_DELAY, Duration::from_secs),
            idempotent: hook.idempotent,
        }
    }
}

/// FNV-1a, 64 bit: a small, stable hash for deterministic jitter.
fn fnv1a(parts: &[&[u8]]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for (i, part) in parts.iter().enumerate() {
        if i > 0 {
            h ^= 0x1f;
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        for &b in *part {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    h
}

/// Delay before the retry that follows attempt `attempt` (1-based):
/// `base × 2^(attempt−1)`, capped at 80 % of [`MAX_RETRY_DELAY`], plus 0–25 %
/// deterministic jitter, so the total never exceeds [`MAX_RETRY_DELAY`] and
/// retries keep their spread at the cap. A zero base gives zero.
pub fn retry_delay(base: Duration, attempt: u32, run_id: &str, task_id: &str) -> Duration {
    if base.is_zero() {
        return Duration::ZERO;
    }
    let cap = MAX_RETRY_DELAY.as_millis();
    let exp = attempt.saturating_sub(1).min(64);
    let factor = 1u128.checked_shl(exp).unwrap_or(u128::MAX);
    let plain = base.as_millis().saturating_mul(factor).min(cap / 5 * 4);
    let h = fnv1a(&[
        run_id.as_bytes(),
        task_id.as_bytes(),
        &attempt.to_le_bytes(),
    ]);
    let jitter = plain * u128::from(h % 251) / 1000;
    let total = plain.saturating_add(jitter).min(cap);
    Duration::from_millis(u64::try_from(total).unwrap_or(u64::MAX))
}

fn plus(now: UnixMillis, d: Duration) -> UnixMillis {
    let ms = i64::try_from(d.as_millis()).unwrap_or(i64::MAX);
    UnixMillis(now.0.saturating_add(ms))
}

/// Polling settings of a sensor task (RF-104): a task that runs its
/// `command` as a probe every `poke_interval` until the probe exits 0 or the
/// `timeout` counted from the first poke's start has passed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SensorPolicy {
    /// Time between the end of one poke and the start of the next.
    pub poke_interval: Duration,
    /// Most time from the first poke's start until the task fails.
    pub timeout: Duration,
    /// Whether a poke whose outcome is unknown (a lost lease) may be
    /// re-polled automatically (RF-005).
    pub idempotent: bool,
}

impl SensorPolicy {
    /// The polling settings of `spec` if it is a sensor task.
    pub fn from_spec(spec: &TaskSpec) -> Option<Self> {
        let sensor = spec.sensor?;
        Some(Self {
            poke_interval: Duration::from_secs(u64::from(sensor.poke_interval_seconds)),
            timeout: Duration::from_secs(sensor.timeout_seconds),
            idempotent: spec.idempotent,
        })
    }

    /// The attempt bound stored for the task: the most pokes the wait bound
    /// allows, `ceil(timeout / poke_interval) + 1`, so the claim bound never
    /// blocks a poke the time bound allows.
    pub fn attempt_bound(&self) -> u32 {
        let interval = self.poke_interval.as_secs().max(1);
        let pokes = self.timeout.as_secs().div_ceil(interval).saturating_add(1);
        u32::try_from(pokes).unwrap_or(u32::MAX).max(1)
    }
}

/// The attempt bound stored with a task instance at run creation: a
/// sensor's derived poke bound, otherwise `max_attempts`.
pub fn attempt_bound(spec: &TaskSpec) -> u32 {
    match SensorPolicy::from_spec(spec) {
        Some(sensor) => sensor.attempt_bound(),
        None => spec.max_attempts.unwrap_or(1).max(1),
    }
}

/// Decide what a sensor's poke turns into (RF-104, ADR-011). `now` is the
/// end of the poke; `first_started_at` is when the task's first poke
/// started, which anchors the wait bound, and is `now` when there is none.
///
/// A poke that exits 0 succeeds the task. Not ready — a nonzero exit or the
/// per-poke timeout — is an answer, not a failure: the task waits in
/// `retry_wait` for the next poke, capped at the deadline, and fails with
/// `sensor timed out after <N>s` when a not-ready poke ends at or after it.
/// A poke whose outcome is unknown follows RF-005 (review, or re-poll when
/// the task is idempotent); a spawn failure, a signal, a refused output and
/// a cancel end the task as they would any other task.
pub fn decide_sensor(
    end: &AttemptEnd,
    policy: &SensorPolicy,
    first_started_at: Option<UnixMillis>,
    now: UnixMillis,
) -> Finish {
    let deadline = plus(first_started_at.unwrap_or(now), policy.timeout);
    let bound = format!("sensor timed out after {}s", policy.timeout.as_secs());
    let (attempt_state, exit_code, error) = match end {
        AttemptEnd::Exited(0) => (AttemptState::Succeeded, Some(0), None),
        AttemptEnd::Exited(c) => (AttemptState::Failed, Some(*c), None),
        AttemptEnd::TimedOut => (AttemptState::TimedOut, None, None),
        AttemptEnd::Canceled => (AttemptState::Canceled, None, None),
        AttemptEnd::LeaseExpired => (
            AttemptState::Lost,
            None,
            Some("lease expired without a result".to_owned()),
        ),
        AttemptEnd::Unknown(m) => (AttemptState::Lost, None, Some(m.clone())),
        AttemptEnd::Signaled(s) => (
            AttemptState::Failed,
            None,
            Some(format!("killed by signal {s}")),
        ),
        AttemptEnd::SpawnFailed(m) => (AttemptState::Failed, None, Some(m.clone())),
        AttemptEnd::BadOutput(m) => (AttemptState::Failed, Some(0), Some(m.clone())),
    };
    let not_ready = match end {
        AttemptEnd::Exited(0) => false,
        AttemptEnd::Exited(_) | AttemptEnd::TimedOut => true,
        AttemptEnd::LeaseExpired | AttemptEnd::Unknown(_) => policy.idempotent,
        AttemptEnd::Signaled(_)
        | AttemptEnd::SpawnFailed(_)
        | AttemptEnd::BadOutput(_)
        | AttemptEnd::Canceled => false,
    };
    if not_ready && now.0 >= deadline.0 {
        return Finish {
            attempt_state,
            exit_code,
            error: Some(bound),
            task_state: TaskState::Failed,
            eligible_at: None,
        };
    }
    if not_ready {
        let next = plus(now, policy.poke_interval);
        return Finish {
            attempt_state,
            exit_code,
            error: match attempt_state {
                AttemptState::Lost => error,
                _ => None,
            },
            task_state: TaskState::RetryWait,
            eligible_at: Some(UnixMillis(next.0.min(deadline.0))),
        };
    }
    let task_state = match attempt_state {
        AttemptState::Succeeded => TaskState::Succeeded,
        AttemptState::Canceled => TaskState::Canceled,
        AttemptState::Lost => TaskState::NeedsReview,
        _ => TaskState::Failed,
    };
    Finish {
        attempt_state,
        exit_code,
        error,
        task_state,
        eligible_at: None,
    }
}

/// Decide what attempt number `attempt` of a task with `policy` turns into,
/// per the table in the RF-005 spec. `run_id` and `task_id` seed the jitter.
pub fn decide(
    end: &AttemptEnd,
    attempt: u32,
    policy: &TaskPolicy,
    run_id: &str,
    task_id: &str,
    now: UnixMillis,
) -> Finish {
    let can_retry = attempt < policy.max_attempts;
    let retry_or_fail = || {
        if can_retry {
            (
                TaskState::RetryWait,
                Some(plus(
                    now,
                    retry_delay(policy.retry_delay, attempt, run_id, task_id),
                )),
            )
        } else {
            (TaskState::Failed, None)
        }
    };
    let (attempt_state, exit_code, error) = match end {
        AttemptEnd::Exited(0) => (AttemptState::Succeeded, Some(0), None),
        AttemptEnd::Exited(c) => (AttemptState::Failed, Some(*c), None),
        AttemptEnd::Signaled(s) => (
            AttemptState::Failed,
            None,
            Some(format!("killed by signal {s}")),
        ),
        AttemptEnd::SpawnFailed(m) => (AttemptState::Failed, None, Some(m.clone())),
        AttemptEnd::TimedOut => (AttemptState::TimedOut, None, Some("timed out".to_owned())),
        AttemptEnd::Canceled => (AttemptState::Canceled, None, None),
        AttemptEnd::LeaseExpired => (
            AttemptState::Lost,
            None,
            Some("lease expired without a result".to_owned()),
        ),
        AttemptEnd::Unknown(m) => (AttemptState::Lost, None, Some(m.clone())),
        AttemptEnd::BadOutput(m) => (AttemptState::Failed, Some(0), Some(m.clone())),
    };
    let (task_state, eligible_at) = match attempt_state {
        AttemptState::Succeeded => (TaskState::Succeeded, None),
        AttemptState::Canceled => (TaskState::Canceled, None),
        AttemptState::Lost if !policy.idempotent => (TaskState::NeedsReview, None),
        // Failed, timed out, or lost on an idempotent task. (`Running` is never
        // produced above.)
        _ => retry_or_fail(),
    };
    Finish {
        attempt_state,
        exit_code,
        error,
        task_state,
        eligible_at,
    }
}
