//! RF-005: retries, backoff, failure propagation and lease recovery.
//! See specs/RF-005-retry-and-recovery.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;
use std::time::Duration;

use rustflow_core::{AttemptState, RunState, TaskState, UnixMillis};
use rustflow_executor::{CancelToken, ProcessEnd, ProcessSpec, run};
use rustflow_scheduler::{
    AttemptEnd, DEFAULT_LEASE, DEFAULT_RETRY_DELAY, MAX_RETRY_DELAY, TaskPolicy,
    create_run_from_pipeline, decide, record_result, retry_delay, tick,
};
use rustflow_storage::{Claim, FinishOutcome, Store, TaskTransition, Trigger};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);

fn at(ms: i64) -> UnixMillis {
    UnixMillis(T0.0 + ms)
}

fn lease(now: UnixMillis) -> UnixMillis {
    UnixMillis(now.0 + i64::try_from(DEFAULT_LEASE.as_millis()).unwrap())
}

/// A fresh directory under the system temp dir, removed on drop.
struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!("rustflow-{tag}-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn start(store: &mut Store, pipeline: &str, now: UnixMillis) -> String {
    let created = create_run_from_pipeline(store, pipeline, "manual-1", Trigger::Manual, None, now)
        .expect("create run");
    let id = created.run_id().to_owned();
    tick(store, now).expect("first tick");
    id
}

fn state(store: &Store, run_id: &str, task: &str) -> TaskState {
    store.task(run_id, task).unwrap().expect("task").state
}

fn run_state(store: &Store, run_id: &str) -> RunState {
    store.run(run_id).unwrap().expect("run").state
}

fn claim(store: &mut Store, run_id: &str, task: &str, now: UnixMillis) -> Claim {
    store
        .claim(run_id, task, "worker-1", lease(now), now)
        .expect("claim")
}

/// Run a real process for the claimed attempt and record its result.
fn execute(store: &mut Store, c: &Claim, argv: &[&str], now: UnixMillis) -> FinishOutcome {
    let spec = ProcessSpec::new(argv.iter().map(|s| (*s).to_owned()).collect());
    let outcome = run(&spec, &CancelToken::new(), &mut |_| {});
    record_result(
        store,
        c.attempt_id,
        c.fence,
        &AttemptEnd::from(&outcome.end),
        now,
    )
    .expect("record")
}

fn policy(max_attempts: u32, idempotent: bool) -> TaskPolicy {
    TaskPolicy {
        max_attempts,
        retry_delay: Duration::from_secs(10),
        idempotent,
    }
}

// ---------------------------------------------------------------- backoff

#[test]
fn backoff_doubles_with_bounded_deterministic_jitter() {
    let base = Duration::from_secs(10);
    let mut previous = Duration::ZERO;
    for n in 1..=6u32 {
        let d = retry_delay(base, n, "run-1", "load");
        let plain = base * 2u32.pow(n - 1);
        assert!(d >= plain, "attempt {n}: {d:?} < {plain:?}");
        assert!(d <= plain + plain / 4, "attempt {n}: {d:?} jitter over 25%");
        assert!(d > previous, "delays grow");
        assert_eq!(d, retry_delay(base, n, "run-1", "load"), "deterministic");
        previous = d;
    }
    // Different tasks spread out.
    let spread: std::collections::BTreeSet<Duration> = (0..20)
        .map(|i| retry_delay(base, 3, "run-1", &format!("t{i}")))
        .collect();
    assert!(spread.len() > 1, "jitter varies with the task");
}

#[test]
fn backoff_is_capped_and_zero_base_retries_at_once() {
    assert_eq!(MAX_RETRY_DELAY, Duration::from_secs(86_400));
    // At the cap the base delay is 80 % of a day, so the 0-25 % jitter keeps
    // the total at or under a day and retries still spread out.
    let floor = MAX_RETRY_DELAY / 5 * 4;
    let mut seen = std::collections::BTreeSet::new();
    for task in ["t1", "t2", "t3", "t4", "t5", "t6", "t7", "t8"] {
        let d = retry_delay(Duration::from_secs(3600), 100, "r", task);
        assert!(d >= floor && d <= MAX_RETRY_DELAY, "{task}: {d:?}");
        seen.insert(d);
    }
    assert!(
        seen.len() > 1,
        "jitter must still spread retries at the cap"
    );
    assert_eq!(retry_delay(Duration::ZERO, 5, "r", "t"), Duration::ZERO);
    let huge = retry_delay(Duration::MAX, u32::MAX, "r", "t");
    assert!(huge >= floor && huge <= MAX_RETRY_DELAY, "{huge:?}");
}

#[test]
fn task_policy_comes_from_the_pipeline_with_defaults() {
    let spec = rustflow_dag::load_pipeline(
        "version: 1\nname: p\ntasks:\n  a:\n    command: [x]\n  b:\n    command: [x]\n    max_attempts: 4\n    retry_delay_seconds: 0\n    idempotent: true\n",
    )
    .unwrap();
    let a = TaskPolicy::from_spec(&spec.tasks["a"]);
    assert_eq!(
        (a.max_attempts, a.retry_delay, a.idempotent),
        (1, DEFAULT_RETRY_DELAY, false)
    );
    assert_eq!(DEFAULT_RETRY_DELAY, Duration::from_secs(10));
    let b = TaskPolicy::from_spec(&spec.tasks["b"]);
    assert_eq!(
        (b.max_attempts, b.retry_delay, b.idempotent),
        (4, Duration::ZERO, true)
    );
}

// ---------------------------------------------------------------- decisions

#[test]
fn decision_table_matches_the_spec() {
    let now = at(0);
    let p = policy(3, false);
    let cases: Vec<(AttemptEnd, u32, AttemptState, TaskState)> = vec![
        (
            AttemptEnd::Exited(0),
            1,
            AttemptState::Succeeded,
            TaskState::Succeeded,
        ),
        (
            AttemptEnd::Exited(2),
            1,
            AttemptState::Failed,
            TaskState::RetryWait,
        ),
        (
            AttemptEnd::Exited(2),
            3,
            AttemptState::Failed,
            TaskState::Failed,
        ),
        (
            AttemptEnd::Signaled(9),
            2,
            AttemptState::Failed,
            TaskState::RetryWait,
        ),
        (
            AttemptEnd::SpawnFailed("x: not found".into()),
            1,
            AttemptState::Failed,
            TaskState::RetryWait,
        ),
        (
            AttemptEnd::TimedOut,
            1,
            AttemptState::TimedOut,
            TaskState::RetryWait,
        ),
        (
            AttemptEnd::TimedOut,
            3,
            AttemptState::TimedOut,
            TaskState::Failed,
        ),
        (
            AttemptEnd::Canceled,
            1,
            AttemptState::Canceled,
            TaskState::Canceled,
        ),
        (
            AttemptEnd::LeaseExpired,
            1,
            AttemptState::Lost,
            TaskState::NeedsReview,
        ),
        (
            AttemptEnd::Unknown("status unreadable".into()),
            1,
            AttemptState::Lost,
            TaskState::NeedsReview,
        ),
    ];
    for (end, n, attempt_state, task_state) in cases {
        let f = decide(&end, n, &p, "r", "t", now);
        assert_eq!(
            (f.attempt_state, f.task_state),
            (attempt_state, task_state),
            "{end:?} on attempt {n}"
        );
        if task_state == TaskState::RetryWait {
            let wait = f.eligible_at.expect("retry time").0 - now.0;
            assert_eq!(
                wait,
                i64::try_from(retry_delay(p.retry_delay, n, "r", "t").as_millis()).unwrap()
            );
        } else {
            assert_eq!(f.eligible_at, None);
        }
    }
    assert_eq!(
        decide(&AttemptEnd::Exited(7), 1, &p, "r", "t", now).exit_code,
        Some(7)
    );
}

#[test]
fn unknown_outcome_is_retried_only_for_idempotent_tasks() {
    let now = at(0);
    let idem = policy(2, true);
    let f = decide(&AttemptEnd::LeaseExpired, 1, &idem, "r", "t", now);
    assert_eq!(
        (f.attempt_state, f.task_state),
        (AttemptState::Lost, TaskState::RetryWait)
    );
    let f = decide(&AttemptEnd::LeaseExpired, 2, &idem, "r", "t", now);
    assert_eq!(
        (f.attempt_state, f.task_state),
        (AttemptState::Lost, TaskState::Failed)
    );
    let f = decide(
        &AttemptEnd::LeaseExpired,
        1,
        &policy(5, false),
        "r",
        "t",
        now,
    );
    assert_eq!(
        f.task_state,
        TaskState::NeedsReview,
        "attempts left do not matter"
    );
}

#[test]
fn process_ends_map_to_attempt_ends() {
    assert_eq!(
        AttemptEnd::from(&ProcessEnd::Exited(3)),
        AttemptEnd::Exited(3)
    );
    assert_eq!(
        AttemptEnd::from(&ProcessEnd::Signaled(9)),
        AttemptEnd::Signaled(9)
    );
    assert_eq!(
        AttemptEnd::from(&ProcessEnd::TimedOut),
        AttemptEnd::TimedOut
    );
    assert_eq!(
        AttemptEnd::from(&ProcessEnd::Canceled),
        AttemptEnd::Canceled
    );
    assert_eq!(
        AttemptEnd::from(&ProcessEnd::SpawnFailed("x".into())),
        AttemptEnd::SpawnFailed("x".into())
    );
    assert_eq!(
        AttemptEnd::from(&ProcessEnd::WaitFailed("y".into())),
        AttemptEnd::Unknown("y".into())
    );
}

// ---------------------------------------------------------------- end to end

const FAILING: &str = "version: 1\nname: etl\ntasks:\n  extract:\n    command: [sh, -c, 'exit 3']\n    max_attempts: 2\n    retry_delay_seconds: 5\n  load:\n    command: [\"true\"]\n    depends_on: [extract]\n  report:\n    command: [\"true\"]\n    depends_on: [load]\n";

#[test]
fn nonzero_exit_retries_after_backoff_then_fails_and_propagates() {
    let mut store = Store::open_for_tests().unwrap();
    let run_id = start(&mut store, FAILING, at(0));
    assert_eq!(state(&store, &run_id, "extract"), TaskState::Ready);
    assert_eq!(state(&store, &run_id, "load"), TaskState::Pending);

    let c1 = claim(&mut store, &run_id, "extract", at(10));
    assert_eq!(
        execute(&mut store, &c1, &["sh", "-c", "exit 3"], at(20)),
        FinishOutcome::Accepted
    );
    let t = store.task(&run_id, "extract").unwrap().unwrap();
    assert_eq!(t.state, TaskState::RetryWait);
    let a1 = store.attempt(c1.attempt_id).unwrap().unwrap();
    assert_eq!((a1.state, a1.exit_code), (AttemptState::Failed, Some(3)));
    let wait = retry_delay(Duration::from_secs(5), 1, &run_id, "extract");
    let due = UnixMillis(at(20).0 + i64::try_from(wait.as_millis()).unwrap());
    assert_eq!(t.eligible_at, Some(due));

    // Not before the backoff has passed.
    tick(&mut store, UnixMillis(due.0 - 1)).unwrap();
    assert_eq!(state(&store, &run_id, "extract"), TaskState::RetryWait);
    tick(&mut store, due).unwrap();
    assert_eq!(state(&store, &run_id, "extract"), TaskState::Ready);

    let c2 = claim(&mut store, &run_id, "extract", due);
    assert_eq!(c2.number, 2);
    execute(&mut store, &c2, &["sh", "-c", "exit 3"], due);
    assert_eq!(state(&store, &run_id, "extract"), TaskState::Failed);
    // The bound holds: no third claim.
    assert!(
        store
            .claim(&run_id, "extract", "w", lease(due), due)
            .is_err()
    );

    let report = tick(&mut store, due).unwrap();
    assert_eq!(state(&store, &run_id, "load"), TaskState::UpstreamFailed);
    assert_eq!(state(&store, &run_id, "report"), TaskState::UpstreamFailed);
    assert_eq!(run_state(&store, &run_id), RunState::Failed);
    assert!(
        report
            .tasks
            .iter()
            .any(|c| c.task_id == "report" && c.to == TaskState::UpstreamFailed)
    );
}

#[test]
fn a_task_that_succeeds_on_a_later_attempt_lets_the_run_succeed() {
    let dir = TempDir::new("rf005-flaky");
    let counter = dir.path("count");
    // Fails twice, succeeds on the third attempt.
    let script = format!(
        "n=$(cat {c} 2>/dev/null || echo 0); n=$((n+1)); echo $n > {c}; [ $n -ge 3 ]",
        c = counter.display()
    );
    let pipeline = format!(
        "version: 1\nname: etl\ntasks:\n  flaky:\n    command: [sh, -c, '{script}']\n    max_attempts: 3\n    retry_delay_seconds: 0\n  after:\n    command: [\"true\"]\n    depends_on: [flaky]\n"
    );
    let mut store = Store::open_for_tests().unwrap();
    let run_id = start(&mut store, &pipeline, at(0));
    let argv = ["sh", "-c", script.as_str()];
    for n in 1..=3 {
        let now = at(n * 1000);
        tick(&mut store, now).unwrap();
        let c = claim(&mut store, &run_id, "flaky", now);
        assert_eq!(c.number, u32::try_from(n).unwrap());
        execute(&mut store, &c, &argv, now);
    }
    assert_eq!(state(&store, &run_id, "flaky"), TaskState::Succeeded);
    tick(&mut store, at(5000)).unwrap();
    assert_eq!(state(&store, &run_id, "after"), TaskState::Ready);
    assert_eq!(run_state(&store, &run_id), RunState::Running);
    let c = claim(&mut store, &run_id, "after", at(6000));
    execute(&mut store, &c, &["true"], at(6000));
    tick(&mut store, at(7000)).unwrap();
    assert_eq!(run_state(&store, &run_id), RunState::Succeeded);
    let attempts = store.attempts(&run_id).unwrap();
    assert_eq!(attempts.iter().filter(|a| a.task_id == "flaky").count(), 3);
}

#[test]
fn a_single_attempt_task_fails_without_retry() {
    let p = "version: 1\nname: etl\ntasks:\n  a:\n    command: [\"false\"]\n";
    let mut store = Store::open_for_tests().unwrap();
    let run_id = start(&mut store, p, at(0));
    let c = claim(&mut store, &run_id, "a", at(1));
    execute(&mut store, &c, &["false"], at(2));
    assert_eq!(state(&store, &run_id, "a"), TaskState::Failed);
    tick(&mut store, at(3)).unwrap();
    assert_eq!(run_state(&store, &run_id), RunState::Failed);
}

#[test]
fn only_the_failed_branch_is_blocked() {
    // a -> (b fails, c succeeds) -> d joins both; e depends on c only.
    let p = "version: 1\nname: etl\ntasks:\n  a:\n    command: [\"true\"]\n  b:\n    command: [\"false\"]\n    depends_on: [a]\n  c:\n    command: [\"true\"]\n    depends_on: [a]\n  d:\n    command: [\"true\"]\n    depends_on: [b, c]\n  e:\n    command: [\"true\"]\n    depends_on: [c]\n";
    let mut store = Store::open_for_tests().unwrap();
    let run_id = start(&mut store, p, at(0));
    let c = claim(&mut store, &run_id, "a", at(1));
    execute(&mut store, &c, &["true"], at(1));
    tick(&mut store, at(2)).unwrap();
    let cb = claim(&mut store, &run_id, "b", at(3));
    let cc = claim(&mut store, &run_id, "c", at(3));
    execute(&mut store, &cb, &["false"], at(4));
    execute(&mut store, &cc, &["true"], at(4));
    tick(&mut store, at(5)).unwrap();
    assert_eq!(state(&store, &run_id, "d"), TaskState::UpstreamFailed);
    assert_eq!(state(&store, &run_id, "e"), TaskState::Ready);
    assert_eq!(
        run_state(&store, &run_id),
        RunState::Running,
        "e still to run"
    );
    let ce = claim(&mut store, &run_id, "e", at(6));
    execute(&mut store, &ce, &["true"], at(6));
    tick(&mut store, at(7)).unwrap();
    assert_eq!(run_state(&store, &run_id), RunState::Failed);
}

// ---------------------------------------------------------------- recovery

const ONE_TASK: &str = "version: 1\nname: etl\ntasks:\n  load:\n    command: [\"true\"]\n    max_attempts: 3\n  after:\n    command: [\"true\"]\n    depends_on: [load]\n";

#[test]
fn an_expired_lease_after_a_crash_is_flagged_for_review_and_fenced() {
    let dir = TempDir::new("rf005-crash");
    let db = dir.path("rustflow.db");
    let (run_id, c) = {
        let mut store = Store::open(&db).unwrap();
        let run_id = start(&mut store, ONE_TASK, at(0));
        let c = claim(&mut store, &run_id, "load", at(1000));
        (run_id, c)
        // The process "crashes" here: the store is dropped, no result, no heartbeat.
    };
    let mut store = Store::open(&db).unwrap();
    let expiry = lease(at(1000));

    // The lease has not expired yet: nothing changes.
    let report = tick(&mut store, expiry).unwrap();
    assert!(report.lost.is_empty());
    assert_eq!(state(&store, &run_id, "load"), TaskState::Running);

    let report = tick(&mut store, UnixMillis(expiry.0 + 1)).unwrap();
    assert_eq!(report.lost, vec![c.attempt_id]);
    let a = store.attempt(c.attempt_id).unwrap().unwrap();
    assert_eq!(a.state, AttemptState::Lost);
    assert_eq!(state(&store, &run_id, "load"), TaskState::NeedsReview);
    assert_eq!(state(&store, &run_id, "after"), TaskState::Pending, "held");
    assert_eq!(run_state(&store, &run_id), RunState::NeedsReview);

    // The old process reports late: rejected by the fence.
    let late = record_result(
        &mut store,
        c.attempt_id,
        c.fence,
        &AttemptEnd::Exited(0),
        UnixMillis(expiry.0 + 5),
    )
    .unwrap();
    assert_eq!(late, FinishOutcome::Stale);
    assert_eq!(state(&store, &run_id, "load"), TaskState::NeedsReview);
    assert!(
        store
            .events(&run_id)
            .unwrap()
            .iter()
            .any(|e| e.kind == "stale_result")
    );

    // Repeating the tick changes nothing.
    let again = tick(&mut store, UnixMillis(expiry.0 + 10)).unwrap();
    assert!(again.lost.is_empty() && again.tasks.is_empty() && again.runs.is_empty());
}

#[test]
fn an_operator_can_resolve_a_task_in_review() {
    let mut store = Store::open_for_tests().unwrap();
    let run_id = start(&mut store, ONE_TASK, at(0));
    let c = claim(&mut store, &run_id, "load", at(1));
    tick(&mut store, UnixMillis(lease(at(1)).0 + 1)).unwrap();
    assert_eq!(state(&store, &run_id, "load"), TaskState::NeedsReview);
    let _ = c;

    store
        .transition_task(
            &TaskTransition {
                run_id: &run_id,
                task_id: "load",
                from: TaskState::NeedsReview,
                to: TaskState::Succeeded,
                eligible_at: None,
                reason: "operator checked the output",
            },
            at(100_000),
        )
        .unwrap();
    tick(&mut store, at(100_001)).unwrap();
    assert_eq!(state(&store, &run_id, "after"), TaskState::Ready);
    assert_eq!(run_state(&store, &run_id), RunState::Running);
}

#[test]
fn an_idempotent_task_is_retried_after_an_expired_lease() {
    let p = "version: 1\nname: etl\ntasks:\n  load:\n    command: [\"true\"]\n    max_attempts: 2\n    retry_delay_seconds: 0\n    idempotent: true\n";
    let mut store = Store::open_for_tests().unwrap();
    let run_id = start(&mut store, p, at(0));
    let c1 = claim(&mut store, &run_id, "load", at(1));
    let after_expiry = UnixMillis(lease(at(1)).0 + 1);
    tick(&mut store, after_expiry).unwrap();
    // Lost, then (zero backoff) ready again within the same tick.
    assert_eq!(state(&store, &run_id, "load"), TaskState::Ready);
    let c2 = claim(&mut store, &run_id, "load", after_expiry);
    assert!(
        c2.fence > c1.fence + 1,
        "lost bumps the fence, claim bumps again"
    );
    // The first process's result is stale; the second one counts.
    assert_eq!(
        record_result(
            &mut store,
            c1.attempt_id,
            c1.fence,
            &AttemptEnd::Exited(0),
            after_expiry
        )
        .unwrap(),
        FinishOutcome::Stale
    );
    assert_eq!(state(&store, &run_id, "load"), TaskState::Running);
    execute(&mut store, &c2, &["true"], after_expiry);
    tick(&mut store, after_expiry).unwrap();
    assert_eq!(run_state(&store, &run_id), RunState::Succeeded);
}

#[test]
fn an_idempotent_task_that_used_its_attempts_fails_after_an_expired_lease() {
    let p = "version: 1\nname: etl\ntasks:\n  load:\n    command: [\"true\"]\n    idempotent: true\n  after:\n    command: [\"true\"]\n    depends_on: [load]\n";
    let mut store = Store::open_for_tests().unwrap();
    let run_id = start(&mut store, p, at(0));
    claim(&mut store, &run_id, "load", at(1));
    tick(&mut store, UnixMillis(lease(at(1)).0 + 1)).unwrap();
    assert_eq!(state(&store, &run_id, "load"), TaskState::Failed);
    assert_eq!(state(&store, &run_id, "after"), TaskState::UpstreamFailed);
    assert_eq!(run_state(&store, &run_id), RunState::Failed);
}

#[test]
fn a_heartbeat_keeps_the_lease_alive() {
    let mut store = Store::open_for_tests().unwrap();
    let run_id = start(&mut store, ONE_TASK, at(0));
    let c = claim(&mut store, &run_id, "load", at(1));
    let later = UnixMillis(lease(at(1)).0 - 1);
    assert!(
        store
            .heartbeat(c.attempt_id, c.fence, lease(later))
            .unwrap()
    );
    let report = tick(&mut store, UnixMillis(lease(at(1)).0 + 1)).unwrap();
    assert!(report.lost.is_empty());
    assert_eq!(state(&store, &run_id, "load"), TaskState::Running);
}

#[test]
fn an_unreadable_exit_status_is_flagged_for_review() {
    let mut store = Store::open_for_tests().unwrap();
    let run_id = start(&mut store, ONE_TASK, at(0));
    let c = claim(&mut store, &run_id, "load", at(1));
    record_result(
        &mut store,
        c.attempt_id,
        c.fence,
        &AttemptEnd::Unknown("exit status unreadable".into()),
        at(2),
    )
    .unwrap();
    assert_eq!(state(&store, &run_id, "load"), TaskState::NeedsReview);
    let a = store.attempt(c.attempt_id).unwrap().unwrap();
    assert_eq!(a.state, AttemptState::Lost);
    assert_eq!(a.error.as_deref(), Some("exit status unreadable"));
}

// ---------------------------------------------------------------- cancel

#[test]
fn cancel_request_cancels_waiting_tasks_and_their_dependents() {
    let p = "version: 1\nname: etl\ntasks:\n  a:\n    command: [\"true\"]\n  b:\n    command: [\"true\"]\n  c:\n    command: [\"true\"]\n    depends_on: [a]\n";
    let mut store = Store::open_for_tests().unwrap();
    let run_id = start(&mut store, p, at(0));
    let ca = claim(&mut store, &run_id, "a", at(1));
    assert!(store.request_cancel(&run_id, at(2)).unwrap());
    tick(&mut store, at(3)).unwrap();
    assert_eq!(state(&store, &run_id, "b"), TaskState::Canceled);
    assert_eq!(state(&store, &run_id, "c"), TaskState::Canceled);
    assert_eq!(
        state(&store, &run_id, "a"),
        TaskState::Running,
        "the runner stops it"
    );
    assert_eq!(run_state(&store, &run_id), RunState::Running);
    record_result(
        &mut store,
        ca.attempt_id,
        ca.fence,
        &AttemptEnd::Canceled,
        at(4),
    )
    .unwrap();
    tick(&mut store, at(5)).unwrap();
    assert_eq!(run_state(&store, &run_id), RunState::Canceled);
}

#[test]
fn a_canceled_dependency_cancels_its_pending_dependents() {
    // No run cancel: `a` itself is canceled, so `b` is canceled by the
    // dependency rule, not by the cancel request.
    let p = "version: 1\nname: etl\ntasks:\n  a:\n    command: [\"true\"]\n  b:\n    command: [\"true\"]\n    depends_on: [a]\n";
    let mut store = Store::open_for_tests().unwrap();
    let run_id = start(&mut store, p, at(0));
    let ca = claim(&mut store, &run_id, "a", at(1));
    record_result(
        &mut store,
        ca.attempt_id,
        ca.fence,
        &AttemptEnd::Canceled,
        at(2),
    )
    .unwrap();
    assert!(!store.run(&run_id).unwrap().unwrap().cancel_requested);
    let report = tick(&mut store, at(3)).unwrap();
    assert!(
        report.tasks.iter().any(|c| c.task_id == "b"
            && c.from == TaskState::Pending
            && c.to == TaskState::Canceled)
    );
    assert_eq!(run_state(&store, &run_id), RunState::Canceled);
}

#[test]
fn a_cancel_request_also_cancels_a_task_in_review() {
    let p = "version: 1\nname: etl\ntasks:\n  a:\n    command: [\"true\"]\n  b:\n    command: [\"true\"]\n    depends_on: [a]\n";
    let mut store = Store::open_for_tests().unwrap();
    let run_id = start(&mut store, p, at(0));
    let ca = claim(&mut store, &run_id, "a", at(1));
    let expiry = lease(at(1));
    tick(&mut store, UnixMillis(expiry.0 + 1)).unwrap();
    assert_eq!(state(&store, &run_id, "a"), TaskState::NeedsReview);
    assert!(
        store
            .request_cancel(&run_id, UnixMillis(expiry.0 + 2))
            .unwrap()
    );
    tick(&mut store, UnixMillis(expiry.0 + 3)).unwrap();
    assert_eq!(state(&store, &run_id, "a"), TaskState::Canceled);
    assert_eq!(state(&store, &run_id, "b"), TaskState::Canceled);
    assert_eq!(run_state(&store, &run_id), RunState::Canceled);
    let _ = ca;
}

#[test]
fn a_run_with_a_broken_snapshot_is_skipped_and_others_continue() {
    let mut store = Store::open_for_tests().unwrap();
    let bad = store
        .create_run(
            &rustflow_storage::NewRun {
                workflow: "broken".into(),
                snapshot: "version: 1\nname: broken\ntasks: [not, a, map]\n".into(),
                project: "default".into(),
                run_key: "k-broken".into(),
                trigger: Trigger::Manual,
                logical_start: None,
                logical_end: None,
                tasks: vec![rustflow_storage::NewTask {
                    task_id: "a".into(),
                    max_attempts: 1,
                }],
            },
            at(0),
        )
        .unwrap()
        .run_id()
        .to_owned();
    let good = start(
        &mut store,
        "version: 1\nname: ok\ntasks:\n  a:\n    command: [\"true\"]\n",
        at(0),
    );
    let report = tick(&mut store, at(1)).unwrap();
    assert_eq!(report.skipped_runs.len(), 1, "{report:?}");
    assert_eq!(report.skipped_runs[0].0, bad);
    assert_eq!(state(&store, &good, "a"), TaskState::Ready);
    assert_eq!(run_state(&store, &good), RunState::Running);
    assert_eq!(run_state(&store, &bad), RunState::Queued);
}

#[test]
fn a_result_for_a_run_with_a_broken_snapshot_is_still_recorded() {
    let mut store = Store::open_for_tests().unwrap();
    let run_id = store
        .create_run(
            &rustflow_storage::NewRun {
                workflow: "broken".into(),
                snapshot: "not: [valid".into(),
                project: "default".into(),
                run_key: "k".into(),
                trigger: Trigger::Manual,
                logical_start: None,
                logical_end: None,
                tasks: vec![rustflow_storage::NewTask {
                    task_id: "a".into(),
                    max_attempts: 2,
                }],
            },
            at(0),
        )
        .unwrap()
        .run_id()
        .to_owned();
    store
        .transition_task(
            &TaskTransition {
                run_id: &run_id,
                task_id: "a",
                from: TaskState::Pending,
                to: TaskState::Ready,
                eligible_at: None,
                reason: "test",
            },
            at(1),
        )
        .unwrap();
    let c = claim(&mut store, &run_id, "a", at(2));
    let out = record_result(
        &mut store,
        c.attempt_id,
        c.fence,
        &AttemptEnd::Exited(3),
        at(3),
    )
    .unwrap();
    assert_eq!(out, FinishOutcome::Accepted);
    // Stored max_attempts (2) is used, with the default delay.
    let task = store.task(&run_id, "a").unwrap().unwrap();
    assert_eq!(task.state, TaskState::RetryWait);
    let delay = task.eligible_at.unwrap().0 - at(3).0;
    let base = i64::try_from(DEFAULT_RETRY_DELAY.as_millis()).unwrap();
    assert!(delay >= base && delay <= base * 5 / 4, "{delay}");
}

#[test]
fn expiry_does_nothing_if_the_lease_was_renewed_or_the_attempt_finished() {
    let p = "version: 1\nname: etl\ntasks:\n  a:\n    command: [\"true\"]\n";
    let mut store = Store::open_for_tests().unwrap();
    let run_id = start(&mut store, p, at(0));
    let c = claim(&mut store, &run_id, "a", at(1));
    let lost = rustflow_storage::Finish {
        attempt_state: AttemptState::Lost,
        exit_code: None,
        error: Some("lease expired".into()),
        task_state: TaskState::NeedsReview,
        eligible_at: None,
    };
    let events = store.events(&run_id).unwrap().len();
    // The lease has not ended yet (as if a heartbeat just renewed it).
    let out = store
        .expire_attempt(c.attempt_id, c.fence, &lost, at(2))
        .unwrap();
    assert_eq!(out, FinishOutcome::Stale);
    assert_eq!(state(&store, &run_id, "a"), TaskState::Running);
    assert_eq!(
        store.events(&run_id).unwrap().len(),
        events,
        "no event written"
    );
    // The attempt finished first; a late expiry writes nothing either.
    record_result(
        &mut store,
        c.attempt_id,
        c.fence,
        &AttemptEnd::Exited(0),
        at(3),
    )
    .unwrap();
    let events = store.events(&run_id).unwrap().len();
    let out = store
        .expire_attempt(c.attempt_id, c.fence, &lost, UnixMillis(lease(at(1)).0 + 1))
        .unwrap();
    assert_eq!(out, FinishOutcome::Stale);
    assert_eq!(state(&store, &run_id, "a"), TaskState::Succeeded);
    assert_eq!(
        store.events(&run_id).unwrap().len(),
        events,
        "no event written"
    );
}
