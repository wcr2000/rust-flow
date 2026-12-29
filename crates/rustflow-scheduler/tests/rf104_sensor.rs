//! RF-104: sensors — polling a probe with a bounded wait.
//! See specs/RF-104-sensors.md and docs/adr/ADR-011-sensors.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;
use std::time::{Duration, Instant};

use rustflow_core::{AttemptState, Clock, RunState, SystemClock, TaskState, UnixMillis};
use rustflow_scheduler::{
    AttemptEnd, Runner, RunnerConfig, SensorPolicy, attempt_bound, create_run_from_pipeline,
    decide_sensor, record_result, tick,
};
use rustflow_storage::{AttemptRecord, Claim, FinishOutcome, Store, Trigger};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);

fn at(ms: i64) -> UnixMillis {
    UnixMillis(T0.0 + ms)
}

fn now() -> UnixMillis {
    SystemClock.now()
}

fn sensor(poke: u64, timeout: u64) -> SensorPolicy {
    SensorPolicy {
        poke_interval: Duration::from_secs(poke),
        timeout: Duration::from_secs(timeout),
        idempotent: false,
    }
}

// ---------------------------------------------------------------- pure policy

#[test]
fn attempt_bound_is_the_pokes_the_wait_allows() {
    assert_eq!(sensor(30, 3_600).attempt_bound(), 121); // 120 + 1
    assert_eq!(sensor(3_600, 3_600).attempt_bound(), 2); // one poke at the bound
    assert_eq!(sensor(1, 604_800).attempt_bound(), 604_801);
    assert_eq!(sensor(10, 25).attempt_bound(), 4, "ceil(25 / 10) + 1");

    let spec = rustflow_dag::load_pipeline(
        "version: 1\nname: p\ntasks:\n  wait:\n    command: [probe]\n    sensor:\n      poke_interval_seconds: 10\n      timeout_seconds: 25\n  plain:\n    command: [probe]\n    max_attempts: 3\n    retry_delay_seconds: 0\n",
    )
    .unwrap();
    let wait = &spec.tasks["wait"];
    assert_eq!(SensorPolicy::from_spec(wait).unwrap().attempt_bound(), 4);
    assert_eq!(attempt_bound(wait), 4, "a sensor stores its derived bound");
    let plain = &spec.tasks["plain"];
    assert!(SensorPolicy::from_spec(plain).is_none());
    assert_eq!(
        attempt_bound(plain),
        3,
        "an ordinary task keeps max_attempts"
    );
}

#[test]
fn decision_table_matches_the_spec() {
    let p = sensor(10, 60);
    let cases: Vec<(AttemptEnd, AttemptState, TaskState)> = vec![
        (
            AttemptEnd::Exited(0),
            AttemptState::Succeeded,
            TaskState::Succeeded,
        ),
        (
            AttemptEnd::Exited(4),
            AttemptState::Failed,
            TaskState::RetryWait,
        ),
        (
            AttemptEnd::TimedOut,
            AttemptState::TimedOut,
            TaskState::RetryWait,
        ),
        (
            AttemptEnd::Canceled,
            AttemptState::Canceled,
            TaskState::Canceled,
        ),
        (
            AttemptEnd::LeaseExpired,
            AttemptState::Lost,
            TaskState::NeedsReview,
        ),
        (
            AttemptEnd::Unknown("status unreadable".into()),
            AttemptState::Lost,
            TaskState::NeedsReview,
        ),
        (
            AttemptEnd::Signaled(9),
            AttemptState::Failed,
            TaskState::Failed,
        ),
        (
            AttemptEnd::SpawnFailed("x: not found".into()),
            AttemptState::Failed,
            TaskState::Failed,
        ),
        (
            AttemptEnd::BadOutput("output too large".into()),
            AttemptState::Failed,
            TaskState::Failed,
        ),
    ];
    for (end, attempt_state, task_state) in cases {
        let f = decide_sensor(&end, &p, Some(at(0)), at(0));
        assert_eq!(
            (f.attempt_state, f.task_state),
            (attempt_state, task_state),
            "{end:?}"
        );
        if task_state == TaskState::RetryWait {
            assert_eq!(f.eligible_at, Some(at(10_000)), "{end:?}");
        } else {
            assert_eq!(f.eligible_at, None, "{end:?}");
        }
    }
    let ok = decide_sensor(&AttemptEnd::Exited(0), &p, Some(at(0)), at(1_000));
    assert_eq!((ok.exit_code, ok.error), (Some(0), None));
    let not_ready = decide_sensor(&AttemptEnd::Exited(4), &p, Some(at(0)), at(0));
    assert_eq!(
        (not_ready.exit_code, not_ready.error),
        (Some(4), None),
        "not ready keeps the exit code and has no error text"
    );
    let timed_out = decide_sensor(&AttemptEnd::TimedOut, &p, Some(at(0)), at(0));
    assert_eq!((timed_out.exit_code, timed_out.error), (None, None));
    let signaled = decide_sensor(&AttemptEnd::Signaled(9), &p, Some(at(0)), at(0));
    assert_eq!(signaled.error.as_deref(), Some("killed by signal 9"));
    let spawn = decide_sensor(
        &AttemptEnd::SpawnFailed("x: not found".into()),
        &p,
        Some(at(0)),
        at(0),
    );
    assert_eq!(spawn.error.as_deref(), Some("x: not found"));
    let bad = decide_sensor(
        &AttemptEnd::BadOutput("output too large".into()),
        &p,
        Some(at(0)),
        at(0),
    );
    assert_eq!(
        (bad.exit_code, bad.error.as_deref()),
        (Some(0), Some("output too large"))
    );
    let lost = decide_sensor(&AttemptEnd::LeaseExpired, &p, Some(at(0)), at(0));
    assert_eq!(
        lost.error.as_deref(),
        Some("lease expired without a result")
    );
}

#[test]
fn not_ready_waits_for_the_interval_capped_at_the_deadline() {
    let p = sensor(10, 60);
    // An ordinary not-ready poke: the next one is interval seconds later.
    let f = decide_sensor(&AttemptEnd::Exited(4), &p, Some(at(0)), at(5_000));
    assert_eq!(f.eligible_at, Some(at(15_000)));
    // The interval would pass the deadline (first poke at 0 + 60s): the next
    // poke is scheduled at the deadline itself, not after it.
    let f = decide_sensor(&AttemptEnd::Exited(4), &p, Some(at(0)), at(59_999));
    assert_eq!(f.task_state, TaskState::RetryWait);
    assert_eq!(f.eligible_at, Some(at(60_000)));
    // Without a recorded first start the bound is counted from now.
    let f = decide_sensor(&AttemptEnd::Exited(4), &p, None, at(0));
    assert_eq!(f.eligible_at, Some(at(10_000)));
    // An idempotent sensor re-polls a poke whose lease expired, and the
    // deadline still applies.
    let mut idem = p;
    idem.idempotent = true;
    let f = decide_sensor(&AttemptEnd::LeaseExpired, &idem, Some(at(0)), at(5_000));
    assert_eq!(
        (f.attempt_state, f.task_state, f.eligible_at),
        (AttemptState::Lost, TaskState::RetryWait, Some(at(15_000)))
    );
}

#[test]
fn a_not_ready_poke_at_the_deadline_fails_the_task() {
    let p = sensor(10, 60);
    // Ending exactly at the deadline counts as at it.
    let f = decide_sensor(&AttemptEnd::Exited(4), &p, Some(at(0)), at(60_000));
    assert_eq!(
        (f.attempt_state, f.task_state),
        (AttemptState::Failed, TaskState::Failed)
    );
    assert_eq!((f.exit_code, f.eligible_at), (Some(4), None));
    assert_eq!(f.error.as_deref(), Some("sensor timed out after 60s"));
    // A per-poke timeout at the deadline keeps its timed_out attempt state.
    let f = decide_sensor(&AttemptEnd::TimedOut, &p, Some(at(0)), at(61_000));
    assert_eq!(
        (f.attempt_state, f.task_state),
        (AttemptState::TimedOut, TaskState::Failed)
    );
    assert_eq!(f.error.as_deref(), Some("sensor timed out after 60s"));
    // An idempotent re-poke past the deadline fails the same way.
    let mut idem = p;
    idem.idempotent = true;
    let f = decide_sensor(&AttemptEnd::LeaseExpired, &idem, Some(at(0)), at(60_000));
    assert_eq!(
        (f.attempt_state, f.task_state),
        (AttemptState::Lost, TaskState::Failed)
    );
    assert_eq!(f.error.as_deref(), Some("sensor timed out after 60s"));
    // A probe that is ready succeeds, even late: the bound fails a poke
    // that is not ready, it does not refuse a ready one.
    let f = decide_sensor(&AttemptEnd::Exited(0), &p, Some(at(0)), at(61_000));
    assert_eq!(f.task_state, TaskState::Succeeded);
}

// ---------------------------------------------------------------- the store

/// poke 10s, timeout 25s: bound ceil(25 / 10) + 1 = 4 pokes.
const POLL: &str = "version: 1\nname: poll\ntasks:\n  wait:\n    command: [probe]\n    sensor:\n      poke_interval_seconds: 10\n      timeout_seconds: 25\n  after:\n    command: [\"true\"]\n    depends_on: [wait]\n";

/// poke 10s, timeout 30s, idempotent.
const POLL_IDEMPOTENT: &str = "version: 1\nname: poll_idem\ntasks:\n  wait:\n    command: [probe]\n    idempotent: true\n    sensor:\n      poke_interval_seconds: 10\n      timeout_seconds: 30\n";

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

fn claim(store: &mut Store, run_id: &str, task: &str, now: UnixMillis) -> Claim {
    store
        .claim(run_id, task, "worker-1", UnixMillis(now.0 + 30_000), now)
        .expect("claim")
}

fn poke(store: &mut Store, c: &Claim, end: &AttemptEnd, now: UnixMillis) -> FinishOutcome {
    record_result(store, c.attempt_id, c.fence, end, now).expect("record")
}

#[test]
fn the_stored_attempt_bound_and_the_poll_cycle() {
    let mut store = Store::open_for_tests().unwrap();
    let run_id = start(&mut store, POLL, at(0));
    let wait = store.task(&run_id, "wait").unwrap().unwrap();
    assert_eq!(wait.state, TaskState::Ready);
    assert_eq!(wait.max_attempts, 4, "ceil(25 / 10) + 1 pokes");
    assert_eq!(state(&store, &run_id, "after"), TaskState::Pending);

    // First poke starts at T0+1s and is not ready: the task waits in
    // retry_wait with no error text and is not failed.
    let c1 = claim(&mut store, &run_id, "wait", at(1_000));
    assert_eq!(
        poke(&mut store, &c1, &AttemptEnd::Exited(1), at(2_000)),
        FinishOutcome::Accepted
    );
    let t = store.task(&run_id, "wait").unwrap().unwrap();
    assert_eq!(
        (t.state, t.eligible_at),
        (TaskState::RetryWait, Some(at(12_000))),
        "the next poke is due interval seconds after this one ended"
    );
    let a1 = store.attempt(c1.attempt_id).unwrap().unwrap();
    assert_eq!(
        (a1.state, a1.exit_code, a1.error),
        (AttemptState::Failed, Some(1), None)
    );
    assert_eq!(
        store.run(&run_id).unwrap().unwrap().state,
        RunState::Running
    );

    // The tick leaves it waiting until the interval has passed.
    tick(&mut store, at(11_999)).unwrap();
    assert_eq!(state(&store, &run_id, "wait"), TaskState::RetryWait);
    tick(&mut store, at(12_000)).unwrap();
    assert_eq!(state(&store, &run_id, "wait"), TaskState::Ready);

    // Second poke, then the third before the deadline: the wait bound is
    // the first poke's start (T0+1s) plus 25s, T0+26s, so the next poke is
    // scheduled at the deadline itself.
    let c2 = claim(&mut store, &run_id, "wait", at(12_000));
    assert_eq!(
        poke(&mut store, &c2, &AttemptEnd::Exited(1), at(12_100)),
        FinishOutcome::Accepted
    );
    let t = store.task(&run_id, "wait").unwrap().unwrap();
    assert_eq!(t.eligible_at, Some(at(22_100)));
    tick(&mut store, at(22_100)).unwrap();
    let c3 = claim(&mut store, &run_id, "wait", at(22_100));
    assert_eq!(
        poke(&mut store, &c3, &AttemptEnd::Exited(1), at(23_000)),
        FinishOutcome::Accepted
    );
    let t = store.task(&run_id, "wait").unwrap().unwrap();
    assert_eq!(
        (t.state, t.eligible_at),
        (TaskState::RetryWait, Some(at(26_000))),
        "capped at the deadline, not end + interval"
    );

    // The last poke the bound allows: it ends at the deadline not ready.
    tick(&mut store, at(26_000)).unwrap();
    assert_eq!(state(&store, &run_id, "wait"), TaskState::Ready);
    let c4 = claim(&mut store, &run_id, "wait", at(26_000));
    assert_eq!(c4.number, 4);
    assert_eq!(
        poke(&mut store, &c4, &AttemptEnd::Exited(1), at(26_050)),
        FinishOutcome::Accepted
    );
    let t = store.task(&run_id, "wait").unwrap().unwrap();
    assert_eq!(t.state, TaskState::Failed);
    let a4 = store.attempt(c4.attempt_id).unwrap().unwrap();
    assert_eq!((a4.state, a4.exit_code), (AttemptState::Failed, Some(1)));
    assert_eq!(a4.error.as_deref(), Some("sensor timed out after 25s"));

    // The dependent follows its rule and the run fails.
    tick(&mut store, at(26_100)).unwrap();
    assert_eq!(state(&store, &run_id, "after"), TaskState::UpstreamFailed);
    assert_eq!(store.run(&run_id).unwrap().unwrap().state, RunState::Failed);
}

#[test]
fn cancelling_a_waiting_sensor_cancels_the_run() {
    let mut store = Store::open_for_tests().unwrap();
    let run_id = start(&mut store, POLL, at(0));
    let c1 = claim(&mut store, &run_id, "wait", at(1_000));
    poke(&mut store, &c1, &AttemptEnd::Exited(1), at(2_000));
    assert_eq!(state(&store, &run_id, "wait"), TaskState::RetryWait);
    assert!(store.request_cancel(&run_id, at(5_000)).unwrap());
    tick(&mut store, at(5_000)).unwrap();
    assert_eq!(state(&store, &run_id, "wait"), TaskState::Canceled);
    assert_eq!(state(&store, &run_id, "after"), TaskState::Canceled);
    assert_eq!(
        store.run(&run_id).unwrap().unwrap().state,
        RunState::Canceled
    );
}

#[test]
fn a_poke_whose_lease_expired_follows_the_rf005_rule() {
    // Not idempotent: the task waits for review.
    let mut store = Store::open_for_tests().unwrap();
    let run_id = start(&mut store, POLL, at(0));
    let c = store
        .claim(&run_id, "wait", "worker-1", at(11_000), at(1_000))
        .unwrap();
    tick(&mut store, at(11_001)).unwrap();
    assert_eq!(state(&store, &run_id, "wait"), TaskState::NeedsReview);
    let a = store.attempt(c.attempt_id).unwrap().unwrap();
    assert_eq!(a.state, AttemptState::Lost);

    // Idempotent: it re-polls at the next interval, with the deadline still
    // counted from the first poke's start (T0+1s + 30s = T0+31s).
    let mut store = Store::open_for_tests().unwrap();
    let run_id = start(&mut store, POLL_IDEMPOTENT, at(0));
    let c = store
        .claim(&run_id, "wait", "worker-1", at(11_000), at(1_000))
        .unwrap();
    tick(&mut store, at(11_001)).unwrap();
    let t = store.task(&run_id, "wait").unwrap().unwrap();
    assert_eq!(
        (t.state, t.eligible_at),
        (TaskState::RetryWait, Some(at(21_001)))
    );
    let a = store.attempt(c.attempt_id).unwrap().unwrap();
    assert_eq!(
        (a.state, a.error.as_deref()),
        (AttemptState::Lost, Some("lease expired without a result"))
    );

    // Expired at or past the deadline: the task fails at the wait bound.
    tick(&mut store, at(21_001)).unwrap();
    assert_eq!(state(&store, &run_id, "wait"), TaskState::Ready);
    let c = store
        .claim(&run_id, "wait", "worker-1", at(31_000), at(21_001))
        .unwrap();
    assert_eq!(c.number, 2);
    tick(&mut store, at(31_001)).unwrap();
    let t = store.task(&run_id, "wait").unwrap().unwrap();
    assert_eq!(t.state, TaskState::Failed);
    let a = store.attempt(c.attempt_id).unwrap().unwrap();
    assert_eq!(a.state, AttemptState::Lost);
    assert_eq!(a.error.as_deref(), Some("sensor timed out after 30s"));
}

// ---------------------------------------------------------------- end to end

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

/// Finished pokes of the sensor task, in attempt order. A claimed attempt
/// row exists while its process is still running, so only ones that ended
/// count as pokes.
fn wait_pokes(store: &Store, run_id: &str) -> Vec<AttemptRecord> {
    store
        .attempts(run_id)
        .unwrap()
        .into_iter()
        .filter(|a| a.task_id == "wait" && a.ended_at.is_some())
        .collect()
}

fn drive(store: &mut Store, runner: &mut Runner, run_id: &str, mut each: impl FnMut(&Store)) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        runner.step(store, now()).unwrap();
        each(store);
        let state = store.run(run_id).unwrap().unwrap().state;
        if state.is_terminal() && runner.active() == 0 {
            return;
        }
        assert!(Instant::now() < deadline, "run still {state}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_real_probe_becomes_ready_on_the_third_poke() {
    let dir = TempDir::new("rf104-ready");
    let marker = dir.path("ready");
    let pipeline = format!(
        "version: 1\nname: polled\ntasks:\n  wait:\n    command: [sh, -c, 'test -f {}']\n    sensor:\n      poke_interval_seconds: 1\n      timeout_seconds: 20\n  after:\n    command: [\"true\"]\n    depends_on: [wait]\n",
        marker.display()
    );
    let mut store = Store::open_for_tests().unwrap();
    let mut runner = Runner::new(RunnerConfig {
        parallel: 2,
        ..RunnerConfig::default()
    });
    let created = create_run_from_pipeline(
        &mut store,
        &pipeline,
        "manual-1",
        Trigger::Manual,
        None,
        now(),
    )
    .expect("create run");
    let run_id = created.run_id().to_owned();
    let mut marked = false;
    drive(&mut store, &mut runner, &run_id, |store| {
        let pokes = wait_pokes(store, &run_id);
        if !marked && pokes.len() >= 2 {
            std::fs::write(&marker, b"1").unwrap();
            marked = true;
        }
    });
    assert_eq!(
        store.run(&run_id).unwrap().unwrap().state,
        RunState::Succeeded
    );
    assert_eq!(state(&store, &run_id, "wait"), TaskState::Succeeded);
    assert_eq!(state(&store, &run_id, "after"), TaskState::Succeeded);
    let pokes = wait_pokes(&store, &run_id);
    assert_eq!(
        pokes.len(),
        3,
        "two not-ready pokes and the one that found the file"
    );
    assert_eq!(
        (
            pokes[0].state,
            pokes[0].exit_code,
            pokes[0].error.as_deref()
        ),
        (AttemptState::Failed, Some(1), None),
        "not ready is not an error"
    );
    assert_eq!(
        (pokes[2].state, pokes[2].exit_code),
        (AttemptState::Succeeded, Some(0))
    );
    // Between pokes the task is retry_wait: no process runs until the
    // interval has passed.
    let gap = pokes[1].started_at.0 - pokes[0].ended_at.expect("ended").0;
    assert!(
        gap >= 1_000,
        "second poke started {gap} ms after the first ended"
    );
}

#[test]
fn a_real_probe_that_never_succeeds_fails_at_the_wait_bound() {
    let pipeline = "version: 1\nname: polled\ntasks:\n  wait:\n    command: [sh, -c, 'exit 3']\n    sensor:\n      poke_interval_seconds: 1\n      timeout_seconds: 2\n";
    let mut store = Store::open_for_tests().unwrap();
    let mut runner = Runner::new(RunnerConfig {
        parallel: 2,
        ..RunnerConfig::default()
    });
    let created = create_run_from_pipeline(
        &mut store,
        pipeline,
        "manual-1",
        Trigger::Manual,
        None,
        now(),
    )
    .expect("create run");
    let run_id = created.run_id().to_owned();
    drive(&mut store, &mut runner, &run_id, |_| {});
    assert_eq!(store.run(&run_id).unwrap().unwrap().state, RunState::Failed);
    assert_eq!(state(&store, &run_id, "wait"), TaskState::Failed);
    let pokes = wait_pokes(&store, &run_id);
    assert!(
        (2..=3).contains(&pokes.len()),
        "{} pokes, the bound is 3",
        pokes.len()
    );
    let last = pokes.last().expect("a poke");
    assert_eq!(
        (last.state, last.exit_code),
        (AttemptState::Failed, Some(3))
    );
    assert_eq!(last.error.as_deref(), Some("sensor timed out after 2s"));
    assert_eq!(pokes[0].error, None, "a not-ready poke has no error text");
    // No tight loop: each poke starts no earlier than it is due — one interval
    // after the last ended, capped at the wait deadline (the first poke's start
    // plus 2 s), the same bound the scheduler stores in `eligible_at`.
    assert_no_tight_loop(&pokes, NEVER_INTERVAL_MS, NEVER_TIMEOUT_MS);
}

/// Poke interval and wait bound of `a_real_probe_that_never_succeeds_fails_at_the_wait_bound`.
const NEVER_INTERVAL_MS: i64 = 1_000;
const NEVER_TIMEOUT_MS: i64 = 2_000;

/// When the next poke after `prev_ended` is due: one interval later, capped at
/// the wait deadline (the first poke's start plus the timeout) — the bound
/// `decide_sensor` stores in `eligible_at`. A poke that ends near the deadline
/// therefore starts less than a full interval after the last one; that is the
/// contract, and the old fixed `gap >= 900` wall-clock check read it as a
/// tight loop.
fn next_poke_due(
    prev_ended: UnixMillis,
    first_started: UnixMillis,
    interval_ms: i64,
    timeout_ms: i64,
) -> UnixMillis {
    UnixMillis(
        prev_ended
            .0
            .saturating_add(interval_ms)
            .min(first_started.0.saturating_add(timeout_ms)),
    )
}

/// Assert on the store clock (the `now` the scheduler wrote the attempts with)
/// that no poke starts before it is due.
fn assert_no_tight_loop(pokes: &[AttemptRecord], interval_ms: i64, timeout_ms: i64) {
    let first = pokes.first().expect("a poke");
    for pair in pokes.windows(2) {
        let ended = pair[0].ended_at.expect("a poke that ended");
        let due = next_poke_due(ended, first.started_at, interval_ms, timeout_ms);
        assert!(
            pair[1].started_at >= due,
            "poke {} started at {} before it was due at {} (the previous ended at {})",
            pair[1].number,
            pair[1].started_at.0,
            due.0,
            ended.0
        );
    }
}

/// A finished poke row with only the fields the gap check reads filled in.
fn sample_poke(number: u32, started_at: UnixMillis, ended_at: UnixMillis) -> AttemptRecord {
    AttemptRecord {
        attempt_id: i64::from(number),
        run_id: "run-1".to_owned(),
        task_id: "wait".to_owned(),
        number,
        fence: 1,
        worker_id: "worker-1".to_owned(),
        state: AttemptState::Failed,
        lease_expires_at: UnixMillis(ended_at.0 + 30_000),
        started_at,
        ended_at: Some(ended_at),
        exit_code: Some(1),
        error: None,
    }
}

#[test]
fn a_poke_capped_at_the_deadline_may_start_less_than_an_interval_after_the_last() {
    // Slow-host timing as seen on CI: the first poke started at T0 and the
    // second ended at T0+1_131; with a 2 s wait bound the next poke is due at
    // the deadline T0+2_000 — 869 ms later, not the full 1 s interval. The old
    // `gap >= 900` rule rejected exactly this.
    let pokes = vec![
        sample_poke(1, at(0), at(1_131)),
        sample_poke(2, at(2_000), at(2_050)),
    ];
    assert_eq!(
        next_poke_due(at(1_131), at(0), NEVER_INTERVAL_MS, NEVER_TIMEOUT_MS),
        at(2_000)
    );
    assert_no_tight_loop(&pokes, NEVER_INTERVAL_MS, NEVER_TIMEOUT_MS);
}

#[test]
#[should_panic(expected = "before it was due")]
fn a_poke_that_starts_before_it_is_due_is_a_tight_loop() {
    // 10 ms after the previous poke ended, well before the interval: still
    // caught by the derived bound.
    let pokes = vec![
        sample_poke(1, at(0), at(500)),
        sample_poke(2, at(510), at(600)),
    ];
    assert_no_tight_loop(&pokes, NEVER_INTERVAL_MS, NEVER_TIMEOUT_MS);
}
