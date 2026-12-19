//! RF-115: run admission under `max_active_runs` and task `max_concurrency`.
//! See specs/RF-115-concurrency-and-defaults.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;

use rustflow_core::{RunState, TaskState, UnixMillis};
use rustflow_scheduler::{
    AttemptEnd, DEFAULT_LEASE, WaitReason, create_run_from_pipeline, record_result, tick,
    tick_scoped,
};
use rustflow_storage::{Admission, Store, StoreError, TaskTransition, Trigger};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);

fn at(ms: i64) -> UnixMillis {
    UnixMillis(T0.0 + ms)
}

fn lease(now: UnixMillis) -> UnixMillis {
    UnixMillis(now.0 + i64::try_from(DEFAULT_LEASE.as_millis()).unwrap())
}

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

const ONE_AT_A_TIME: &str = r#"
version: 1
name: serial
max_active_runs: 1
tasks:
  a:
    command: ["true"]
"#;

fn create(store: &mut Store, pipeline: &str, key: &str, now: UnixMillis) -> String {
    create_run_from_pipeline(store, pipeline, key, Trigger::Manual, None, now)
        .expect("create")
        .run_id()
        .to_owned()
}

fn run_state(store: &Store, id: &str) -> RunState {
    store.run(id).unwrap().unwrap().state
}

fn task_state(store: &Store, id: &str, task: &str) -> TaskState {
    store.task(id, task).unwrap().unwrap().state
}

fn succeed(store: &mut Store, run: &str, task: &str, now: UnixMillis) {
    let c = store.claim(run, task, "w", lease(now), now).expect("claim");
    record_result(store, c.attempt_id, c.fence, &AttemptEnd::Exited(0), now).expect("record");
}

#[test]
fn second_run_waits_until_the_first_ends() {
    let mut store = Store::open_for_tests().unwrap();
    let first = create(&mut store, ONE_AT_A_TIME, "k1", at(0));
    let second = create(&mut store, ONE_AT_A_TIME, "k2", at(1));
    tick(&mut store, at(2)).unwrap();
    assert_eq!(run_state(&store, &first), RunState::Running);
    assert_eq!(task_state(&store, &first, "a"), TaskState::Ready);
    assert_eq!(run_state(&store, &second), RunState::Queued);
    assert_eq!(task_state(&store, &second, "a"), TaskState::Pending);

    // Repeating the tick changes nothing for the waiting run.
    tick(&mut store, at(3)).unwrap();
    assert_eq!(run_state(&store, &second), RunState::Queued);

    succeed(&mut store, &first, "a", at(4));
    let report = tick(&mut store, at(5)).unwrap();
    assert_eq!(run_state(&store, &first), RunState::Succeeded);
    assert_eq!(run_state(&store, &second), RunState::Running);
    assert_eq!(task_state(&store, &second, "a"), TaskState::Ready);
    assert!(
        report
            .runs
            .iter()
            .any(|c| c.run_id == second && c.from == RunState::Queued && c.to == RunState::Running)
    );
}

#[test]
fn waiting_runs_are_reported_with_the_reason() {
    let mut store = Store::open_for_tests().unwrap();
    let _first = create(&mut store, ONE_AT_A_TIME, "k1", at(0));
    let second = create(&mut store, ONE_AT_A_TIME, "k2", at(1));
    let third = create(&mut store, ONE_AT_A_TIME, "k3", at(2));
    let report = tick(&mut store, at(3)).unwrap();
    assert!(report.waiting.contains(&(
        second.clone(),
        WaitReason::AtLimit {
            active: 1,
            limit: 1
        }
    )));
    assert!(report.waiting.contains(&(
        third.clone(),
        WaitReason::AtLimit {
            active: 1,
            limit: 1
        }
    )));
    assert_eq!(
        WaitReason::BehindOlderRun.to_string(),
        "an older queued run of the pipeline goes first"
    );
}

#[test]
fn scheduled_runs_follow_the_same_limit() {
    let mut store = Store::open_for_tests().unwrap();
    let mk = |store: &mut Store, i: i64| {
        create_run_from_pipeline(
            store,
            ONE_AT_A_TIME,
            &format!("sched-{i}"),
            Trigger::Schedule,
            Some((at(i * 1000), at((i + 1) * 1000))),
            at(i),
        )
        .unwrap()
        .run_id()
        .to_owned()
    };
    let a = mk(&mut store, 0);
    let b = mk(&mut store, 1);
    let manual = create(&mut store, ONE_AT_A_TIME, "m", at(2));
    tick(&mut store, at(3)).unwrap();
    assert_eq!(run_state(&store, &a), RunState::Running);
    assert_eq!(run_state(&store, &b), RunState::Queued);
    assert_eq!(run_state(&store, &manual), RunState::Queued);
}

#[test]
fn a_scoped_tick_admits_only_its_own_run() {
    let mut store = Store::open_for_tests().unwrap();
    let older = create(&mut store, ONE_AT_A_TIME, "k1", at(0));
    let mine = create(&mut store, ONE_AT_A_TIME, "k2", at(1));
    let report = tick_scoped(&mut store, at(2), Some(&mine)).unwrap();
    // The older run is not started by a runner that will not execute it,
    // and mine waits behind it.
    assert_eq!(run_state(&store, &older), RunState::Queued);
    assert_eq!(run_state(&store, &mine), RunState::Queued);
    assert!(
        report
            .waiting
            .contains(&(mine.clone(), WaitReason::BehindOlderRun))
    );
    // Once the older run is canceled, mine starts.
    store.request_cancel(&older, at(3)).unwrap();
    tick_scoped(&mut store, at(4), Some(&mine)).unwrap();
    assert_eq!(run_state(&store, &mine), RunState::Running);
    // The older one is still canceled by any tick (cancellation is not scoped).
    assert_eq!(run_state(&store, &older), RunState::Canceled);
}

#[test]
fn admission_reports_a_requested_cancel_and_changes_nothing() {
    let mut store = Store::open_for_tests().unwrap();
    let r = create(&mut store, ONE_AT_A_TIME, "k1", at(0));
    store.request_cancel(&r, at(1)).unwrap();
    assert_eq!(
        store.admit_run(&r, Some(1), at(2)).unwrap(),
        Admission::CancelRequested
    );
    assert_eq!(run_state(&store, &r), RunState::Queued);
    assert_eq!(task_state(&store, &r, "a"), TaskState::Pending);
    tick(&mut store, at(3)).unwrap();
    assert_eq!(run_state(&store, &r), RunState::Canceled);
    // An admitted run is not admitted twice.
    let r2 = create(&mut store, ONE_AT_A_TIME, "k2", at(4));
    assert_eq!(
        store.admit_run(&r2, Some(1), at(5)).unwrap(),
        Admission::Admitted
    );
    assert_eq!(
        store.admit_run(&r2, Some(1), at(6)).unwrap(),
        Admission::NotQueued
    );
}

#[test]
fn runs_are_admitted_first_in_first_out() {
    let mut store = Store::open_for_tests().unwrap();
    let limit2 = ONE_AT_A_TIME.replace("max_active_runs: 1", "max_active_runs: 2");
    let ids: Vec<String> = (0..4)
        .map(|i| create(&mut store, &limit2, &format!("k{i}"), at(i)))
        .collect();
    tick(&mut store, at(10)).unwrap();
    let states: Vec<RunState> = ids.iter().map(|id| run_state(&store, id)).collect();
    assert_eq!(
        states,
        [
            RunState::Running,
            RunState::Running,
            RunState::Queued,
            RunState::Queued
        ]
    );
    // The second ends first; the third (not the fourth) goes next.
    succeed(&mut store, &ids[1], "a", at(11));
    tick(&mut store, at(12)).unwrap();
    assert_eq!(run_state(&store, &ids[2]), RunState::Running);
    assert_eq!(run_state(&store, &ids[3]), RunState::Queued);
}

#[test]
fn a_waiting_run_can_be_canceled() {
    let mut store = Store::open_for_tests().unwrap();
    let _first = create(&mut store, ONE_AT_A_TIME, "k1", at(0));
    let second = create(&mut store, ONE_AT_A_TIME, "k2", at(1));
    tick(&mut store, at(2)).unwrap();
    assert!(store.request_cancel(&second, at(3)).unwrap());
    tick(&mut store, at(4)).unwrap();
    assert_eq!(run_state(&store, &second), RunState::Canceled);
    assert_eq!(task_state(&store, &second, "a"), TaskState::Canceled);
}

#[test]
fn a_canceled_waiting_run_does_not_block_later_runs() {
    let mut store = Store::open_for_tests().unwrap();
    let first = create(&mut store, ONE_AT_A_TIME, "k1", at(0));
    let second = create(&mut store, ONE_AT_A_TIME, "k2", at(1));
    let third = create(&mut store, ONE_AT_A_TIME, "k3", at(2));
    tick(&mut store, at(3)).unwrap();
    store.request_cancel(&second, at(4)).unwrap();
    succeed(&mut store, &first, "a", at(5));
    tick(&mut store, at(6)).unwrap();
    assert_eq!(run_state(&store, &second), RunState::Canceled);
    assert_eq!(run_state(&store, &third), RunState::Running);
}

#[test]
fn needs_review_counts_as_active() {
    let mut store = Store::open_for_tests().unwrap();
    let first = create(&mut store, ONE_AT_A_TIME, "k1", at(0));
    let second = create(&mut store, ONE_AT_A_TIME, "k2", at(1));
    tick(&mut store, at(2)).unwrap();
    // The first run's attempt is lost; the task is not idempotent.
    let c = store.claim(&first, "a", "w", lease(at(3)), at(3)).unwrap();
    record_result(
        &mut store,
        c.attempt_id,
        c.fence,
        &AttemptEnd::Unknown("gone".into()),
        at(4),
    )
    .unwrap();
    tick(&mut store, at(5)).unwrap();
    assert_eq!(run_state(&store, &first), RunState::NeedsReview);
    assert_eq!(run_state(&store, &second), RunState::Queued);

    // An operator marks the task succeeded; the second run may start.
    store
        .transition_task(
            &TaskTransition {
                run_id: &first,
                task_id: "a",
                from: TaskState::NeedsReview,
                to: TaskState::Succeeded,
                eligible_at: None,
                reason: "operator",
            },
            at(6),
        )
        .unwrap();
    tick(&mut store, at(7)).unwrap();
    assert_eq!(run_state(&store, &first), RunState::Succeeded);
    assert_eq!(run_state(&store, &second), RunState::Running);
}

#[test]
fn limit_counts_only_the_same_pipeline() {
    let mut store = Store::open_for_tests().unwrap();
    let other = ONE_AT_A_TIME.replace("name: serial", "name: other");
    let a = create(&mut store, ONE_AT_A_TIME, "k1", at(0));
    let b = create(&mut store, &other, "k1", at(1));
    tick(&mut store, at(2)).unwrap();
    assert_eq!(run_state(&store, &a), RunState::Running);
    assert_eq!(run_state(&store, &b), RunState::Running);
}

#[test]
fn without_a_limit_runs_start_at_once() {
    let mut store = Store::open_for_tests().unwrap();
    let unlimited = ONE_AT_A_TIME.replace("max_active_runs: 1\n", "");
    let ids: Vec<String> = (0..3)
        .map(|i| create(&mut store, &unlimited, &format!("k{i}"), at(i)))
        .collect();
    tick(&mut store, at(10)).unwrap();
    for id in &ids {
        assert_eq!(run_state(&store, id), RunState::Running);
    }
}

const LIMITED_TASK: &str = r#"
version: 1
name: limited
tasks:
  a:
    command: ["true"]
    max_concurrency: 1
"#;

#[test]
fn task_limit_holds_across_runs() {
    let mut store = Store::open_for_tests().unwrap();
    let r1 = create(&mut store, LIMITED_TASK, "k1", at(0));
    let r2 = create(&mut store, LIMITED_TASK, "k2", at(1));
    tick(&mut store, at(2)).unwrap();
    store
        .claim_limited(&r1, "a", "w", lease(at(3)), at(3), Some(1))
        .expect("first claim");
    match store.claim_limited(&r2, "a", "w", lease(at(3)), at(3), Some(1)) {
        Err(StoreError::LimitReached(_)) => {}
        other => panic!("expected LimitReached, got {other:?}"),
    }
    // The refused task is still ready, with no attempt used.
    let t = store.task(&r2, "a").unwrap().unwrap();
    assert_eq!(t.state, TaskState::Ready);
    assert_eq!(t.attempts, 0);
    // A higher limit lets it through.
    store
        .claim_limited(&r2, "a", "w", lease(at(4)), at(4), Some(2))
        .expect("claim under a higher limit");
}

#[test]
fn task_limit_holds_under_two_connections() {
    let dir = TempDir::new("rf115");
    let db = dir.path("state.db");
    let mut store = Store::open(&db).unwrap();
    let runs: Vec<String> = (0..8)
        .map(|i| create(&mut store, LIMITED_TASK, &format!("k{i}"), at(i)))
        .collect();
    tick(&mut store, at(100)).unwrap();
    drop(store);

    let mut handles = Vec::new();
    for half in [0usize, 1] {
        let db = db.clone();
        let runs = runs.clone();
        handles.push(std::thread::spawn(move || {
            let mut s = Store::open(&db).unwrap();
            let mut won = 0;
            for run in runs.iter().skip(half).step_by(2) {
                if s.claim_limited(run, "a", "w", lease(at(200)), at(200), Some(3))
                    .is_ok()
                {
                    won += 1;
                }
            }
            won
        }));
    }
    let total: i32 = handles.into_iter().map(|h| h.join().unwrap()).sum();
    assert_eq!(total, 3, "exactly the limit was claimed");
}
