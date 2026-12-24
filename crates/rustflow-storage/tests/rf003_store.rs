//! RF-003: SQLite run persistence, run keys, restart and claims.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;
use std::sync::{Arc, Barrier};
use std::thread;

use rustflow_core::{AttemptState, RunState, TaskState, UnixMillis};
use rustflow_storage::{
    CreatedRun, Finish, FinishOutcome, LATEST_SCHEMA_VERSION, NewRun, NewTask, Store, StoreError,
    TaskTransition, Trigger,
};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);

const SNAPSHOT: &str = "version: 1\nname: etl\ntasks:\n  a:\n    command: [\"true\"]\n  b:\n    command: [\"true\"]\n    depends_on: [a]\n";

/// A fresh directory under the system temp dir, removed on drop.
struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!("rustflow-{tag}-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }
    fn db(&self) -> PathBuf {
        self.0.join("rustflow.db")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn new_run(key: &str, snapshot: &str) -> NewRun {
    NewRun {
        workflow: "etl".into(),
        snapshot: snapshot.into(),
        project: "default".into(),
        run_key: key.into(),
        trigger: Trigger::Manual,
        logical_start: None,
        logical_end: None,
        tasks: vec![
            NewTask {
                task_id: "a".into(),
                max_attempts: 2,
            },
            NewTask {
                task_id: "b".into(),
                max_attempts: 1,
            },
        ],
    }
}

fn to_ready(store: &mut Store, run_id: &str, task: &str) {
    store
        .transition_task(
            &TaskTransition {
                run_id,
                task_id: task,
                from: TaskState::Pending,
                to: TaskState::Ready,
                eligible_at: None,
                reason: "dependencies met",
            },
            T0,
        )
        .expect("pending -> ready");
}

#[test]
fn migrations_apply_once_and_record_version() {
    let dir = TempDir::new("migrate");
    {
        let store = Store::open(dir.db()).expect("open");
        assert_eq!(
            store.schema_version().expect("version"),
            LATEST_SCHEMA_VERSION
        );
    }
    // Re-opening an up-to-date database applies nothing and keeps the version.
    let store = Store::open(dir.db()).expect("reopen");
    assert_eq!(
        store.schema_version().expect("version"),
        LATEST_SCHEMA_VERSION
    );
    assert_eq!(
        store.applied_migrations().expect("list").len() as u32,
        LATEST_SCHEMA_VERSION
    );
}

#[test]
fn newer_schema_is_refused_and_left_unchanged() {
    let dir = TempDir::new("toonew");
    {
        // Simulate a database written by a newer RustFlow, in the default
        // rollback-journal mode, so an accidental switch to WAL would show.
        let conn = rusqlite::Connection::open(dir.db()).expect("raw open");
        conn.execute_batch(
            "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY,
                                             applied_at INTEGER NOT NULL);",
        )
        .expect("create");
        conn.execute(
            "INSERT INTO schema_migrations (version, applied_at) VALUES (?1, 0)",
            [i64::from(LATEST_SCHEMA_VERSION + 1)],
        )
        .expect("bump");
    }
    let before = std::fs::read(dir.db()).expect("read before");
    match Store::open(dir.db()) {
        Err(StoreError::SchemaTooNew { found, supported }) => {
            assert_eq!(found, LATEST_SCHEMA_VERSION + 1);
            assert_eq!(supported, LATEST_SCHEMA_VERSION);
        }
        Err(e) => panic!("unexpected error {e}"),
        Ok(_) => panic!("newer schema must be refused"),
    }
    // Refusing did not modify the database file at all.
    assert_eq!(std::fs::read(dir.db()).expect("read after"), before);
    assert!(
        !dir.0.join("rustflow.db-wal").exists(),
        "no WAL file created"
    );
    let conn = rusqlite::Connection::open(dir.db()).expect("raw open");
    let max: i64 = conn
        .query_row("SELECT MAX(version) FROM schema_migrations", [], |r| {
            r.get(0)
        })
        .expect("max");
    assert_eq!(max, i64::from(LATEST_SCHEMA_VERSION + 1));
}

#[test]
fn new_run_starts_queued_with_pending_tasks_and_snapshot() {
    let mut store = Store::open_for_tests().expect("open");
    let created = store
        .create_run(&new_run("manual:etl:1", SNAPSHOT), T0)
        .expect("create");
    let CreatedRun::Created(run_id) = created else {
        panic!("expected a new run, got {created:?}");
    };
    let run = store.run(&run_id).expect("query").expect("run exists");
    assert_eq!(run.state, RunState::Queued);
    assert_eq!(run.workflow, "etl");
    assert_eq!(run.trigger, Trigger::Manual);
    assert_eq!(run.created_at, T0);
    assert!(!run.cancel_requested);
    assert_eq!(
        store.snapshot(&run_id).expect("snapshot").as_deref(),
        Some(SNAPSHOT)
    );
    let tasks = store.tasks(&run_id).expect("tasks");
    let ids: Vec<_> = tasks.iter().map(|t| t.task_id.as_str()).collect();
    assert_eq!(ids, ["a", "b"]);
    assert!(
        tasks
            .iter()
            .all(|t| t.state == TaskState::Pending && t.attempts == 0)
    );
    assert_eq!(tasks[0].max_attempts, 2);
    assert!(!store.events(&run_id).expect("events").is_empty());
}

#[test]
fn run_key_is_unique_and_idempotent() {
    let mut store = Store::open_for_tests().expect("open");
    let first = store
        .create_run(&new_run("sched:etl:0 8 * * *:1766000000000", SNAPSHOT), T0)
        .expect("create");
    let again = store
        .create_run(&new_run("sched:etl:0 8 * * *:1766000000000", SNAPSHOT), T0)
        .expect("create again");
    assert!(matches!(first, CreatedRun::Created(_)));
    assert_eq!(again, CreatedRun::Existing(first.run_id().to_owned()));
    assert_eq!(store.runs(None, 100).expect("runs").len(), 1);

    // Same key, different pipeline text: a conflict, not a second run.
    let changed = SNAPSHOT.replace("true", "false");
    match store.create_run(&new_run("sched:etl:0 8 * * *:1766000000000", &changed), T0) {
        Err(StoreError::Conflict(_)) => {}
        other => panic!("expected conflict, got {other:?}"),
    }
    // A different key is a different run.
    let other = store
        .create_run(&new_run("manual:etl:2", SNAPSHOT), T0)
        .expect("create");
    assert!(matches!(other, CreatedRun::Created(_)));
    assert_ne!(other.run_id(), first.run_id());
    assert_eq!(store.runs(None, 100).expect("runs").len(), 2);

    // Same key and snapshot but another trigger or interval: a conflict.
    let mut scheduled = new_run("manual:etl:2", SNAPSHOT);
    scheduled.trigger = Trigger::Schedule;
    assert!(matches!(
        store.create_run(&scheduled, T0),
        Err(StoreError::Conflict(_))
    ));
    let mut interval = new_run("manual:etl:2", SNAPSHOT);
    interval.logical_start = Some(T0);
    assert!(matches!(
        store.create_run(&interval, T0),
        Err(StoreError::Conflict(_))
    ));

    // Keys are scoped to the workflow: another workflow may reuse one.
    let mut elsewhere = new_run("manual:etl:2", SNAPSHOT);
    elsewhere.workflow = "other".into();
    let third = store.create_run(&elsewhere, T0).expect("other workflow");
    assert!(matches!(third, CreatedRun::Created(_)));
    assert_ne!(third.run_id(), other.run_id());
    assert_eq!(
        store
            .run_by_key("other", "manual:etl:2")
            .expect("q")
            .map(|r| r.run_id),
        Some(third.run_id().to_owned())
    );
    assert_eq!(
        store
            .run_by_key("etl", "manual:etl:2")
            .expect("q")
            .map(|r| r.run_id),
        Some(other.run_id().to_owned())
    );
}

#[test]
fn identical_snapshots_share_a_version_but_changes_do_not_touch_old_runs() {
    let mut store = Store::open_for_tests().expect("open");
    let r1 = store.create_run(&new_run("k1", SNAPSHOT), T0).expect("r1");
    let r2 = store.create_run(&new_run("k2", SNAPSHOT), T0).expect("r2");
    let changed = SNAPSHOT.replace("true", "false");
    let r3 = store.create_run(&new_run("k3", &changed), T0).expect("r3");
    let v = |id: &str| store.run(id).expect("q").expect("run").version_id;
    assert_eq!(v(r1.run_id()), v(r2.run_id()));
    assert_ne!(v(r1.run_id()), v(r3.run_id()));
    assert_eq!(
        store.snapshot(r1.run_id()).expect("s").as_deref(),
        Some(SNAPSHOT)
    );
    assert_eq!(
        store.snapshot(r3.run_id()).expect("s").as_deref(),
        Some(changed.as_str())
    );
}

#[test]
fn transitions_are_compare_and_set_and_follow_the_table() {
    let mut store = Store::open_for_tests().expect("open");
    let run_id = store
        .create_run(&new_run("k", SNAPSHOT), T0)
        .expect("create")
        .run_id()
        .to_owned();

    // Wrong expected state: conflict, nothing changes.
    let wrong = store.transition_task(
        &TaskTransition {
            run_id: &run_id,
            task_id: "a",
            from: TaskState::Ready,
            to: TaskState::Running,
            eligible_at: None,
            reason: "test",
        },
        T0,
    );
    assert!(matches!(wrong, Err(StoreError::Conflict(_))), "{wrong:?}");
    // Forbidden by the table: invalid transition.
    let invalid = store.transition_task(
        &TaskTransition {
            run_id: &run_id,
            task_id: "a",
            from: TaskState::Pending,
            to: TaskState::Succeeded,
            eligible_at: None,
            reason: "test",
        },
        T0,
    );
    assert!(
        matches!(invalid, Err(StoreError::InvalidTransition { .. })),
        "{invalid:?}"
    );
    assert_eq!(
        store.task(&run_id, "a").expect("q").expect("task").state,
        TaskState::Pending
    );

    // Unknown task: not found.
    let missing = store.transition_task(
        &TaskTransition {
            run_id: &run_id,
            task_id: "zzz",
            from: TaskState::Pending,
            to: TaskState::Ready,
            eligible_at: None,
            reason: "test",
        },
        T0,
    );
    assert!(
        matches!(missing, Err(StoreError::NotFound(_))),
        "{missing:?}"
    );

    to_ready(&mut store, &run_id, "a");
    assert_eq!(
        store.task(&run_id, "a").expect("q").expect("task").state,
        TaskState::Ready
    );

    store
        .transition_run(&run_id, RunState::Queued, RunState::Running, T0)
        .expect("queued -> running");
    assert!(matches!(
        store.transition_run(&run_id, RunState::Queued, RunState::Running, T0),
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        store.transition_run(&run_id, RunState::Running, RunState::Queued, T0),
        Err(StoreError::InvalidTransition { .. })
    ));
    let run = store.run(&run_id).expect("q").expect("run");
    assert_eq!(run.state, RunState::Running);
    assert_eq!(run.started_at, Some(T0));

    let kinds: Vec<String> = store
        .events(&run_id)
        .expect("events")
        .into_iter()
        .map(|e| e.kind)
        .collect();
    assert!(kinds.iter().any(|k| k == "task_state"), "{kinds:?}");
    assert!(kinds.iter().any(|k| k == "run_state"), "{kinds:?}");
}

#[test]
fn claim_requires_ready_and_rejects_a_second_claim() {
    let mut store = Store::open_for_tests().expect("open");
    let run_id = store
        .create_run(&new_run("k", SNAPSHOT), T0)
        .expect("create")
        .run_id()
        .to_owned();

    // Pending task cannot be claimed.
    assert!(matches!(
        store.claim(&run_id, "a", "w1", UnixMillis(T0.0 + 60_000), T0),
        Err(StoreError::Conflict(_))
    ));

    to_ready(&mut store, &run_id, "a");
    let claim = store
        .claim(&run_id, "a", "w1", UnixMillis(T0.0 + 60_000), T0)
        .expect("first claim");
    assert_eq!(claim.number, 1);
    assert_eq!(claim.fence, 1);

    // Already running: the second claim is rejected and no attempt is added.
    assert!(matches!(
        store.claim(&run_id, "a", "w2", UnixMillis(T0.0 + 60_000), T0),
        Err(StoreError::Conflict(_))
    ));
    let attempts = store.attempts(&run_id).expect("attempts");
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].attempt_id, claim.attempt_id);
    assert_eq!(attempts[0].worker_id, "w1");
    assert_eq!(attempts[0].state, AttemptState::Running);
    assert_eq!(attempts[0].lease_expires_at, UnixMillis(T0.0 + 60_000));
    let task = store.task(&run_id, "a").expect("q").expect("task");
    assert_eq!(task.state, TaskState::Running);
    assert_eq!(task.attempts, 1);
    assert_eq!(task.fence, 1);
}

#[test]
fn concurrent_claims_from_two_connections_yield_one_attempt() {
    const ROUNDS: u32 = 20;
    let dir = TempDir::new("race");
    let run_id = {
        let mut store = Store::open(dir.db()).expect("open");
        let mut run = new_run("k", SNAPSHOT);
        run.tasks[0].max_attempts = ROUNDS;
        let id = store
            .create_run(&run, T0)
            .expect("create")
            .run_id()
            .to_owned();
        to_ready(&mut store, &id, "a");
        id
    };
    for round in 0..ROUNDS {
        if round > 0 {
            // Reset: finish the attempt, then put the task back to ready via retry_wait.
            let mut store = Store::open(dir.db()).expect("open");
            let att = store
                .running_attempts()
                .expect("running")
                .pop()
                .expect("one running");
            store
                .finish_attempt(
                    att.attempt_id,
                    att.fence,
                    &Finish {
                        attempt_state: AttemptState::Failed,
                        exit_code: Some(1),
                        error: None,
                        task_state: TaskState::RetryWait,
                        eligible_at: Some(T0),
                    },
                    T0,
                )
                .expect("finish");
            store
                .transition_task(
                    &TaskTransition {
                        run_id: &run_id,
                        task_id: "a",
                        from: TaskState::RetryWait,
                        to: TaskState::Ready,
                        eligible_at: None,
                        reason: "retry due",
                    },
                    T0,
                )
                .expect("retry_wait -> ready");
        }
        let barrier = Arc::new(Barrier::new(2));
        let handles: Vec<_> = ["w1", "w2"]
            .into_iter()
            .map(|w| {
                let barrier = Arc::clone(&barrier);
                let db = dir.db();
                let run_id = run_id.clone();
                thread::spawn(move || {
                    let mut store = Store::open(db).expect("open");
                    barrier.wait();
                    store.claim(&run_id, "a", w, UnixMillis(T0.0 + 60_000), T0)
                })
            })
            .collect();
        let results: Vec<_> = handles
            .into_iter()
            .map(|h| h.join().expect("thread"))
            .collect();
        let ok = results.iter().filter(|r| r.is_ok()).count();
        let conflicts = results
            .iter()
            .filter(|r| matches!(r, Err(StoreError::Conflict(_))))
            .count();
        assert_eq!((ok, conflicts), (1, 1), "round {round}: {results:?}");
    }
    let store = Store::open(dir.db()).expect("open");
    let attempts = store.attempts(&run_id).expect("attempts");
    let numbers: Vec<u32> = attempts.iter().map(|a| a.number).collect();
    assert_eq!(
        numbers,
        (1..=ROUNDS).collect::<Vec<_>>(),
        "attempt numbers are unique and monotonic"
    );
}

#[test]
fn claim_refuses_when_attempts_are_exhausted() {
    let mut store = Store::open_for_tests().expect("open");
    let run_id = store
        .create_run(&new_run("k", SNAPSHOT), T0)
        .expect("create")
        .run_id()
        .to_owned();
    to_ready(&mut store, &run_id, "b"); // max_attempts = 1
    let c = store
        .claim(&run_id, "b", "w", UnixMillis(T0.0 + 1000), T0)
        .expect("claim");
    store
        .finish_attempt(
            c.attempt_id,
            c.fence,
            &Finish {
                attempt_state: AttemptState::Failed,
                exit_code: Some(1),
                error: None,
                task_state: TaskState::RetryWait,
                eligible_at: Some(T0),
            },
            T0,
        )
        .expect("finish");
    store
        .transition_task(
            &TaskTransition {
                run_id: &run_id,
                task_id: "b",
                from: TaskState::RetryWait,
                to: TaskState::Ready,
                eligible_at: None,
                reason: "test",
            },
            T0,
        )
        .expect("ready again");
    assert!(matches!(
        store.claim(&run_id, "b", "w", UnixMillis(T0.0 + 1000), T0),
        Err(StoreError::AttemptsExhausted { .. })
    ));
}

#[test]
fn finish_checks_fence_and_rejects_stale_results() {
    let mut store = Store::open_for_tests().expect("open");
    let run_id = store
        .create_run(&new_run("k", SNAPSHOT), T0)
        .expect("create")
        .run_id()
        .to_owned();
    to_ready(&mut store, &run_id, "a");
    let c = store
        .claim(&run_id, "a", "w1", UnixMillis(T0.0 + 1000), T0)
        .expect("claim");

    // Wrong fence: stale, nothing changes.
    let stale = store
        .finish_attempt(
            c.attempt_id,
            c.fence + 7,
            &Finish {
                attempt_state: AttemptState::Succeeded,
                exit_code: Some(0),
                error: None,
                task_state: TaskState::Succeeded,
                eligible_at: None,
            },
            T0,
        )
        .expect("finish");
    assert_eq!(stale, FinishOutcome::Stale);
    assert_eq!(
        store.task(&run_id, "a").expect("q").expect("t").state,
        TaskState::Running
    );

    // The process is declared lost: fence moves on.
    let lost = store
        .finish_attempt(
            c.attempt_id,
            c.fence,
            &Finish {
                attempt_state: AttemptState::Lost,
                exit_code: None,
                error: Some("lease expired".into()),
                task_state: TaskState::NeedsReview,
                eligible_at: None,
            },
            UnixMillis(T0.0 + 2000),
        )
        .expect("finish lost");
    assert_eq!(lost, FinishOutcome::Accepted);
    let task = store.task(&run_id, "a").expect("q").expect("t");
    assert_eq!(task.state, TaskState::NeedsReview);
    assert_eq!(task.fence, c.fence + 1);

    // The late result from the lost process arrives: rejected as stale.
    let late = store
        .finish_attempt(
            c.attempt_id,
            c.fence,
            &Finish {
                attempt_state: AttemptState::Succeeded,
                exit_code: Some(0),
                error: None,
                task_state: TaskState::Succeeded,
                eligible_at: None,
            },
            UnixMillis(T0.0 + 3000),
        )
        .expect("finish late");
    assert_eq!(late, FinishOutcome::Stale);
    let att = store.attempt(c.attempt_id).expect("q").expect("attempt");
    assert_eq!(att.state, AttemptState::Lost);
    assert_eq!(att.ended_at, Some(UnixMillis(T0.0 + 2000)));
    assert_eq!(
        store.task(&run_id, "a").expect("q").expect("t").state,
        TaskState::NeedsReview
    );
    let stale_events = store
        .events(&run_id)
        .expect("events")
        .into_iter()
        .filter(|e| e.kind == "stale_result")
        .count();
    assert_eq!(stale_events, 2);
}

#[test]
fn finish_rejects_a_task_state_the_table_forbids() {
    let mut store = Store::open_for_tests().expect("open");
    let run_id = store
        .create_run(&new_run("k", SNAPSHOT), T0)
        .expect("create")
        .run_id()
        .to_owned();
    to_ready(&mut store, &run_id, "a");
    let c = store
        .claim(&run_id, "a", "w1", UnixMillis(T0.0 + 1000), T0)
        .expect("claim");
    let r = store.finish_attempt(
        c.attempt_id,
        c.fence,
        &Finish {
            attempt_state: AttemptState::Succeeded,
            exit_code: Some(0),
            error: None,
            task_state: TaskState::Pending,
            eligible_at: None,
        },
        T0,
    );
    assert!(
        matches!(r, Err(StoreError::InvalidTransition { .. })),
        "{r:?}"
    );
    let att = store.attempt(c.attempt_id).expect("q").expect("a");
    assert_eq!(att.state, AttemptState::Running, "rolled back");
}

#[test]
fn heartbeat_extends_only_the_current_lease() {
    let mut store = Store::open_for_tests().expect("open");
    let run_id = store
        .create_run(&new_run("k", SNAPSHOT), T0)
        .expect("create")
        .run_id()
        .to_owned();
    to_ready(&mut store, &run_id, "a");
    let c = store
        .claim(&run_id, "a", "w1", UnixMillis(T0.0 + 1000), T0)
        .expect("claim");
    assert!(
        store
            .heartbeat(c.attempt_id, c.fence, UnixMillis(T0.0 + 5000))
            .expect("hb")
    );
    assert_eq!(
        store
            .attempt(c.attempt_id)
            .expect("q")
            .expect("a")
            .lease_expires_at,
        UnixMillis(T0.0 + 5000)
    );
    assert!(
        !store
            .heartbeat(c.attempt_id, c.fence + 1, UnixMillis(T0.0 + 9000))
            .expect("hb")
    );
    assert_eq!(
        store
            .attempt(c.attempt_id)
            .expect("q")
            .expect("a")
            .lease_expires_at,
        UnixMillis(T0.0 + 5000)
    );
}

#[test]
fn restart_keeps_snapshot_states_attempt_ids_and_fences() {
    let dir = TempDir::new("restart");
    let (run_id, claim, events_before) = {
        let mut store = Store::open(dir.db()).expect("open");
        let run_id = store
            .create_run(&new_run("k", SNAPSHOT), T0)
            .expect("create")
            .run_id()
            .to_owned();
        store
            .transition_run(&run_id, RunState::Queued, RunState::Running, T0)
            .expect("running");
        to_ready(&mut store, &run_id, "a");
        let claim = store
            .claim(&run_id, "a", "w1", UnixMillis(T0.0 + 60_000), T0)
            .expect("claim");
        let n = store.events(&run_id).expect("events").len();
        (run_id, claim, n)
    }; // store dropped: connection closed, as in a process restart

    let mut store = Store::open(dir.db()).expect("reopen");
    let run = store.run(&run_id).expect("q").expect("run");
    assert_eq!(run.state, RunState::Running);
    assert_eq!(
        store.snapshot(&run_id).expect("s").as_deref(),
        Some(SNAPSHOT)
    );
    let a = store.task(&run_id, "a").expect("q").expect("a");
    assert_eq!(
        (a.state, a.attempts, a.fence),
        (TaskState::Running, 1, claim.fence)
    );
    let b = store.task(&run_id, "b").expect("q").expect("b");
    assert_eq!(b.state, TaskState::Pending);
    let running = store.running_attempts().expect("running");
    assert_eq!(running.len(), 1);
    assert_eq!(running[0].attempt_id, claim.attempt_id);
    assert_eq!(running[0].fence, claim.fence);
    assert_eq!(store.events(&run_id).expect("events").len(), events_before);
    assert_eq!(store.active_runs().expect("active").len(), 1);

    // A result for the pre-restart claim is still accepted after restart.
    let outcome = store
        .finish_attempt(
            claim.attempt_id,
            claim.fence,
            &Finish {
                attempt_state: AttemptState::Succeeded,
                exit_code: Some(0),
                error: None,
                task_state: TaskState::Succeeded,
                eligible_at: None,
            },
            T0,
        )
        .expect("finish");
    assert_eq!(outcome, FinishOutcome::Accepted);

    // New attempts never reuse an earlier attempt ID.
    to_ready(&mut store, &run_id, "b");
    let c2 = store
        .claim(&run_id, "b", "w2", UnixMillis(T0.0 + 1000), T0)
        .expect("claim b");
    assert!(c2.attempt_id > claim.attempt_id);
}

#[test]
fn cancel_request_is_durable_and_only_for_live_runs() {
    let dir = TempDir::new("cancel");
    let run_id = {
        let mut store = Store::open(dir.db()).expect("open");
        let id = store
            .create_run(&new_run("k", SNAPSHOT), T0)
            .expect("create")
            .run_id()
            .to_owned();
        assert!(store.request_cancel(&id, T0).expect("cancel"));
        id
    };
    let mut store = Store::open(dir.db()).expect("reopen");
    assert!(
        store
            .run(&run_id)
            .expect("q")
            .expect("run")
            .cancel_requested
    );
    store
        .transition_run(&run_id, RunState::Queued, RunState::Canceled, T0)
        .expect("canceled");
    assert!(!store.request_cancel(&run_id, T0).expect("cancel terminal"));
    assert!(matches!(
        store.request_cancel("run_missing", T0),
        Err(StoreError::NotFound(_))
    ));
}

#[test]
fn timeout_request_sets_the_flag_and_records_one_event_for_a_running_run() {
    let dir = TempDir::new("timeout");
    let run_id = {
        let mut store = Store::open(dir.db()).expect("open");
        let id = store
            .create_run(&new_run("k", SNAPSHOT), T0)
            .expect("create")
            .run_id()
            .to_owned();
        // A queued run has not started: no timeout request.
        assert!(
            !store
                .request_timeout(&id, T0, "run timeout 60s exceeded")
                .expect("queued")
        );
        assert!(!store.timed_out(&id).expect("timed out"));
        assert!(!store.run(&id).expect("q").expect("run").cancel_requested);
        store
            .transition_run(&id, RunState::Queued, RunState::Running, T0)
            .expect("running");
        let at = UnixMillis(T0.0 + 60_000);
        assert!(
            store
                .request_timeout(&id, at, "run timeout 60s exceeded")
                .expect("timeout")
        );
        let run = store.run(&id).expect("q").expect("run");
        assert!(run.cancel_requested);
        assert!(store.timed_out(&id).expect("timed out"));
        let events = store.events(&id).expect("events");
        assert!(
            events.iter().any(|e| e.kind == "run_timeout"
                && e.detail.as_deref() == Some("run timeout 60s exceeded")),
            "no run_timeout event: {events:?}"
        );
        // A second request (a cancel request, or another tick) changes nothing.
        let before = events.len();
        assert!(
            !store
                .request_timeout(&id, UnixMillis(T0.0 + 61_000), "again")
                .expect("again")
        );
        assert_eq!(store.events(&id).expect("events").len(), before);
        id
    };
    let store = Store::open(dir.db()).expect("reopen");
    assert!(store.timed_out(&run_id).expect("durable"));
    assert!(
        store
            .run(&run_id)
            .expect("q")
            .expect("run")
            .cancel_requested
    );
}

#[test]
fn timeout_request_is_refused_after_a_cancel_request_or_at_a_terminal_state() {
    let mut store = Store::open_for_tests().expect("open");
    let id = store
        .create_run(&new_run("k1", SNAPSHOT), T0)
        .expect("create")
        .run_id()
        .to_owned();
    store
        .transition_run(&id, RunState::Queued, RunState::Running, T0)
        .expect("running");
    assert!(store.request_cancel(&id, T0).expect("cancel"));
    assert!(
        !store
            .request_timeout(&id, T0, "too late")
            .expect("after cancel")
    );
    assert!(!store.timed_out(&id).expect("timed out"));
    assert!(matches!(
        store.request_timeout("run_missing", T0, "x"),
        Err(StoreError::NotFound(_))
    ));

    let done = store
        .create_run(&new_run("k2", SNAPSHOT), T0)
        .expect("create")
        .run_id()
        .to_owned();
    store
        .transition_run(&done, RunState::Queued, RunState::Running, T0)
        .expect("running");
    store
        .transition_run(&done, RunState::Running, RunState::Succeeded, T0)
        .expect("succeeded");
    assert!(
        !store
            .request_timeout(&done, T0, "after end")
            .expect("terminal")
    );
    assert!(!store.timed_out(&done).expect("timed out"));
}

#[test]
fn runs_are_listed_newest_first_and_filtered_by_workflow() {
    let mut store = Store::open_for_tests().expect("open");
    let a = store
        .create_run(&new_run("k1", SNAPSHOT), UnixMillis(T0.0))
        .expect("a");
    let b = store
        .create_run(&new_run("k2", SNAPSHOT), UnixMillis(T0.0 + 10))
        .expect("b");
    let mut other = new_run("k3", SNAPSHOT);
    other.workflow = "other".into();
    store.create_run(&other, UnixMillis(T0.0 + 20)).expect("c");
    let etl: Vec<String> = store
        .runs(Some("etl"), 10)
        .expect("runs")
        .into_iter()
        .map(|r| r.run_id)
        .collect();
    assert_eq!(etl, [b.run_id().to_owned(), a.run_id().to_owned()]);
    assert_eq!(store.runs(None, 2).expect("runs").len(), 2);
}

#[test]
fn running_is_entered_only_by_claim_and_left_only_by_finish() {
    let mut store = Store::open_for_tests().expect("open");
    let run_id = store
        .create_run(&new_run("k", SNAPSHOT), T0)
        .expect("create")
        .run_id()
        .to_owned();
    to_ready(&mut store, &run_id, "a");
    let tr = |from, to| TaskTransition {
        run_id: &run_id,
        task_id: "a",
        from,
        to,
        eligible_at: None,
        reason: "test",
    };
    // ready -> running without a claim is refused.
    let r = store.transition_task(&tr(TaskState::Ready, TaskState::Running), T0);
    assert!(
        matches!(r, Err(StoreError::InvalidTransition { .. })),
        "{r:?}"
    );
    assert!(store.attempts(&run_id).expect("attempts").is_empty());

    let c = store
        .claim(&run_id, "a", "w1", UnixMillis(T0.0 + 1000), T0)
        .expect("claim");
    // running -> retry_wait without finishing the attempt is refused, so the
    // attempt can't be left open and its old fence reused.
    let r = store.transition_task(&tr(TaskState::Running, TaskState::RetryWait), T0);
    assert!(
        matches!(r, Err(StoreError::InvalidTransition { .. })),
        "{r:?}"
    );
    let task = store.task(&run_id, "a").expect("q").expect("a");
    assert_eq!((task.state, task.fence), (TaskState::Running, c.fence));
    assert!(
        store
            .heartbeat(c.attempt_id, c.fence, UnixMillis(T0.0 + 2000))
            .expect("hb")
    );
}

#[test]
fn finish_requires_a_task_outcome_that_fits_the_attempt() {
    let mut store = Store::open_for_tests().expect("open");
    let run_id = store
        .create_run(&new_run("k", SNAPSHOT), T0)
        .expect("create")
        .run_id()
        .to_owned();
    to_ready(&mut store, &run_id, "a");
    let c = store
        .claim(&run_id, "a", "w1", UnixMillis(T0.0 + 1000), T0)
        .expect("claim");
    for (attempt_state, task_state) in [
        (AttemptState::Succeeded, TaskState::Failed),
        (AttemptState::Failed, TaskState::Succeeded),
        (AttemptState::Lost, TaskState::Succeeded),
        (AttemptState::Running, TaskState::Succeeded),
    ] {
        let r = store.finish_attempt(
            c.attempt_id,
            c.fence,
            &Finish {
                attempt_state,
                exit_code: None,
                error: None,
                task_state,
                eligible_at: None,
            },
            T0,
        );
        assert!(
            matches!(r, Err(StoreError::InvalidTransition { .. })),
            "{attempt_state} -> {task_state}: {r:?}"
        );
    }
    let att = store.attempt(c.attempt_id).expect("q").expect("a");
    assert_eq!(att.state, AttemptState::Running, "nothing applied");
}

#[test]
fn attempt_ids_are_not_reused_even_after_the_highest_row_is_deleted() {
    let dir = TempDir::new("autoinc");
    let mut store = Store::open(dir.db()).expect("open");
    let run_id = store
        .create_run(&new_run("k", SNAPSHOT), T0)
        .expect("create")
        .run_id()
        .to_owned();
    to_ready(&mut store, &run_id, "a");
    let first = store
        .claim(&run_id, "a", "w1", UnixMillis(T0.0 + 1000), T0)
        .expect("claim 1");
    store
        .finish_attempt(
            first.attempt_id,
            first.fence,
            &Finish {
                attempt_state: AttemptState::Failed,
                exit_code: Some(1),
                error: None,
                task_state: TaskState::RetryWait,
                eligible_at: Some(T0),
            },
            T0,
        )
        .expect("finish");
    store
        .transition_task(
            &TaskTransition {
                run_id: &run_id,
                task_id: "a",
                from: TaskState::RetryWait,
                to: TaskState::Ready,
                eligible_at: None,
                reason: "retry due",
            },
            T0,
        )
        .expect("retry_wait -> ready");
    {
        // Remove the highest attempt row behind the store's back. Plain
        // rowid allocation would hand its ID out again.
        let conn = rusqlite::Connection::open(dir.db()).expect("raw open");
        conn.execute(
            "DELETE FROM attempt WHERE attempt_id = ?1",
            [first.attempt_id],
        )
        .expect("delete");
    }
    let second = store
        .claim(&run_id, "a", "w1", UnixMillis(T0.0 + 1000), T0)
        .expect("claim 2");
    assert!(second.attempt_id > first.attempt_id);
}
