//! RF-008: log retention. See specs/RF-008-logs-and-dashboard.md, section
//! Retention.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::{RunState, TaskState, UnixMillis};
use rustflow_storage::{
    LATEST_SCHEMA_VERSION, LogStream, NewRun, NewTask, PruneReport, RETENTION_MARKER, Store,
    TaskTransition, Trigger,
};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);
const DAY: i64 = 86_400_000;

/// A run with one claimed task; returns (run ID, attempt ID).
fn attempt(store: &mut Store) -> (String, i64) {
    let run = NewRun {
        workflow: "etl".into(),
        snapshot: "version: 1\nname: etl\ntasks:\n  a:\n    command: [\"true\"]\n".into(),
        project: "default".into(),
        run_key: format!("manual:{}", rustflow_core::random_hex(4)),
        trigger: Trigger::Manual,
        logical_start: None,
        logical_end: None,
        tasks: vec![NewTask {
            task_id: "a".into(),
            max_attempts: 1,
        }],
    };
    let run_id = store.create_run(&run, T0).unwrap().run_id().to_owned();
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
            T0,
        )
        .unwrap();
    let id = store
        .claim(&run_id, "a", "w1", UnixMillis(T0.0 + 30_000), T0)
        .unwrap()
        .attempt_id;
    (run_id, id)
}

fn end_run(store: &mut Store, run_id: &str, to: RunState, at: UnixMillis) {
    store
        .transition_run(run_id, RunState::Queued, RunState::Running, at)
        .unwrap();
    store
        .transition_run(run_id, RunState::Running, to, at)
        .unwrap();
}

fn text(store: &Store, id: i64) -> Vec<(u32, LogStream, String)> {
    store
        .logs(id, None, 1000)
        .unwrap()
        .into_iter()
        .map(|c| (c.seq, c.stream, String::from_utf8(c.data).unwrap()))
        .collect()
}

#[test]
fn the_marker_is_as_specified_and_no_migration_is_added() {
    assert_eq!(RETENTION_MARKER, "output removed by log retention at ");
    // RF-008 added no migration: version 3 (logs) came before it, and
    // version 4 is RF-112's table rebuild.
    const { assert!(LATEST_SCHEMA_VERSION >= 4) };
}

#[test]
fn output_of_runs_that_ended_before_the_cutoff_is_replaced_by_one_marker() {
    let mut store = Store::open_for_tests().unwrap();
    let (old_run, old) = attempt(&mut store);
    store
        .append_log(old, LogStream::Stdout, b"one\n", T0)
        .unwrap();
    store
        .append_log(old, LogStream::Stderr, b"two\n", T0)
        .unwrap();
    store
        .append_log(old, LogStream::Stdout, &vec![b'x'; 20_000], T0)
        .unwrap();
    let before = store.logs(old, None, 1000).unwrap();
    let last_seq = before.last().unwrap().seq;
    end_run(&mut store, &old_run, RunState::Succeeded, T0);

    let (new_run, new) = attempt(&mut store);
    store
        .append_log(new, LogStream::Stdout, b"keep\n", T0)
        .unwrap();
    end_run(
        &mut store,
        &new_run,
        RunState::Failed,
        UnixMillis(T0.0 + 10 * DAY),
    );

    let now = UnixMillis(T0.0 + 12 * DAY);
    let report = store.prune_logs(UnixMillis(T0.0 + 5 * DAY), now).unwrap();
    assert_eq!(
        report,
        PruneReport {
            attempts: 1,
            chunks: before.len() as u64
        }
    );

    let after = text(&store, old);
    assert_eq!(after.len(), 1);
    let (seq, stream, msg) = &after[0];
    assert_eq!(
        *seq,
        last_seq + 1,
        "the marker comes after the removed chunks"
    );
    assert_eq!(*stream, LogStream::System);
    assert_eq!(msg, &format!("{RETENTION_MARKER}{}", now.to_rfc3339()));
    assert_eq!(text(&store, new).len(), 1, "the newer run keeps its output");
    assert_eq!(text(&store, new)[0].2, "keep\n");
    // Records are kept.
    assert_eq!(store.attempts(&old_run).unwrap().len(), 1);
}

#[test]
fn pruning_again_changes_nothing() {
    let mut store = Store::open_for_tests().unwrap();
    let (run, id) = attempt(&mut store);
    store.append_log(id, LogStream::Stdout, b"x\n", T0).unwrap();
    end_run(&mut store, &run, RunState::Canceled, T0);
    let cutoff = UnixMillis(T0.0 + DAY);
    assert_eq!(store.prune_logs(cutoff, cutoff).unwrap().attempts, 1);
    let first = text(&store, id);
    assert_eq!(
        store
            .prune_logs(cutoff, UnixMillis(cutoff.0 + DAY))
            .unwrap(),
        PruneReport {
            attempts: 0,
            chunks: 0
        }
    );
    assert_eq!(text(&store, id), first);
}

#[test]
fn open_runs_and_runs_that_need_review_are_never_pruned() {
    let mut store = Store::open_for_tests().unwrap();
    let (queued, a) = attempt(&mut store);
    store.append_log(a, LogStream::Stdout, b"a\n", T0).unwrap();
    let (review, b) = attempt(&mut store);
    store.append_log(b, LogStream::Stdout, b"b\n", T0).unwrap();
    end_run(&mut store, &review, RunState::NeedsReview, T0);
    let far = UnixMillis(T0.0 + 1000 * DAY);
    assert_eq!(store.prune_logs(far, far).unwrap().attempts, 0);
    assert_eq!(text(&store, a)[0].2, "a\n");
    assert_eq!(text(&store, b)[0].2, "b\n");
    let _ = queued;
}

#[test]
fn attempts_without_output_are_not_given_a_marker() {
    let mut store = Store::open_for_tests().unwrap();
    let (run, id) = attempt(&mut store);
    end_run(&mut store, &run, RunState::Succeeded, T0);
    let far = UnixMillis(T0.0 + 100 * DAY);
    assert_eq!(store.prune_logs(far, far).unwrap().attempts, 0);
    assert!(text(&store, id).is_empty());
}

#[test]
fn a_run_ended_exactly_at_the_cutoff_is_kept() {
    let mut store = Store::open_for_tests().unwrap();
    let (run, id) = attempt(&mut store);
    store.append_log(id, LogStream::Stdout, b"x\n", T0).unwrap();
    end_run(&mut store, &run, RunState::Succeeded, T0);
    assert_eq!(store.prune_logs(T0, T0).unwrap().attempts, 0);
    assert_eq!(
        store.prune_logs(UnixMillis(T0.0 + 1), T0).unwrap().attempts,
        1
    );
}
