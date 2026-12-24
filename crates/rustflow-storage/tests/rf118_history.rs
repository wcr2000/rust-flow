//! RF-118: run history retention. See specs/RF-118-history-retention.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::{AttemptState, RunState, TaskState, UnixMillis};
use rustflow_storage::{
    Finish, HistoryReport, LogStream, NewRun, NewTask, Store, TaskTransition, Trigger,
};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);
const DAY: i64 = 86_400_000;

fn at(days: i64) -> UnixMillis {
    UnixMillis(T0.0 + days * DAY)
}

/// A run of `workflow` created at `created` with one task that ran once,
/// wrote one output chunk and, if `succeed`, reported an output.
fn run_with_attempt(store: &mut Store, workflow: &str, created: UnixMillis) -> (String, i64, i64) {
    let run = NewRun {
        workflow: workflow.into(),
        snapshot: format!("version: 1\nname: {workflow}\ntasks:\n  a:\n    command: [\"true\"]\n"),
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
    let run_id = store.create_run(&run, created).unwrap().run_id().to_owned();
    store
        .transition_run(&run_id, RunState::Queued, RunState::Running, created)
        .unwrap();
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
            created,
        )
        .unwrap();
    let claim = store
        .claim(&run_id, "a", "w1", UnixMillis(created.0 + 30_000), created)
        .unwrap();
    store
        .append_log(claim.attempt_id, LogStream::Stdout, b"hello\n", created)
        .unwrap();
    (run_id, claim.attempt_id, claim.fence)
}

/// A finished run (task succeeded with an output) that ended at `ended`.
fn finished_run(
    store: &mut Store,
    workflow: &str,
    created: UnixMillis,
    ended: UnixMillis,
    to: RunState,
) -> String {
    let (run_id, attempt, fence) = run_with_attempt(store, workflow, created);
    store
        .finish_attempt_with_output(
            attempt,
            fence,
            &Finish {
                attempt_state: AttemptState::Succeeded,
                exit_code: Some(0),
                error: None,
                task_state: TaskState::Succeeded,
                eligible_at: None,
            },
            Some("{\"rows\":3}"),
            ended,
        )
        .unwrap();
    store
        .transition_run(&run_id, RunState::Running, to, ended)
        .unwrap();
    run_id
}

fn exists(store: &Store, run_id: &str) -> bool {
    store.run(run_id).unwrap().is_some()
}

#[test]
fn old_finished_runs_are_deleted_with_everything_they_own() {
    let mut store = Store::open_for_tests().unwrap();
    let old = finished_run(&mut store, "etl", at(0), at(0), RunState::Succeeded);
    let newest = finished_run(&mut store, "etl", at(1), at(1), RunState::Succeeded);
    let attempts = store.attempts(&old).unwrap();
    assert_eq!(attempts.len(), 1);
    let events_before = store.events(&old).unwrap().len() as u64;
    assert!(events_before > 0);

    let report = store.prune_history(at(30), false, 100).unwrap();
    assert_eq!(
        report,
        HistoryReport {
            runs: 1,
            task_instances: 1,
            hooks: 0,
            attempts: 1,
            events: events_before,
            outputs: 1,
            log_chunks: 1,
            dataset_events: 0,
        }
    );
    assert!(!exists(&store, &old));
    assert!(store.tasks(&old).unwrap().is_empty());
    assert!(store.attempts(&old).unwrap().is_empty());
    assert!(store.events(&old).unwrap().is_empty());
    assert!(store.output(&old, "a").unwrap().is_none());
    assert!(
        store
            .logs(attempts[0].attempt_id, None, 10)
            .unwrap()
            .is_empty()
    );
    // The newest run of the pipeline is kept, with its output.
    assert!(exists(&store, &newest));
    assert!(store.output(&newest, "a").unwrap().is_some());
}

#[test]
fn the_newest_run_of_each_pipeline_is_always_kept() {
    let mut store = Store::open_for_tests().unwrap();
    let a = finished_run(&mut store, "alpha", at(0), at(0), RunState::Failed);
    let b1 = finished_run(&mut store, "beta", at(0), at(0), RunState::Succeeded);
    let b2 = finished_run(&mut store, "beta", at(2), at(2), RunState::Canceled);
    let report = store.prune_history(at(1000), false, 100).unwrap();
    assert_eq!(report.runs, 1);
    assert!(exists(&store, &a), "only run of alpha is kept");
    assert!(!exists(&store, &b1));
    assert!(exists(&store, &b2), "newest run of beta is kept");
}

#[test]
fn unfinished_runs_and_runs_that_need_review_are_never_deleted() {
    let mut store = Store::open_for_tests().unwrap();
    let (running, _, _) = run_with_attempt(&mut store, "etl", at(0));
    let review = finished_run(&mut store, "etl", at(0), at(0), RunState::NeedsReview);
    let _newest = finished_run(&mut store, "etl", at(5), at(5), RunState::Succeeded);
    let report = store.prune_history(at(1000), false, 100).unwrap();
    assert_eq!(report, HistoryReport::default());
    assert!(exists(&store, &running));
    assert!(exists(&store, &review));
}

#[test]
fn the_newest_finished_run_is_kept_while_a_newer_run_is_open() {
    let mut store = Store::open_for_tests().unwrap();
    let oldest = finished_run(&mut store, "etl", at(0), at(0), RunState::Succeeded);
    let last_finished = finished_run(&mut store, "etl", at(1), at(1), RunState::Failed);
    let (open, _, _) = run_with_attempt(&mut store, "etl", at(2));
    let report = store.prune_history(at(1000), false, 100).unwrap();
    assert_eq!(report.runs, 1);
    assert!(!exists(&store, &oldest));
    assert!(
        exists(&store, &last_finished),
        "how the pipeline last finished"
    );
    assert!(exists(&store, &open));
}

#[test]
fn runs_created_at_the_same_time_keep_the_one_created_last() {
    let mut store = Store::open_for_tests().unwrap();
    let first = finished_run(&mut store, "etl", at(0), at(0), RunState::Succeeded);
    let second = finished_run(&mut store, "etl", at(0), at(0), RunState::Succeeded);
    assert_eq!(store.prune_history(at(30), false, 100).unwrap().runs, 1);
    assert!(!exists(&store, &first));
    assert!(exists(&store, &second));
}

#[test]
fn the_cutoff_is_strict_and_uses_the_end_time() {
    let mut store = Store::open_for_tests().unwrap();
    // Created long ago but ended at day 10.
    let late = finished_run(&mut store, "etl", at(0), at(10), RunState::Succeeded);
    let _newest = finished_run(&mut store, "etl", at(11), at(11), RunState::Succeeded);
    assert_eq!(store.prune_history(at(10), false, 100).unwrap().runs, 0);
    assert!(exists(&store, &late));
    assert_eq!(
        store
            .prune_history(UnixMillis(at(10).0 + 1), false, 100)
            .unwrap()
            .runs,
        1
    );
    assert!(!exists(&store, &late));
}

#[test]
fn a_dry_run_counts_the_same_and_deletes_nothing() {
    let mut store = Store::open_for_tests().unwrap();
    let old = finished_run(&mut store, "etl", at(0), at(0), RunState::Succeeded);
    let _newest = finished_run(&mut store, "etl", at(1), at(1), RunState::Succeeded);
    let dry = store.prune_history(at(30), true, 100).unwrap();
    assert_eq!(dry.runs, 1);
    assert!(exists(&store, &old));
    assert_eq!(store.prune_history(at(30), true, 100).unwrap(), dry);
    let real = store.prune_history(at(30), false, 100).unwrap();
    assert_eq!(real, dry);
}

#[test]
fn pruning_again_deletes_nothing_more() {
    let mut store = Store::open_for_tests().unwrap();
    for d in 0..3 {
        finished_run(&mut store, "etl", at(d), at(d), RunState::Succeeded);
    }
    assert_eq!(store.prune_history(at(30), false, 100).unwrap().runs, 2);
    assert_eq!(
        store.prune_history(at(30), false, 100).unwrap(),
        HistoryReport::default()
    );
}

#[test]
fn a_call_handles_at_most_max_runs_oldest_first() {
    let mut store = Store::open_for_tests().unwrap();
    let runs: Vec<String> = (0..5)
        .map(|d| finished_run(&mut store, "etl", at(d), at(d), RunState::Succeeded))
        .collect();
    assert_eq!(store.prune_history(at(30), false, 2).unwrap().runs, 2);
    assert!(!exists(&store, &runs[0]));
    assert!(!exists(&store, &runs[1]));
    assert!(exists(&store, &runs[2]));
    assert_eq!(store.prune_history(at(30), false, 2).unwrap().runs, 2);
    assert_eq!(store.prune_history(at(30), false, 2).unwrap().runs, 0);
    assert!(exists(&store, &runs[4]));
}

#[test]
fn a_new_run_after_pruning_works_and_other_pipelines_are_untouched() {
    let mut store = Store::open_for_tests().unwrap();
    finished_run(&mut store, "etl", at(0), at(0), RunState::Succeeded);
    finished_run(&mut store, "etl", at(1), at(1), RunState::Succeeded);
    let other = finished_run(&mut store, "report", at(0), at(0), RunState::Succeeded);
    store.prune_history(at(30), false, 100).unwrap();
    assert!(exists(&store, &other));
    let next = finished_run(&mut store, "etl", at(40), at(40), RunState::Succeeded);
    assert!(exists(&store, &next));
}

/// A finished run with one task and both hook rows (`@on_success`,
/// `@on_finish`) recorded, ended at `ended` (RF-112, ADR-032).
fn finished_run_with_hooks(
    store: &mut Store,
    workflow: &str,
    created: UnixMillis,
    ended: UnixMillis,
) -> String {
    let run = NewRun {
        workflow: workflow.into(),
        snapshot: format!("version: 1\nname: {workflow}\ntasks:\n  a:\n    command: [\"true\"]\n"),
        project: "default".into(),
        run_key: format!("manual:{}", rustflow_core::random_hex(4)),
        trigger: Trigger::Manual,
        logical_start: None,
        logical_end: None,
        tasks: vec![
            NewTask {
                task_id: "a".into(),
                max_attempts: 1,
            },
            NewTask {
                task_id: "@on_success".into(),
                max_attempts: 1,
            },
            NewTask {
                task_id: "@on_finish".into(),
                max_attempts: 1,
            },
        ],
    };
    let run_id = store.create_run(&run, created).unwrap().run_id().to_owned();
    store
        .transition_run(&run_id, RunState::Queued, RunState::Running, created)
        .unwrap();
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
            created,
        )
        .unwrap();
    let claim = store
        .claim(&run_id, "a", "w1", UnixMillis(created.0 + 30_000), created)
        .unwrap();
    store
        .finish_attempt_with_output(
            claim.attempt_id,
            claim.fence,
            &Finish {
                attempt_state: AttemptState::Succeeded,
                exit_code: Some(0),
                error: None,
                task_state: TaskState::Succeeded,
                eligible_at: None,
            },
            None,
            ended,
        )
        .unwrap();
    store
        .transition_run(&run_id, RunState::Running, RunState::Succeeded, ended)
        .unwrap();
    run_id
}

#[test]
fn hook_rows_are_counted_apart_from_task_instances() {
    let mut store = Store::open_for_tests().unwrap();
    let old = finished_run_with_hooks(&mut store, "hooked", at(0), at(0));
    let newest = finished_run_with_hooks(&mut store, "hooked", at(1), at(1));
    let report = store.prune_history(at(30), false, 100).unwrap();
    assert_eq!(report.runs, 1);
    assert_eq!(report.task_instances, 1);
    assert_eq!(report.hooks, 2);
    assert_eq!(report.attempts, 1);
    assert!(!exists(&store, &old));
    assert!(exists(&store, &newest));
}
