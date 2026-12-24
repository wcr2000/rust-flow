//! RF-121: dataset-triggered runs through the scheduler and runner.
//! See specs/RF-121-dataset-triggers.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::{Duration, Instant};

use rustflow_core::{Clock, RunState, SystemClock, UnixMillis};
use rustflow_scheduler::{
    ParamInput, Runner, RunnerConfig, create_manual_run_with_params, dataset_run_key,
    evaluate_datasets, evaluate_datasets_in, pause_dataset_trigger, pause_schedule,
    register_dataset_trigger, register_schedule, resume_dataset_trigger,
};
use rustflow_storage::{CreatedRun, NewRun, NewTask, Store, StoreError, Trigger};

fn now() -> UnixMillis {
    SystemClock.now()
}

/// Run `pipeline` by hand to the end; returns its final state.
fn run(store: &mut Store, pipeline: &str) -> RunState {
    let run_id = create_manual_run_with_params(store, pipeline, None, ParamInput::None, now())
        .unwrap()
        .run_id()
        .to_owned();
    let mut runner = Runner::new(RunnerConfig {
        parallel: 2,
        ..RunnerConfig::default()
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        runner.step(store, now()).unwrap();
        let state = store.run(&run_id).unwrap().unwrap().state;
        if (state.is_terminal() || state == RunState::NeedsReview) && runner.active() == 0 {
            return state;
        }
        assert!(Instant::now() < deadline, "run still {state}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn producer(name: &str, dataset: &str, cmd: &str) -> String {
    format!(
        "version: 1\nname: {name}\ntasks:\n  write:\n    command: [sh, -c, '{cmd}']\n    produces: [{dataset}]\n"
    )
}

fn consumer(datasets: &str, mode: &str) -> String {
    format!(
        "version: 1\nname: report\ntrigger: {{ datasets: [{datasets}], mode: {mode} }}\ntasks:\n  build:\n    command: [\"true\"]\n"
    )
}

fn dataset_runs(store: &Store) -> Vec<String> {
    store
        .runs(Some("report"), 100)
        .unwrap()
        .into_iter()
        .filter(|r| r.trigger == Trigger::Dataset)
        .map(|r| r.run_key)
        .collect()
}

#[test]
fn a_successful_producer_records_an_event_and_starts_the_consumer() {
    let mut store = Store::open_for_tests().unwrap();
    register_dataset_trigger(&mut store, &consumer("orders", "all"), now()).unwrap();
    assert!(
        evaluate_datasets(&mut store, now())
            .unwrap()
            .created
            .is_empty()
    );

    assert_eq!(
        run(&mut store, &producer("load", "orders", "exit 0")),
        RunState::Succeeded
    );
    let ds = store.datasets().unwrap();
    assert_eq!(ds.len(), 1);
    assert_eq!(ds[0].name, "orders");
    assert_eq!(ds[0].events, 1);
    assert_eq!(ds[0].last.workflow.as_deref(), Some("load"));
    assert_eq!(ds[0].last.task_id.as_deref(), Some("write"));

    let report = evaluate_datasets(&mut store, now()).unwrap();
    assert_eq!(report.created.len(), 1, "{report:?}");
    let created = &report.created[0];
    assert_eq!(created.workflow, "report");
    assert_eq!(
        store.run(&created.run_id).unwrap().unwrap().run_key,
        dataset_run_key(ds[0].last.event_id)
    );
    // Evaluating again, or after a restart, starts nothing more.
    assert!(
        evaluate_datasets(&mut store, now())
            .unwrap()
            .created
            .is_empty()
    );
    register_dataset_trigger(&mut store, &consumer("orders", "all"), now()).unwrap();
    assert!(
        evaluate_datasets(&mut store, now())
            .unwrap()
            .created
            .is_empty()
    );
    assert_eq!(dataset_runs(&store).len(), 1);
}

#[test]
fn a_failed_producer_records_nothing() {
    let mut store = Store::open_for_tests().unwrap();
    register_dataset_trigger(&mut store, &consumer("orders", "any"), now()).unwrap();
    assert_eq!(
        run(&mut store, &producer("load", "orders", "exit 3")),
        RunState::Failed
    );
    assert!(store.datasets().unwrap().is_empty());
    assert!(
        evaluate_datasets(&mut store, now())
            .unwrap()
            .created
            .is_empty()
    );
}

#[test]
fn all_waits_for_every_dataset_and_any_does_not() {
    let mut store = Store::open_for_tests().unwrap();
    register_dataset_trigger(&mut store, &consumer("a, b", "all"), now()).unwrap();
    run(&mut store, &producer("pa", "a", "exit 0"));
    run(&mut store, &producer("pa", "a", "exit 0"));
    assert!(
        evaluate_datasets(&mut store, now())
            .unwrap()
            .created
            .is_empty()
    );
    run(&mut store, &producer("pb", "b", "exit 0"));
    assert_eq!(
        evaluate_datasets(&mut store, now()).unwrap().created.len(),
        1
    );
    // Both used: a new `a` alone is not enough.
    run(&mut store, &producer("pa", "a", "exit 0"));
    assert!(
        evaluate_datasets(&mut store, now())
            .unwrap()
            .created
            .is_empty()
    );

    let mut store = Store::open_for_tests().unwrap();
    register_dataset_trigger(&mut store, &consumer("a, b", "any"), now()).unwrap();
    run(&mut store, &producer("pa", "a", "exit 0"));
    assert_eq!(
        evaluate_datasets(&mut store, now()).unwrap().created.len(),
        1
    );
    run(&mut store, &producer("pb", "b", "exit 0"));
    assert_eq!(
        evaluate_datasets(&mut store, now()).unwrap().created.len(),
        1
    );
    assert_eq!(dataset_runs(&store).len(), 2);
}

#[test]
fn events_from_before_the_trigger_existed_are_ignored() {
    let mut store = Store::open_for_tests().unwrap();
    run(&mut store, &producer("load", "orders", "exit 0"));
    register_dataset_trigger(&mut store, &consumer("orders", "any"), now()).unwrap();
    assert!(
        evaluate_datasets(&mut store, now())
            .unwrap()
            .created
            .is_empty()
    );
}

#[test]
fn a_paused_trigger_holds_events_and_uses_them_once_resumed() {
    let mut store = Store::open_for_tests().unwrap();
    register_dataset_trigger(&mut store, &consumer("orders", "any"), now()).unwrap();
    assert!(pause_dataset_trigger(&mut store, "report", now()).unwrap());
    assert!(!pause_dataset_trigger(&mut store, "report", now()).unwrap());
    run(&mut store, &producer("load", "orders", "exit 0"));
    run(&mut store, &producer("load", "orders", "exit 0"));
    assert!(
        evaluate_datasets(&mut store, now())
            .unwrap()
            .created
            .is_empty()
    );
    // Registering again keeps it paused.
    register_dataset_trigger(&mut store, &consumer("orders", "any"), now()).unwrap();
    assert!(store.consumer("report").unwrap().unwrap().paused);
    assert!(resume_dataset_trigger(&mut store, "report", now()).unwrap());
    // Two events while paused: one run for both.
    assert_eq!(
        evaluate_datasets(&mut store, now()).unwrap().created.len(),
        1
    );
    assert!(
        evaluate_datasets(&mut store, now())
            .unwrap()
            .created
            .is_empty()
    );
    assert!(matches!(
        pause_dataset_trigger(&mut store, "nope", now()),
        Err(rustflow_scheduler::SchedulerError::Store(
            StoreError::NotFound(_)
        ))
    ));
}

#[test]
fn removing_the_trigger_from_the_pipeline_unregisters_it() {
    let mut store = Store::open_for_tests().unwrap();
    register_dataset_trigger(&mut store, &consumer("orders", "any"), now()).unwrap();
    let plain = "version: 1\nname: report\ntasks:\n  build:\n    command: [\"true\"]\n";
    assert!(
        register_dataset_trigger(&mut store, plain, now())
            .unwrap()
            .is_none()
    );
    assert!(store.consumer("report").unwrap().is_none());
    run(&mut store, &producer("load", "orders", "exit 0"));
    assert!(
        evaluate_datasets(&mut store, now())
            .unwrap()
            .created
            .is_empty()
    );
}

#[test]
fn old_events_are_pruned_only_once_every_trigger_used_them() {
    let mut store = Store::open_for_tests().unwrap();
    register_dataset_trigger(&mut store, &consumer("orders", "any"), now()).unwrap();
    pause_dataset_trigger(&mut store, "report", now()).unwrap();
    for _ in 0..3 {
        run(&mut store, &producer("load", "orders", "exit 0"));
    }
    let later = UnixMillis(now().0 + 1000);
    // The paused trigger has not used them: nothing goes.
    assert_eq!(store.prune_dataset_events(later, false).unwrap(), 0);
    resume_dataset_trigger(&mut store, "report", now()).unwrap();
    evaluate_datasets(&mut store, now()).unwrap();
    assert_eq!(store.prune_dataset_events(later, true).unwrap(), 2);
    assert_eq!(store.prune_dataset_events(later, false).unwrap(), 2);
    // The newest event of the dataset stays.
    let ds = store.datasets().unwrap();
    assert_eq!(ds[0].events, 1);
    assert_eq!(store.prune_dataset_events(later, false).unwrap(), 0);
}

#[test]
fn a_retried_producer_records_one_event() {
    let mut store = Store::open_for_tests().unwrap();
    let flaky = "version: 1\nname: load\ntasks:\n  write:\n    max_attempts: 2\n    retry_delay_seconds: 0\n    command: [sh, -c, 'test -e \"$0\" || { touch \"$0\"; exit 1; }', MARK]\n    produces: [orders]\n";
    let dir = std::env::temp_dir().join(format!("rf121-mark-{}-{}", std::process::id(), now().0));
    let flaky = flaky.replace("MARK", dir.to_str().unwrap());
    assert_eq!(run(&mut store, &flaky), RunState::Succeeded);
    let _ = std::fs::remove_file(&dir);
    assert_eq!(store.datasets().unwrap()[0].events, 1);
}

#[test]
fn changing_the_datasets_or_mode_starts_the_trigger_afresh() {
    let mut store = Store::open_for_tests().unwrap();
    register_dataset_trigger(&mut store, &consumer("orders", "any"), now()).unwrap();
    for _ in 0..3 {
        run(&mut store, &producer("pb", "b", "exit 0"));
    }
    // Now waiting for `b` too: its older events do not count.
    register_dataset_trigger(&mut store, &consumer("orders, b", "any"), now()).unwrap();
    assert!(
        evaluate_datasets(&mut store, now())
            .unwrap()
            .created
            .is_empty()
    );
    run(&mut store, &producer("pa", "orders", "exit 0"));
    // Same list and mode again: the cursor is kept and the new event counts.
    register_dataset_trigger(&mut store, &consumer("orders, b", "any"), now()).unwrap();
    assert_eq!(
        evaluate_datasets(&mut store, now()).unwrap().created.len(),
        1
    );
}

#[test]
fn pausing_a_pipeline_covers_a_trigger_or_schedule_added_later() {
    let mut store = Store::open_for_tests().unwrap();
    let scheduled = "version: 1\nname: report\nschedule: '0 * * * *'\ntasks:\n  build:\n    command: [\"true\"]\n";
    register_schedule(&mut store, scheduled, now()).unwrap();
    pause_schedule(&mut store, "report", now()).unwrap();
    let both = "version: 1\nname: report\nschedule: '0 * * * *'\ntrigger: { datasets: [orders] }\ntasks:\n  build:\n    command: [\"true\"]\n";
    register_dataset_trigger(&mut store, both, now()).unwrap();
    assert!(store.consumer("report").unwrap().unwrap().paused);
    run(&mut store, &producer("load", "orders", "exit 0"));
    assert!(
        evaluate_datasets(&mut store, now())
            .unwrap()
            .created
            .is_empty()
    );

    let mut store = Store::open_for_tests().unwrap();
    register_dataset_trigger(&mut store, &consumer("orders", "any"), now()).unwrap();
    pause_dataset_trigger(&mut store, "report", now()).unwrap();
    let with_schedule = "version: 1\nname: report\nschedule: '0 * * * *'\ntrigger: { datasets: [orders], mode: any }\ntasks:\n  build:\n    command: [\"true\"]\n";
    register_schedule(&mut store, with_schedule, now()).unwrap();
    assert!(store.schedule("report").unwrap().unwrap().paused);
}

#[test]
fn an_idle_trigger_holds_back_only_its_own_datasets() {
    let mut store = Store::open_for_tests().unwrap();
    // Waits for `orders` and a dataset nobody produces: its cursor never moves.
    let idle = "version: 1\nname: idle\ntrigger: { datasets: [orders, never] }\ntasks:\n  t:\n    command: [\"true\"]\n";
    register_dataset_trigger(&mut store, idle, now()).unwrap();
    for _ in 0..3 {
        run(&mut store, &producer("pb", "b", "exit 0"));
        run(&mut store, &producer("pa", "orders", "exit 0"));
    }
    let later = UnixMillis(now().0 + 1000);
    // All but the newest `b` go; every `orders` event is still unused by `idle`.
    assert_eq!(store.prune_dataset_events(later, false).unwrap(), 2);
    let ds = store.datasets().unwrap();
    let count = |n: &str| ds.iter().find(|d| d.name == n).unwrap().events;
    assert_eq!(count("b"), 1);
    assert_eq!(count("orders"), 3);
    // Events newer than the cutoff stay too.
    assert_eq!(store.prune_dataset_events(UnixMillis(0), false).unwrap(), 0);
}

#[test]
fn a_key_taken_by_another_version_counts_as_that_run() {
    let mut store = Store::open_for_tests().unwrap();
    register_dataset_trigger(&mut store, &consumer("orders", "any"), now()).unwrap();
    run(&mut store, &producer("load", "orders", "exit 0"));
    let key = dataset_run_key(store.datasets().unwrap()[0].last.event_id);
    let other = NewRun {
        workflow: "report".into(),
        snapshot: "version: 1\nname: report\ntasks:\n  other:\n    command: [\"true\"]\n".into(),
        project: "default".into(),
        run_key: key.clone(),
        trigger: Trigger::Dataset,
        logical_start: None,
        logical_end: None,
        tasks: vec![NewTask {
            task_id: "other".into(),
            max_attempts: 1,
        }],
    };
    assert!(matches!(
        store.create_run(&other, now()).unwrap(),
        CreatedRun::Created(_)
    ));
    let report = evaluate_datasets(&mut store, now()).unwrap();
    assert!(
        report.created.is_empty() && report.skipped.is_empty(),
        "{report:?}"
    );
    assert_eq!(store.consumer("report").unwrap().unwrap().cursor, 1);
}

#[test]
fn evaluation_can_be_limited_to_loaded_pipelines() {
    let mut store = Store::open_for_tests().unwrap();
    register_dataset_trigger(&mut store, &consumer("orders", "any"), now()).unwrap();
    run(&mut store, &producer("load", "orders", "exit 0"));
    assert!(
        evaluate_datasets_in(&mut store, now(), |w| w != "report")
            .unwrap()
            .created
            .is_empty()
    );
    assert_eq!(
        evaluate_datasets(&mut store, now()).unwrap().created.len(),
        1
    );
}

#[test]
fn an_external_event_starts_a_consumer_like_a_task_event() {
    let mut store = Store::open_for_tests().unwrap();
    register_dataset_trigger(&mut store, &consumer("orders, customers", "all"), now()).unwrap();
    let orders = store
        .record_external_dataset_event("orders", now())
        .unwrap();
    assert_eq!(orders.workflow, None);
    assert_eq!(orders.run_id, None);
    assert_eq!(orders.task_id, None);
    // One of two datasets is not enough for `all`.
    assert!(
        evaluate_datasets(&mut store, now())
            .unwrap()
            .created
            .is_empty()
    );
    let customers = store
        .record_external_dataset_event("customers", now())
        .unwrap();
    assert!(customers.event_id > orders.event_id);
    let ds = store.datasets().unwrap();
    assert_eq!(ds.len(), 2);
    assert!(
        ds.iter()
            .all(|d| d.last.workflow.is_none() && d.last.run_id.is_none()),
        "{ds:?}"
    );
    let report = evaluate_datasets(&mut store, now()).unwrap();
    assert_eq!(report.created.len(), 1, "{report:?}");
    let created = &report.created[0];
    assert_eq!(created.workflow, "report");
    assert_eq!(
        store.run(&created.run_id).unwrap().unwrap().run_key,
        dataset_run_key(customers.event_id)
    );
    assert_eq!(
        store.consumer("report").unwrap().unwrap().cursor,
        customers.event_id
    );
    assert!(
        evaluate_datasets(&mut store, now())
            .unwrap()
            .created
            .is_empty()
    );
}

/// Step the runner until no run is open, so history retention can delete
/// the finished dataset runs.
fn finish_all(store: &mut Store) {
    let mut runner = Runner::new(RunnerConfig {
        parallel: 4,
        ..RunnerConfig::default()
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        runner.step(store, now()).unwrap();
        if store.open_runs().unwrap().is_empty() && runner.active() == 0 {
            return;
        }
        assert!(Instant::now() < deadline, "runs still open");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn a_dataset_run_records_the_events_that_started_it() {
    let mut store = Store::open_for_tests().unwrap();
    register_dataset_trigger(&mut store, &consumer("orders, customers", "all"), now()).unwrap();
    assert_eq!(
        run(&mut store, &producer("load_orders", "orders", "exit 0")),
        RunState::Succeeded
    );
    assert_eq!(
        run(
            &mut store,
            &producer("load_customers", "customers", "exit 0")
        ),
        RunState::Succeeded
    );

    let report = evaluate_datasets(&mut store, now()).unwrap();
    assert_eq!(report.created.len(), 1, "{report:?}");
    let first = report.created[0].run_id.clone();
    let events = store.run_dataset_events(&first).unwrap();
    assert_eq!(events.len(), 2, "{events:?}");
    assert_eq!(
        (events[0].event_id, events[0].dataset.as_str()),
        (1, "orders")
    );
    assert_eq!(
        (events[1].event_id, events[1].dataset.as_str()),
        (2, "customers")
    );
    // A manual run of the same pipeline is started by no dataset event.
    let manual = create_manual_run_with_params(
        &mut store,
        &consumer("orders, customers", "all"),
        None,
        ParamInput::None,
        now(),
    )
    .unwrap()
    .run_id()
    .to_owned();
    assert!(store.run_dataset_events(&manual).unwrap().is_empty());
    // Evaluating again records nothing more on the first run.
    assert!(
        evaluate_datasets(&mut store, now())
            .unwrap()
            .created
            .is_empty()
    );
    assert_eq!(store.run_dataset_events(&first).unwrap().len(), 2);

    // A second pair of events starts a second run with only its own events.
    assert_eq!(
        run(&mut store, &producer("load_orders", "orders", "exit 0")),
        RunState::Succeeded
    );
    assert_eq!(
        run(
            &mut store,
            &producer("load_customers", "customers", "exit 0")
        ),
        RunState::Succeeded
    );
    let again = evaluate_datasets(&mut store, now()).unwrap();
    assert_eq!(again.created.len(), 1, "{again:?}");
    let second = again.created[0].run_id.clone();
    let events = store.run_dataset_events(&second).unwrap();
    assert_eq!(events.len(), 2, "{events:?}");
    assert_eq!(
        (events[0].event_id, events[1].event_id),
        (3, 4),
        "{events:?}"
    );

    // Pruning the older events leaves both records intact.
    let later = UnixMillis(now().0 + 86_400_000);
    assert_eq!(store.prune_dataset_events(later, false).unwrap(), 2);
    assert_eq!(store.run_dataset_events(&first).unwrap().len(), 2);
    assert_eq!(store.run_dataset_events(&second).unwrap().len(), 2);

    // History retention deletes the older run's record with the run.
    finish_all(&mut store);
    let history = store.prune_history(later, false, 100).unwrap();
    assert!(history.runs >= 1, "{history:?}");
    assert!(store.run_dataset_events(&first).unwrap().is_empty());
}
