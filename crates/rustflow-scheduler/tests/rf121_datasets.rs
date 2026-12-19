//! RF-121: dataset-triggered runs through the scheduler and runner.
//! See specs/RF-121-dataset-triggers.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::{Duration, Instant};

use rustflow_core::{Clock, RunState, SystemClock, UnixMillis};
use rustflow_scheduler::{
    ParamInput, Runner, RunnerConfig, create_manual_run_with_params, dataset_run_key,
    evaluate_datasets, pause_dataset_trigger, register_dataset_trigger, resume_dataset_trigger,
};
use rustflow_storage::{Store, StoreError, Trigger};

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
    let mut store = Store::open_in_memory().unwrap();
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
    assert_eq!(ds[0].last.workflow, "load");
    assert_eq!(ds[0].last.task_id, "write");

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
    let mut store = Store::open_in_memory().unwrap();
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
    let mut store = Store::open_in_memory().unwrap();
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

    let mut store = Store::open_in_memory().unwrap();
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
    let mut store = Store::open_in_memory().unwrap();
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
    let mut store = Store::open_in_memory().unwrap();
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
    let mut store = Store::open_in_memory().unwrap();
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
    let mut store = Store::open_in_memory().unwrap();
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
