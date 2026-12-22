//! RF-113: runners register in the worker registry while they run (ADR-016).
//! See specs/RF-113-worker-pool.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::UnixMillis;
use rustflow_scheduler::{
    ParamInput, Runner, RunnerConfig, WORKER_HEARTBEAT_MS, create_manual_run_with_params,
};
use rustflow_storage::{Store, WORKER_STALE_AFTER_MS};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);
const ONE_TASK: &str = "version: 1\nname: p\ntasks:\n  t:\n    command: [\"true\"]\n";

fn at(ms: i64) -> UnixMillis {
    UnixMillis(T0.0 + ms)
}

fn runner(id: &str, pools: &[&str], tick: bool) -> Runner {
    Runner::new(RunnerConfig {
        worker_id: id.to_owned(),
        parallel: 3,
        pools: pools.iter().map(|p| (*p).to_owned()).collect(),
        tick,
        ..RunnerConfig::default()
    })
}

#[test]
fn a_runner_registers_on_its_first_step_and_refreshes_every_heartbeat() {
    let mut store = Store::open_for_tests().unwrap();
    let mut r = runner("worker-a", &["big"], false);
    assert!(store.workers().unwrap().is_empty());

    r.step(&mut store, at(0)).unwrap();
    let listed = store.workers().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].worker_id, "worker-a");
    assert_eq!(listed[0].pools, vec!["big".to_owned()]);
    assert_eq!(listed[0].slots, 3);
    assert_eq!(listed[0].started_at, at(0));
    assert_eq!(listed[0].last_seen_at, at(0));

    // Nothing is written before the heartbeat interval has passed.
    r.step(&mut store, at(WORKER_HEARTBEAT_MS - 1)).unwrap();
    assert_eq!(store.workers().unwrap()[0].last_seen_at, at(0));

    r.step(&mut store, at(WORKER_HEARTBEAT_MS)).unwrap();
    let listed = store.workers().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].started_at, at(0));
    assert_eq!(listed[0].last_seen_at, at(WORKER_HEARTBEAT_MS));

    // Three missed heartbeats is the staleness limit.
    assert_eq!(WORKER_STALE_AFTER_MS, WORKER_HEARTBEAT_MS * 3);
    assert!(!listed[0].is_stale(at(WORKER_HEARTBEAT_MS + WORKER_STALE_AFTER_MS)));
    assert!(listed[0].is_stale(at(WORKER_HEARTBEAT_MS + WORKER_STALE_AFTER_MS + 1)));
}

#[test]
fn shutdown_removes_the_row_and_a_later_step_registers_again() {
    let mut store = Store::open_for_tests().unwrap();
    let mut r = runner("worker-a", &[], false);
    r.step(&mut store, at(0)).unwrap();
    assert_eq!(r.shutdown(&mut store, at(1_000)).unwrap(), 0);
    assert!(store.workers().unwrap().is_empty());

    r.step(&mut store, at(2_000)).unwrap();
    let listed = store.workers().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].started_at, at(2_000));
}

#[test]
fn a_runner_records_the_bundle_label_it_serves_and_a_plain_one_records_none() {
    let mut store = Store::open_for_tests().unwrap();
    let mut labelled = Runner::new(RunnerConfig {
        worker_id: "worker-b".to_owned(),
        bundle: Some("v1.2.3".to_owned()),
        ..RunnerConfig::default()
    });
    labelled.step(&mut store, at(0)).unwrap();
    assert_eq!(
        store.workers().unwrap()[0].bundle.as_deref(),
        Some("v1.2.3")
    );
    labelled.shutdown(&mut store, at(1_000)).unwrap();

    let mut plain = runner("worker-a", &[], false);
    plain.step(&mut store, at(2_000)).unwrap();
    let listed = store.workers().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].worker_id, "worker-a");
    assert_eq!(listed[0].bundle, None);
}

#[test]
fn an_only_run_runner_never_registers() {
    let mut store = Store::open_for_tests().unwrap();
    let run = create_manual_run_with_params(&mut store, ONE_TASK, None, ParamInput::None, at(0))
        .unwrap()
        .run_id()
        .to_owned();
    let mut r = Runner::new(RunnerConfig {
        worker_id: "cli-1".to_owned(),
        only_run: Some(run),
        ..RunnerConfig::default()
    });
    r.step(&mut store, at(0)).unwrap();
    r.step(&mut store, at(WORKER_HEARTBEAT_MS)).unwrap();
    assert!(store.workers().unwrap().is_empty());
    let _ = r.shutdown(&mut store, at(WORKER_HEARTBEAT_MS + 1)).unwrap();
    assert!(store.workers().unwrap().is_empty());
}

#[test]
fn a_runner_draining_from_its_first_step_never_registers() {
    let mut store = Store::open_for_tests().unwrap();
    let mut r = runner("serve-1", &[], true);
    r.drain();
    r.step(&mut store, at(0)).unwrap();
    r.step(&mut store, at(WORKER_HEARTBEAT_MS)).unwrap();
    assert!(store.workers().unwrap().is_empty());
    r.shutdown(&mut store, at(WORKER_HEARTBEAT_MS + 1)).unwrap();
    assert!(store.workers().unwrap().is_empty());
}

#[test]
fn a_registered_runner_keeps_its_row_fresh_while_it_drains() {
    let mut store = Store::open_for_tests().unwrap();
    let mut r = runner("worker-a", &["big"], true);
    r.step(&mut store, at(0)).unwrap();
    assert_eq!(store.workers().unwrap().len(), 1);

    r.drain();
    r.step(&mut store, at(WORKER_HEARTBEAT_MS)).unwrap();
    let listed = store.workers().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].started_at, at(0));
    assert_eq!(listed[0].last_seen_at, at(WORKER_HEARTBEAT_MS));

    r.shutdown(&mut store, at(WORKER_HEARTBEAT_MS + 500))
        .unwrap();
    assert!(store.workers().unwrap().is_empty());
}

#[test]
fn two_runners_are_listed_and_one_stopping_leaves_the_other() {
    let mut store = Store::open_for_tests().unwrap();
    let mut a = runner("worker-a", &[], false);
    let mut b = runner("worker-b", &["big"], false);
    a.step(&mut store, at(0)).unwrap();
    b.step(&mut store, at(0)).unwrap();
    let ids: Vec<String> = store
        .workers()
        .unwrap()
        .into_iter()
        .map(|w| w.worker_id)
        .collect();
    assert_eq!(ids, vec!["worker-a".to_owned(), "worker-b".to_owned()]);

    a.shutdown(&mut store, at(1_000)).unwrap();
    let listed = store.workers().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].worker_id, "worker-b");
    b.shutdown(&mut store, at(1_000)).unwrap();
    assert!(store.workers().unwrap().is_empty());
}
