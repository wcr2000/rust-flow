//! RF-113: ready tasks whose pool or bundle no live worker serves (ADR-024).
//! See specs/RF-113-worker-pool.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::{UnixMillis, UnservedRequirement};
use rustflow_scheduler::{ParamInput, create_manual_run_with_params, tick, unserved_requirements};
use rustflow_storage::{Store, WORKER_STALE_AFTER_MS};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);

const TWO_POOLS: &str = "version: 1\nname: p\ntasks:\n  light:\n    command: [\"true\"]\n  heavy:\n    pool: big\n    command: [\"true\"]\n";
const BUNDLED: &str = "version: 1\nname: q\nbundle: v1\ntasks:\n  t:\n    command: [\"true\"]\n";
const CHAIN: &str = "version: 1\nname: c\ntasks:\n  first:\n    command: [\"true\"]\n  second:\n    depends_on: [first]\n    pool: big\n    command: [\"true\"]\n";

fn start(store: &mut Store, pipeline: &str) -> String {
    create_manual_run_with_params(store, pipeline, None, ParamInput::None, T0)
        .unwrap()
        .run_id()
        .to_owned()
}

fn at(ms: i64) -> UnixMillis {
    UnixMillis(T0.0 + ms)
}

fn groups(list: &[UnservedRequirement]) -> Vec<(&str, Option<&str>, usize)> {
    list.iter()
        .map(|u| (u.pool.as_str(), u.bundle.as_deref(), u.ready_tasks))
        .collect()
}

#[test]
fn ready_tasks_with_no_worker_are_grouped_by_pool_and_bundle() {
    let mut store = Store::open_for_tests().unwrap();
    start(&mut store, TWO_POOLS);
    start(&mut store, BUNDLED);
    tick(&mut store, T0).unwrap();

    let unserved = unserved_requirements(&store, T0).unwrap();
    assert_eq!(
        groups(&unserved),
        vec![
            ("big", None, 1),
            ("default", None, 1),
            ("default", Some("v1"), 1),
        ]
    );
}

#[test]
fn a_live_worker_serves_the_pools_and_bundle_it_was_started_with() {
    let mut store = Store::open_for_tests().unwrap();
    start(&mut store, TWO_POOLS);
    start(&mut store, BUNDLED);
    tick(&mut store, T0).unwrap();

    // Every pool, bundle v1: it also serves pipelines without a bundle.
    store
        .register_worker("all", &[], Some("v1"), 4, T0)
        .unwrap();
    assert!(unserved_requirements(&store, T0).unwrap().is_empty());

    // Pool big only, bundle v1: the default pool is left unserved.
    store.remove_worker("all").unwrap();
    store
        .register_worker("big", &["big".to_owned()], Some("v1"), 4, T0)
        .unwrap();
    assert_eq!(
        groups(&unserved_requirements(&store, T0).unwrap()),
        vec![("default", None, 1), ("default", Some("v1"), 1)]
    );

    // No bundle label: the bundled pipeline waits, unlabelled ones do not.
    store.remove_worker("big").unwrap();
    store
        .register_worker("plain", &["big".to_owned()], None, 4, T0)
        .unwrap();
    assert_eq!(
        groups(&unserved_requirements(&store, T0).unwrap()),
        vec![("default", None, 1), ("default", Some("v1"), 1),]
    );
}

#[test]
fn a_stale_worker_serves_nothing() {
    let mut store = Store::open_for_tests().unwrap();
    start(&mut store, TWO_POOLS);
    tick(&mut store, T0).unwrap();
    store.register_worker("all", &[], None, 4, T0).unwrap();
    assert!(
        unserved_requirements(&store, at(WORKER_STALE_AFTER_MS))
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        groups(&unserved_requirements(&store, at(WORKER_STALE_AFTER_MS + 1)).unwrap()),
        vec![("big", None, 1), ("default", None, 1)]
    );
}

#[test]
fn only_ready_tasks_of_open_runs_count() {
    let mut store = Store::open_for_tests().unwrap();
    start(&mut store, CHAIN);
    tick(&mut store, T0).unwrap();
    // `second` waits for `first`, so only `first` is ready.
    assert_eq!(
        groups(&unserved_requirements(&store, T0).unwrap()),
        vec![("default", None, 1)]
    );
}
