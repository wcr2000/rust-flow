//! RF-113: the standing-worker registry in the store (ADR-016).
//! See specs/RF-113-worker-pool.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::UnixMillis;
use rustflow_storage::{MAX_WORKER_ID_LEN, Store, StoreError, WORKER_STALE_AFTER_MS, WorkerRecord};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);

fn at(seconds: i64) -> UnixMillis {
    UnixMillis(T0.0 + seconds * 1000)
}

fn store() -> Store {
    Store::open_for_tests().unwrap()
}

fn names(pools: &[&str]) -> Vec<String> {
    pools.iter().map(|p| (*p).to_owned()).collect()
}

#[test]
fn a_registered_worker_is_listed_with_its_pools_slots_and_times() {
    let mut s = store();
    assert!(s.workers().unwrap().is_empty());

    let w = s
        .register_worker("worker-1", &names(&["big", "gpu"]), 8, at(0))
        .unwrap();
    assert_eq!(
        w,
        WorkerRecord {
            worker_id: "worker-1".to_owned(),
            pools: names(&["big", "gpu"]),
            slots: 8,
            started_at: at(0),
            last_seen_at: at(0),
        }
    );
    assert_eq!(s.workers().unwrap(), vec![w]);
}

#[test]
fn no_pools_means_every_pool_and_round_trips_empty() {
    let mut s = store();
    let w = s.register_worker("worker-1", &[], 1, at(0)).unwrap();
    assert!(w.pools.is_empty());
    let listed = s.workers().unwrap();
    assert_eq!(listed.len(), 1);
    assert!(listed[0].pools.is_empty());
    assert_eq!(listed[0].slots, 1);
}

#[test]
fn registering_again_refreshes_the_row_and_keeps_the_start_time() {
    let mut s = store();
    s.register_worker("w", &names(&["default"]), 2, at(0))
        .unwrap();
    let w = s.register_worker("w", &names(&["big"]), 5, at(7)).unwrap();
    assert_eq!(w.worker_id, "w");
    assert_eq!(w.pools, names(&["big"]));
    assert_eq!(w.slots, 5);
    assert_eq!(w.started_at, at(0));
    assert_eq!(w.last_seen_at, at(7));
    assert_eq!(s.workers().unwrap(), vec![w]);
}

#[test]
fn workers_are_listed_by_id_including_stale_ones() {
    let mut s = store();
    s.register_worker("worker-b", &[], 4, at(10)).unwrap();
    s.register_worker("worker-a", &[], 4, at(0)).unwrap();
    let listed = s.workers().unwrap();
    let ids: Vec<&str> = listed.iter().map(|w| w.worker_id.as_str()).collect();
    assert_eq!(ids, vec!["worker-a", "worker-b"]);
    assert!(!listed[0].is_stale(at(10)));
    assert!(listed[1].is_stale(at(10_000)));
}

#[test]
fn a_worker_is_stale_after_three_missed_heartbeats_and_not_before() {
    let mut s = store();
    let w = s.register_worker("w", &[], 1, at(0)).unwrap();
    assert!(!w.is_stale(at(0)));
    assert!(!w.is_stale(UnixMillis(T0.0 + WORKER_STALE_AFTER_MS)));
    assert!(w.is_stale(UnixMillis(T0.0 + WORKER_STALE_AFTER_MS + 1)));
    // A refreshed row starts the count again from its last heartbeat.
    let fresh = s.register_worker("w", &[], 1, at(60)).unwrap();
    assert!(!fresh.is_stale(UnixMillis(T0.0 + 60_000 + WORKER_STALE_AFTER_MS)));
    assert!(fresh.is_stale(UnixMillis(T0.0 + 60_000 + WORKER_STALE_AFTER_MS + 1)));
}

#[test]
fn slots_below_one_are_raised_to_one() {
    let mut s = store();
    let w = s.register_worker("w", &[], 0, at(0)).unwrap();
    assert_eq!(w.slots, 1);
    assert_eq!(s.workers().unwrap()[0].slots, 1);
}

#[test]
fn bad_worker_ids_are_refused_and_leave_no_row() {
    let mut s = store();
    let longest = "x".repeat(MAX_WORKER_ID_LEN);
    assert_eq!(
        s.register_worker(&longest, &[], 1, at(0))
            .unwrap()
            .worker_id,
        longest
    );
    let too_long = "x".repeat(MAX_WORKER_ID_LEN + 1);
    for bad in ["", "has space", "tab\ttab", "new\nline", too_long.as_str()] {
        let err = s.register_worker(bad, &[], 1, at(0)).unwrap_err();
        assert!(matches!(&err, StoreError::Invalid(_)), "{bad:?}: {err}");
    }
    let ids: Vec<String> = s
        .workers()
        .unwrap()
        .into_iter()
        .map(|w| w.worker_id)
        .collect();
    assert_eq!(ids, vec![longest]);
}

#[test]
fn removing_a_worker_reports_whether_there_was_one() {
    let mut s = store();
    s.register_worker("w", &[], 2, at(0)).unwrap();
    assert!(s.remove_worker("w").unwrap());
    assert!(!s.remove_worker("w").unwrap());
    assert!(s.workers().unwrap().is_empty());
}
