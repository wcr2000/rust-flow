//! RF-130: the scheduler leadership lease. See
//! specs/RF-130-scheduler-failover.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::UnixMillis;
use rustflow_storage::Store;

const T0: UnixMillis = UnixMillis(1_766_000_000_000);

fn at(ms: i64) -> UnixMillis {
    UnixMillis(T0.0 + ms)
}

#[test]
fn one_holder_at_a_time_until_the_lease_runs_out() {
    let mut s = Store::open_for_tests().unwrap();
    assert_eq!(s.leadership("scheduler").unwrap(), None);
    assert!(
        s.claim_leadership("scheduler", "a", T0, at(15_000))
            .unwrap()
    );
    // Another holder waits while the lease runs.
    assert!(
        !s.claim_leadership("scheduler", "b", at(1_000), at(16_000))
            .unwrap()
    );
    // The holder renews; its start time stays.
    assert!(
        s.claim_leadership("scheduler", "a", at(10_000), at(25_000))
            .unwrap()
    );
    let l = s.leadership("scheduler").unwrap().unwrap();
    assert_eq!(
        (l.holder.as_str(), l.acquired_at, l.expires_at),
        ("a", T0, at(25_000))
    );
    assert!(
        !s.claim_leadership("scheduler", "b", at(24_999), at(40_000))
            .unwrap()
    );
    // Once it runs out, the other takes over and the old holder cannot renew.
    assert!(
        s.claim_leadership("scheduler", "b", at(25_000), at(40_000))
            .unwrap()
    );
    assert!(
        !s.claim_leadership("scheduler", "a", at(25_001), at(40_001))
            .unwrap()
    );
    let l = s.leadership("scheduler").unwrap().unwrap();
    assert_eq!((l.holder.as_str(), l.acquired_at), ("b", at(25_000)));
}

#[test]
fn releasing_hands_over_at_once_and_only_the_holder_can() {
    let mut s = Store::open_for_tests().unwrap();
    assert!(
        s.claim_leadership("scheduler", "a", T0, at(15_000))
            .unwrap()
    );
    s.release_leadership("scheduler", "b").unwrap();
    assert!(
        !s.claim_leadership("scheduler", "b", at(1), at(15_001))
            .unwrap()
    );
    s.release_leadership("scheduler", "a").unwrap();
    assert_eq!(s.leadership("scheduler").unwrap(), None);
    assert!(
        s.claim_leadership("scheduler", "b", at(2), at(15_002))
            .unwrap()
    );
    // Roles are independent.
    assert!(s.claim_leadership("other", "a", at(3), at(15_003)).unwrap());
}
