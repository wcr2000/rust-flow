//! Identifiers.

use std::hash::{BuildHasher, Hasher, RandomState};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// 64 unpredictable bits for identifiers (not for secrets).
///
/// `RandomState` is seeded from the operating system's random source; mixing
/// in a process-wide counter, the time and the process ID keeps values
/// distinct even when called in a tight loop.
fn random_u64() -> u64 {
    let mut h = RandomState::new().build_hasher();
    h.write_u64(COUNTER.fetch_add(1, Ordering::Relaxed));
    h.write_u128(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0),
    );
    h.write_u32(std::process::id());
    h.finish()
}

/// `n_bytes` random bytes as lower-case hex (identifiers, not secrets).
pub fn random_hex(n_bytes: usize) -> String {
    let mut out = String::with_capacity(n_bytes * 2);
    let mut left = n_bytes;
    while left > 0 {
        let word = random_u64().to_be_bytes();
        for b in word.iter().take(left.min(8)) {
            out.push_str(&format!("{b:02x}"));
        }
        left = left.saturating_sub(8);
    }
    out
}

/// A new run ID: `run_` followed by 20 hex digits (80 random bits).
pub fn new_run_id() -> String {
    format!("run_{}", random_hex(10))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn run_ids_are_well_formed_and_distinct() {
        let ids: HashSet<String> = (0..10_000).map(|_| new_run_id()).collect();
        assert_eq!(ids.len(), 10_000);
        for id in ids.iter().take(10) {
            assert_eq!(id.len(), 24);
            assert!(id.starts_with("run_"));
            assert!(id[4..].bytes().all(|b| b.is_ascii_hexdigit()));
        }
        assert_eq!(random_hex(3).len(), 6);
        assert_eq!(random_hex(17).len(), 34);
    }
}
