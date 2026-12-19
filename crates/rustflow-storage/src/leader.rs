//! Scheduler leadership (RF-130): which of several `serve` processes on one
//! store evaluates schedules and triggers, ticks runs and prunes history.
//! See `specs/RF-130-scheduler-failover.md`.
//!
//! A lease with an expiry time, renewed by its holder. Correctness never
//! depends on it: every scheduling write is a compare-and-set under the
//! write lock, so two leaders for a moment (clock skew, a stalled loop) only
//! duplicate work. The lease keeps that from being the normal case.

use rustflow_core::UnixMillis;

use crate::db::{OptionalExtension, TransactionBehavior, params};
use crate::{Result, Store};

/// Who holds a role's lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Leadership {
    /// The holder's ID.
    pub holder: String,
    /// When this holder took the lease.
    pub acquired_at: UnixMillis,
    /// When the lease runs out unless renewed.
    pub expires_at: UnixMillis,
}

impl Store {
    /// Take or renew the lease on `role` for `holder` until `until`. Returns
    /// whether `holder` holds it now: true if it was free, expired at `now`,
    /// or already `holder`'s.
    pub fn claim_leadership(
        &mut self,
        role: &str,
        holder: &str,
        now: UnixMillis,
        until: UnixMillis,
    ) -> Result<bool> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current: Option<(String, i64)> = tx
            .query_row(
                "SELECT holder, expires_at FROM leader WHERE name = ?1",
                params![role],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let won = match current {
            None => {
                tx.execute(
                    "INSERT INTO leader (name, holder, acquired_at, expires_at)
                     VALUES (?1, ?2, ?3, ?4)",
                    params![role, holder, now.0, until.0],
                )?;
                true
            }
            Some((h, _)) if h == holder => {
                tx.execute(
                    "UPDATE leader SET expires_at = ?2 WHERE name = ?1",
                    params![role, until.0],
                )?;
                true
            }
            Some((_, expires)) if expires <= now.0 => {
                tx.execute(
                    "UPDATE leader SET holder = ?2, acquired_at = ?3, expires_at = ?4
                     WHERE name = ?1",
                    params![role, holder, now.0, until.0],
                )?;
                true
            }
            Some(_) => false,
        };
        tx.commit()?;
        Ok(won)
    }

    /// Give up `role` if `holder` holds it, so another process can take it
    /// at once. Does nothing otherwise.
    pub fn release_leadership(&mut self, role: &str, holder: &str) -> Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "DELETE FROM leader WHERE name = ?1 AND holder = ?2",
            params![role, holder],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// The current lease on `role`, expired or not.
    pub fn leadership(&self, role: &str) -> Result<Option<Leadership>> {
        Ok(self
            .conn
            .query_row(
                "SELECT holder, acquired_at, expires_at FROM leader WHERE name = ?1",
                params![role],
                |r| {
                    Ok(Leadership {
                        holder: r.get(0)?,
                        acquired_at: UnixMillis(r.get(1)?),
                        expires_at: UnixMillis(r.get(2)?),
                    })
                },
            )
            .optional()?)
    }
}
