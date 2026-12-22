//! Stored variables and their change history (RF-116 part 3). See
//! `specs/RF-116-secrets-and-variables.md`.
//!
//! A variable is non-secret configuration a pipeline reads with
//! `{variable: NAME}` when a task starts. The store keeps the current
//! value and one audit row for every set or delete, naming the actor that
//! made it.

use rustflow_core::UnixMillis;

use crate::db::{OptionalExtension, TransactionBehavior, params};
use crate::{Result, Store, StoreError};

/// Most characters of a variable name: `A-Z`, `a-z`, `0-9`, `_` or `-`.
pub const MAX_VARIABLE_NAME_LEN: usize = 64;
/// Most bytes of a variable value.
pub const MAX_VARIABLE_VALUE_BYTES: usize = 4 * 1024;
/// Shortest time between two writes of a variable's last-used instant
/// (RF-116 part 4): a read refreshes `last_used_at` only when the stored
/// instant is absent or at least this old, so a busy variable does not
/// cost one store write per attempt.
pub const VARIABLE_USE_GRANULARITY_MS: i64 = 60_000;

/// A stored variable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VariableRecord {
    /// Name the pipeline refers to.
    pub name: String,
    /// Current value; never redacted (variables are non-secret).
    pub value: String,
    /// When the value was last set.
    pub updated_at: UnixMillis,
    /// When a task last resolved the value, at the granularity of
    /// [`VARIABLE_USE_GRANULARITY_MS`]; `None` until the first recorded use.
    pub last_used_at: Option<UnixMillis>,
}

/// One recorded change of a variable: a set or a delete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VariableAuditRecord {
    /// Row ID, ascending in change order.
    pub id: i64,
    /// Name of the variable.
    pub name: String,
    /// When the change was made.
    pub changed_at: UnixMillis,
    /// Who made it (`api`, `cli`, …).
    pub actor: String,
    /// Value before the change; `None` when it was created.
    pub old_value: Option<String>,
    /// Value after the change; `None` when it was deleted.
    pub new_value: Option<String>,
}

/// Whether `name` is a valid variable name: 1 to [`MAX_VARIABLE_NAME_LEN`]
/// characters of `A-Z`, `a-z`, `0-9`, `_` or `-`.
pub fn is_variable_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_VARIABLE_NAME_LEN
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Whether `value` is an acceptable variable value: at most
/// [`MAX_VARIABLE_VALUE_BYTES`] bytes of UTF-8 without NUL.
pub fn is_variable_value(value: &str) -> bool {
    value.len() <= MAX_VARIABLE_VALUE_BYTES && !value.contains('\0')
}

fn check_name(name: &str) -> Result<()> {
    if is_variable_name(name) {
        Ok(())
    } else {
        Err(StoreError::Invalid(format!(
            "variable name `{}` is not 1-{MAX_VARIABLE_NAME_LEN} characters of A-Z, a-z, 0-9, `_` or `-`",
            name.escape_default()
        )))
    }
}

fn check_value(value: &str) -> Result<()> {
    if !is_variable_value(value) {
        return Err(StoreError::Invalid(format!(
            "variable value must be at most {MAX_VARIABLE_VALUE_BYTES} bytes and contain no NUL"
        )));
    }
    Ok(())
}

fn variable_from_row(r: &crate::db::Row<'_>) -> crate::db::Result<VariableRecord> {
    let last_used_at: Option<i64> = r.get(3)?;
    Ok(VariableRecord {
        name: r.get(0)?,
        value: r.get(1)?,
        updated_at: UnixMillis(r.get(2)?),
        last_used_at: last_used_at.map(UnixMillis),
    })
}

fn audit_from_row(r: &crate::db::Row<'_>) -> crate::db::Result<VariableAuditRecord> {
    Ok(VariableAuditRecord {
        id: r.get(0)?,
        name: r.get(1)?,
        changed_at: UnixMillis(r.get(2)?),
        actor: r.get(3)?,
        old_value: r.get(4)?,
        new_value: r.get(5)?,
    })
}

impl Store {
    /// The stored variable `name`, or `None`. An invalid name is an
    /// error, not a missing variable.
    pub fn variable(&self, name: &str) -> Result<Option<VariableRecord>> {
        check_name(name)?;
        let v = self
            .conn
            .query_row(
                "SELECT name, value, updated_at, last_used_at FROM variable WHERE name = ?1",
                params![name],
                variable_from_row,
            )
            .optional()?;
        Ok(v)
    }

    /// Every stored variable, ordered by name.
    pub fn variables(&self) -> Result<Vec<VariableRecord>> {
        let mut stmt = self
            .conn
            .prepare("SELECT name, value, updated_at, last_used_at FROM variable ORDER BY name")?;
        let rows = stmt.query_map((), variable_from_row)?;
        Ok(rows.collect::<crate::db::Result<Vec<_>>>()?)
    }

    /// Set `name` to `value`, creating it if needed, and record the change
    /// for `updated_at` and the store's actor. Returns the stored record.
    /// A recorded last use (RF-116 part 4) is kept: the entry was already
    /// resolved once, whatever its value is now.
    pub fn set_variable(
        &mut self,
        name: &str,
        value: &str,
        now: UnixMillis,
    ) -> Result<VariableRecord> {
        check_name(name)?;
        check_value(value)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let old: Option<(String, Option<i64>)> = tx
            .query_row(
                "SELECT value, last_used_at FROM variable WHERE name = ?1",
                params![name],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let (old_value, last_used_at) = match old {
            Some((value, last_used_at)) => (Some(value), last_used_at.map(UnixMillis)),
            None => (None, None),
        };
        tx.execute(
            "INSERT INTO variable (name, value, updated_at) VALUES (?1, ?2, ?3)
             ON CONFLICT (name) DO UPDATE SET
                 value = excluded.value, updated_at = excluded.updated_at",
            params![name, value, now.0],
        )?;
        tx.execute(
            "INSERT INTO variable_audit (name, changed_at, actor, old_value, new_value)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![name, now.0, self.actor.as_str(), old_value, value],
        )?;
        tx.commit()?;
        Ok(VariableRecord {
            name: name.to_owned(),
            value: value.to_owned(),
            updated_at: now,
            last_used_at,
        })
    }

    /// Record that a task resolved `name` at `now` (RF-116 part 4). Writes
    /// only when the stored instant is absent or at least
    /// [`VARIABLE_USE_GRANULARITY_MS`] old, so the hot path does not add a
    /// write per attempt; an instant in the future is left alone. Returns
    /// whether a row was written. An unknown name writes nothing; a change
    /// log row is never added.
    pub fn record_variable_use(&self, name: &str, now: UnixMillis) -> Result<bool> {
        check_name(name)?;
        let before = now.0.saturating_sub(VARIABLE_USE_GRANULARITY_MS);
        let n = self.conn.execute(
            "UPDATE variable SET last_used_at = ?2
             WHERE name = ?1
               AND (last_used_at IS NULL OR last_used_at <= ?3)",
            params![name, now.0, before],
        )?;
        Ok(n == 1)
    }

    /// Delete the variable `name` if it exists, recording the change.
    /// Returns whether there was one.
    pub fn delete_variable(&mut self, name: &str, now: UnixMillis) -> Result<bool> {
        check_name(name)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let old: Option<String> = tx
            .query_row(
                "SELECT value FROM variable WHERE name = ?1",
                params![name],
                |r| r.get(0),
            )
            .optional()?;
        let Some(old) = old else {
            return Ok(false);
        };
        tx.execute("DELETE FROM variable WHERE name = ?1", params![name])?;
        tx.execute(
            "INSERT INTO variable_audit (name, changed_at, actor, old_value, new_value)
             VALUES (?1, ?2, ?3, ?4, NULL)",
            params![name, now.0, self.actor.as_str(), old],
        )?;
        tx.commit()?;
        Ok(true)
    }

    /// Changes recorded for `name`, or for every variable when `name` is
    /// `None`, oldest first, at most `limit` rows.
    pub fn variable_audit(
        &self,
        name: Option<&str>,
        limit: u32,
    ) -> Result<Vec<VariableAuditRecord>> {
        let rows = match name {
            Some(name) => {
                let mut stmt = self.conn.prepare(
                    "SELECT id, name, changed_at, actor, old_value, new_value
                     FROM variable_audit WHERE name = ?1 ORDER BY id LIMIT ?2",
                )?;
                let rows = stmt.query_map(params![name, limit], audit_from_row)?;
                rows.collect::<crate::db::Result<Vec<_>>>()?
            }
            None => {
                let mut stmt = self.conn.prepare(
                    "SELECT id, name, changed_at, actor, old_value, new_value
                     FROM variable_audit ORDER BY id LIMIT ?1",
                )?;
                let rows = stmt.query_map(params![limit], audit_from_row)?;
                rows.collect::<crate::db::Result<Vec<_>>>()?
            }
        };
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_and_values_are_checked_by_the_documented_limits() {
        assert!(is_variable_name("api_endpoint"));
        assert!(is_variable_name("a-b_9"));
        assert!(is_variable_name(&"x".repeat(MAX_VARIABLE_NAME_LEN)));
        assert!(!is_variable_name(""));
        assert!(!is_variable_name("has space"));
        assert!(!is_variable_name("a.b"));
        assert!(!is_variable_name(&"x".repeat(MAX_VARIABLE_NAME_LEN + 1)));
        assert!(is_variable_value(""));
        assert!(is_variable_value(&"x".repeat(MAX_VARIABLE_VALUE_BYTES)));
        assert!(!is_variable_value(
            &"x".repeat(MAX_VARIABLE_VALUE_BYTES + 1)
        ));
        assert!(!is_variable_value("a\0b"));
    }
}
