//! The database connection behind [`crate::Store`]: SQLite (one file, one
//! host) or PostgreSQL (shared, RF-101). See
//! `specs/RF-101-postgres-store.md`.
//!
//! The store's SQL is written once, in the dialect both engines accept,
//! with `?N` parameters. For PostgreSQL it is translated just before it is
//! sent: `?N` becomes `$N`, `instr(` becomes `strpos(` and `char(10)`
//! becomes `chr(10)`. Values go through [`ToParam`] and [`FromCol`], which
//! map Rust types to both engines the same way (booleans are integers 0
//! and 1 in both).

use std::cell::RefCell;
use std::fmt;

/// Lock that serializes writing transactions on PostgreSQL, like SQLite's
/// single writer, so the store's compare-and-set logic behaves the same on
/// both engines. An arbitrary constant ("RFLW").
const PG_WRITE_LOCK: i64 = 0x5246_4c57;

/// A database error.
#[derive(Debug)]
pub enum DbError {
    /// SQLite reported an error.
    Sqlite(rusqlite::Error),
    /// PostgreSQL (or the connection to it) reported an error.
    Postgres(rustflow_pg::Error),
    /// A query expected a row and found none.
    NoRows,
    /// A stored value could not be read as the expected type.
    Conversion(String),
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sqlite(e) => write!(f, "{e}"),
            Self::Postgres(e) => write!(f, "{e}"),
            Self::NoRows => f.write_str("query returned no rows"),
            Self::Conversion(m) => write!(f, "unreadable stored value: {m}"),
        }
    }
}

impl std::error::Error for DbError {}

impl From<rusqlite::Error> for DbError {
    fn from(e: rusqlite::Error) -> Self {
        match e {
            rusqlite::Error::QueryReturnedNoRows => Self::NoRows,
            rusqlite::Error::FromSqlConversionFailure(..)
            | rusqlite::Error::InvalidColumnType(..)
            | rusqlite::Error::IntegralValueOutOfRange(..) => Self::Conversion(e.to_string()),
            e => Self::Sqlite(e),
        }
    }
}

impl From<rustflow_pg::Error> for DbError {
    fn from(e: rustflow_pg::Error) -> Self {
        Self::Postgres(e)
    }
}

/// Database result.
pub type Result<T> = std::result::Result<T, DbError>;

/// `.optional()`: a missing row as `None`.
pub trait OptionalExtension<T> {
    /// `Ok(None)` instead of [`DbError::NoRows`].
    fn optional(self) -> Result<Option<T>>;
}

impl<T> OptionalExtension<T> for Result<T> {
    fn optional(self) -> Result<Option<T>> {
        match self {
            Ok(v) => Ok(Some(v)),
            Err(DbError::NoRows) => Ok(None),
            Err(e) => Err(e),
        }
    }
}

/// A parameter value, the same for both engines.
#[derive(Debug, Clone, PartialEq)]
pub enum Param {
    /// NULL of the given kind.
    Null(Kind),
    /// Integer (also booleans, as 0 and 1).
    Int(i64),
    /// Floating point.
    Real(f64),
    /// Text.
    Text(String),
    /// Bytes.
    Blob(Vec<u8>),
}

/// What a NULL stands for (PostgreSQL needs a type for it).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// Integer.
    Int,
    /// Floating point.
    Real,
    /// Text.
    Text,
    /// Bytes.
    Blob,
}

/// A Rust value usable as a statement parameter.
pub trait ToParam {
    /// The kind of value, for NULLs.
    const KIND: Kind;
    /// The value.
    fn to_param(&self) -> Param;
}

macro_rules! int_param {
    ($($t:ty),*) => {$(
        impl ToParam for $t {
            const KIND: Kind = Kind::Int;
            fn to_param(&self) -> Param {
                Param::Int(i64::try_from(*self).unwrap_or(i64::MAX))
            }
        }
    )*};
}
int_param!(i64, i32, u32, u64, usize, u8, i16, u16);

impl ToParam for bool {
    const KIND: Kind = Kind::Int;
    fn to_param(&self) -> Param {
        Param::Int(i64::from(*self))
    }
}

impl ToParam for f64 {
    const KIND: Kind = Kind::Real;
    fn to_param(&self) -> Param {
        Param::Real(*self)
    }
}

impl ToParam for str {
    const KIND: Kind = Kind::Text;
    fn to_param(&self) -> Param {
        Param::Text(self.to_owned())
    }
}

impl ToParam for String {
    const KIND: Kind = Kind::Text;
    fn to_param(&self) -> Param {
        Param::Text(self.clone())
    }
}

impl ToParam for [u8] {
    const KIND: Kind = Kind::Blob;
    fn to_param(&self) -> Param {
        Param::Blob(self.to_vec())
    }
}

impl ToParam for Vec<u8> {
    const KIND: Kind = Kind::Blob;
    fn to_param(&self) -> Param {
        Param::Blob(self.clone())
    }
}

impl<T: ToParam + ?Sized> ToParam for &T {
    const KIND: Kind = T::KIND;
    fn to_param(&self) -> Param {
        (**self).to_param()
    }
}

impl<T: ToParam> ToParam for Option<T> {
    const KIND: Kind = T::KIND;
    fn to_param(&self) -> Param {
        match self {
            Some(v) => v.to_param(),
            None => Param::Null(T::KIND),
        }
    }
}

/// A list of statement parameters.
pub trait Params {
    /// The values, in order.
    fn to_params(&self) -> Vec<Param>;
}

/// Object-safe [`ToParam`], for heterogeneous lists.
pub trait ToParamDyn {
    /// The value.
    fn to_param_dyn(&self) -> Param;
}

impl<T: ToParam + ?Sized> ToParamDyn for T {
    fn to_param_dyn(&self) -> Param {
        self.to_param()
    }
}

impl Params for &[&dyn ToParamDyn] {
    fn to_params(&self) -> Vec<Param> {
        self.iter().map(|p| p.to_param_dyn()).collect()
    }
}

impl<T: ToParam, const N: usize> Params for [T; N] {
    fn to_params(&self) -> Vec<Param> {
        self.iter().map(ToParam::to_param).collect()
    }
}

impl Params for () {
    fn to_params(&self) -> Vec<Param> {
        Vec::new()
    }
}

/// `params![a, b, c]`: a heterogeneous parameter list.
#[macro_export]
#[doc(hidden)]
macro_rules! db_params {
    () => { &[] as &[&dyn $crate::db::ToParamDyn] };
    ($($p:expr),+ $(,)?) => { &[$(&$p as &dyn $crate::db::ToParamDyn),+] as &[&dyn $crate::db::ToParamDyn] };
}
pub use crate::db_params as params;

fn to_sqlite(p: &Param) -> rusqlite::types::Value {
    use rusqlite::types::Value as V;
    match p {
        Param::Null(_) => V::Null,
        Param::Int(n) => V::Integer(*n),
        Param::Real(x) => V::Real(*x),
        Param::Text(s) => V::Text(s.clone()),
        Param::Blob(b) => V::Blob(b.clone()),
    }
}

fn to_pg(p: &Param) -> rustflow_pg::Value {
    use rustflow_pg::{Value as V, oid};
    match p {
        Param::Null(Kind::Int) => V::Null(oid::INT8),
        Param::Null(Kind::Real) => V::Null(oid::FLOAT8),
        Param::Null(Kind::Text) => V::Null(oid::TEXT),
        Param::Null(Kind::Blob) => V::Null(oid::BYTEA),
        Param::Int(n) => V::Int(*n),
        Param::Real(x) => V::Float(*x),
        Param::Text(s) => V::Text(s.clone()),
        Param::Blob(b) => V::Bytes(b.clone()),
    }
}

/// Rewrite SQLite-flavored SQL for PostgreSQL.
pub(crate) fn pg_sql(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len() + 8);
    let mut chars = sql.chars().peekable();
    let mut in_str = false;
    while let Some(c) = chars.next() {
        if c == '\'' {
            in_str = !in_str;
            out.push(c);
        } else if c == '?' && !in_str && chars.peek().is_some_and(char::is_ascii_digit) {
            out.push('$');
        } else {
            out.push(c);
        }
    }
    out.replace("instr(", "strpos(")
        .replace("char(10)", "chr(10)")
}

/// A column position (only numbers: the store reads columns by place).
pub trait ColIndex {
    /// The zero-based position.
    fn index(self) -> usize;
}

impl ColIndex for usize {
    fn index(self) -> usize {
        self
    }
}

/// A result row.
pub struct Row<'a>(RowRef<'a>);

enum RowRef<'a> {
    Sqlite(&'a rusqlite::Row<'a>),
    Pg(&'a rustflow_pg::Row),
}

impl Row<'_> {
    /// Column `idx` as `T`.
    pub fn get<I: ColIndex, T: FromCol>(&self, idx: I) -> Result<T> {
        let idx = idx.index();
        match &self.0 {
            RowRef::Sqlite(r) => T::from_sqlite(r, idx),
            RowRef::Pg(r) => T::from_pg(r, idx),
        }
    }
}

/// A Rust type a column can be read as.
pub trait FromCol: Sized {
    /// From a SQLite row.
    fn from_sqlite(r: &rusqlite::Row<'_>, idx: usize) -> Result<Self>;
    /// From a PostgreSQL row.
    fn from_pg(r: &rustflow_pg::Row, idx: usize) -> Result<Self>;
}

fn pg_text(r: &rustflow_pg::Row, idx: usize) -> Result<Option<&str>> {
    Ok(r.text(idx)?)
}

fn not_null<T>(v: Option<T>, idx: usize) -> Result<T> {
    v.ok_or_else(|| DbError::Conversion(format!("column {idx} is NULL")))
}

macro_rules! int_col {
    ($($t:ty),*) => {$(
        impl FromCol for $t {
            fn from_sqlite(r: &rusqlite::Row<'_>, idx: usize) -> Result<Self> {
                let v: i64 = r.get(idx)?;
                <$t>::try_from(v).map_err(|_| {
                    DbError::Conversion(format!("column {idx}: {v} is out of range"))
                })
            }
            fn from_pg(r: &rustflow_pg::Row, idx: usize) -> Result<Self> {
                let t = not_null(pg_text(r, idx)?, idx)?;
                match t {
                    "t" => <$t>::try_from(1u8).map_err(|_| DbError::Conversion(t.to_owned())),
                    "f" => <$t>::try_from(0u8).map_err(|_| DbError::Conversion(t.to_owned())),
                    _ => t.parse::<$t>().map_err(|_| {
                        DbError::Conversion(format!("column {idx}: `{t}` is not an integer"))
                    }),
                }
            }
        }
    )*};
}
int_col!(i64, i32, u32, u64, usize, u8);

impl FromCol for bool {
    fn from_sqlite(r: &rusqlite::Row<'_>, idx: usize) -> Result<Self> {
        Ok(r.get::<_, bool>(idx)?)
    }
    fn from_pg(r: &rustflow_pg::Row, idx: usize) -> Result<Self> {
        match not_null(pg_text(r, idx)?, idx)? {
            "t" | "true" | "1" => Ok(true),
            "f" | "false" | "0" => Ok(false),
            t => t
                .parse::<i64>()
                .map(|n| n != 0)
                .map_err(|_| DbError::Conversion(format!("column {idx}: `{t}` is not a boolean"))),
        }
    }
}

impl FromCol for f64 {
    fn from_sqlite(r: &rusqlite::Row<'_>, idx: usize) -> Result<Self> {
        Ok(r.get::<_, f64>(idx)?)
    }
    fn from_pg(r: &rustflow_pg::Row, idx: usize) -> Result<Self> {
        let t = not_null(pg_text(r, idx)?, idx)?;
        t.parse()
            .map_err(|_| DbError::Conversion(format!("column {idx}: `{t}` is not a number")))
    }
}

impl FromCol for String {
    fn from_sqlite(r: &rusqlite::Row<'_>, idx: usize) -> Result<Self> {
        Ok(r.get::<_, String>(idx)?)
    }
    fn from_pg(r: &rustflow_pg::Row, idx: usize) -> Result<Self> {
        Ok(not_null(pg_text(r, idx)?, idx)?.to_owned())
    }
}

impl FromCol for Vec<u8> {
    fn from_sqlite(r: &rusqlite::Row<'_>, idx: usize) -> Result<Self> {
        Ok(r.get::<_, Vec<u8>>(idx)?)
    }
    fn from_pg(r: &rustflow_pg::Row, idx: usize) -> Result<Self> {
        not_null(r.bytes(idx)?, idx)
    }
}

impl<T: FromCol> FromCol for Option<T> {
    fn from_sqlite(r: &rusqlite::Row<'_>, idx: usize) -> Result<Self> {
        match r.get_ref(idx)? {
            rusqlite::types::ValueRef::Null => Ok(None),
            _ => T::from_sqlite(r, idx).map(Some),
        }
    }
    fn from_pg(r: &rustflow_pg::Row, idx: usize) -> Result<Self> {
        match r.text(idx) {
            Ok(None) => Ok(None),
            _ => T::from_pg(r, idx).map(Some),
        }
    }
}

/// Which engine a connection talks to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Engine {
    /// SQLite.
    Sqlite,
    /// PostgreSQL.
    Postgres,
}

/// A connection to either engine.
pub struct Conn(ConnInner);

enum ConnInner {
    Sqlite(rusqlite::Connection),
    Pg(RefCell<rustflow_pg::Client>),
}

impl fmt::Debug for Conn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Conn({:?})", self.engine())
    }
}

/// How a transaction starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionBehavior {
    /// Reads, and writes that need no serialization.
    Deferred,
    /// Takes the write lock at once: one such transaction at a time.
    Immediate,
}

impl Conn {
    /// Wrap a SQLite connection.
    pub fn sqlite(c: rusqlite::Connection) -> Self {
        Self(ConnInner::Sqlite(c))
    }

    /// Wrap a PostgreSQL connection.
    pub fn postgres(c: rustflow_pg::Client) -> Self {
        Self(ConnInner::Pg(RefCell::new(c)))
    }

    /// The engine.
    pub fn engine(&self) -> Engine {
        match &self.0 {
            ConnInner::Sqlite(_) => Engine::Sqlite,
            ConnInner::Pg(_) => Engine::Postgres,
        }
    }

    /// The SQLite connection, for SQLite-only settings.
    pub fn as_sqlite(&self) -> Option<&rusqlite::Connection> {
        match &self.0 {
            ConnInner::Sqlite(c) => Some(c),
            ConnInner::Pg(_) => None,
        }
    }

    fn pg_run(&self, sql: &str, params: &[Param]) -> Result<rustflow_pg::Outcome> {
        let ConnInner::Pg(c) = &self.0 else {
            return Err(DbError::Conversion("not a PostgreSQL connection".into()));
        };
        let values: Vec<_> = params.iter().map(to_pg).collect();
        let mut client = c
            .try_borrow_mut()
            .map_err(|_| DbError::Conversion("connection is in use".into()))?;
        Ok(client.run(&pg_sql(sql), &values)?)
    }

    /// Run a statement; returns the number of rows changed.
    pub fn execute(&self, sql: &str, params: impl Params) -> Result<usize> {
        let p = params.to_params();
        match &self.0 {
            ConnInner::Sqlite(c) => {
                let vals: Vec<_> = p.iter().map(to_sqlite).collect();
                Ok(c.execute(sql, rusqlite::params_from_iter(vals))?)
            }
            ConnInner::Pg(_) => {
                Ok(usize::try_from(self.pg_run(sql, &p)?.affected).unwrap_or(usize::MAX))
            }
        }
    }

    /// Run one or more statements without parameters.
    pub fn execute_batch(&self, sql: &str) -> Result<()> {
        match &self.0 {
            ConnInner::Sqlite(c) => Ok(c.execute_batch(sql)?),
            ConnInner::Pg(c) => {
                let mut client = c
                    .try_borrow_mut()
                    .map_err(|_| DbError::Conversion("connection is in use".into()))?;
                Ok(client.batch(&pg_sql(sql))?)
            }
        }
    }

    /// Run a query expected to return a row; map the first one.
    pub fn query_row<T, F>(&self, sql: &str, params: impl Params, f: F) -> Result<T>
    where
        F: FnOnce(&Row<'_>) -> Result<T>,
    {
        let p = params.to_params();
        match &self.0 {
            ConnInner::Sqlite(c) => {
                let vals: Vec<_> = p.iter().map(to_sqlite).collect();
                let mut stmt = c.prepare(sql)?;
                let mut rows = stmt.query(rusqlite::params_from_iter(vals))?;
                match rows.next()? {
                    Some(r) => f(&Row(RowRef::Sqlite(r))),
                    None => Err(DbError::NoRows),
                }
            }
            ConnInner::Pg(_) => {
                let out = self.pg_run(sql, &p)?;
                match out.rows.first() {
                    Some(r) => f(&Row(RowRef::Pg(r))),
                    None => Err(DbError::NoRows),
                }
            }
        }
    }

    /// Prepare a statement (the SQL is kept and run on each call).
    pub fn prepare(&self, sql: &str) -> Result<Statement<'_>> {
        Ok(Statement {
            conn: self,
            sql: sql.to_owned(),
        })
    }

    /// Start a transaction. It rolls back when dropped without
    /// [`Transaction::commit`]. On PostgreSQL an immediate transaction
    /// takes a lock that one transaction at a time can hold, as SQLite's
    /// write lock does.
    pub fn transaction_with_behavior(
        &mut self,
        behavior: TransactionBehavior,
    ) -> Result<Transaction<'_>> {
        match (&self.0, behavior) {
            (ConnInner::Sqlite(_), TransactionBehavior::Immediate) => {
                self.execute_batch("BEGIN IMMEDIATE")?;
            }
            (ConnInner::Sqlite(_), TransactionBehavior::Deferred) => {
                self.execute_batch("BEGIN DEFERRED")?;
            }
            (ConnInner::Pg(_), b) => {
                self.execute_batch("BEGIN")?;
                if b == TransactionBehavior::Immediate {
                    let locked =
                        self.query_row("SELECT pg_advisory_xact_lock(?1)", [PG_WRITE_LOCK], |_| {
                            Ok(())
                        });
                    if let Err(e) = locked {
                        let _ = self.execute_batch("ROLLBACK");
                        return Err(e);
                    }
                }
            }
        }
        Ok(Transaction {
            conn: self,
            done: false,
        })
    }
}

/// A prepared statement.
pub struct Statement<'c> {
    conn: &'c Conn,
    sql: String,
}

impl Statement<'_> {
    /// Run the query and map every row.
    pub fn query_map<T, F>(
        &mut self,
        params: impl Params,
        mut f: F,
    ) -> Result<std::vec::IntoIter<Result<T>>>
    where
        F: FnMut(&Row<'_>) -> Result<T>,
    {
        let p = params.to_params();
        let mut out = Vec::new();
        match &self.conn.0 {
            ConnInner::Sqlite(c) => {
                let vals: Vec<_> = p.iter().map(to_sqlite).collect();
                let mut stmt = c.prepare(&self.sql)?;
                let mut rows = stmt.query(rusqlite::params_from_iter(vals))?;
                while let Some(r) = rows.next()? {
                    out.push(f(&Row(RowRef::Sqlite(r))));
                }
            }
            ConnInner::Pg(_) => {
                for r in &self.conn.pg_run(&self.sql, &p)?.rows {
                    out.push(f(&Row(RowRef::Pg(r))));
                }
            }
        }
        Ok(out.into_iter())
    }

    /// Run the statement; returns the number of rows changed.
    pub fn execute(&mut self, params: impl Params) -> Result<usize> {
        self.conn.execute(&self.sql, params)
    }

    /// Run the query and map its first row.
    pub fn query_row<T, F>(&mut self, params: impl Params, f: F) -> Result<T>
    where
        F: FnOnce(&Row<'_>) -> Result<T>,
    {
        self.conn.query_row(&self.sql, params, f)
    }
}

/// An open transaction; derefs to its connection.
pub struct Transaction<'c> {
    conn: &'c Conn,
    done: bool,
}

impl Transaction<'_> {
    /// Commit.
    pub fn commit(mut self) -> Result<()> {
        self.done = true;
        self.conn.execute_batch("COMMIT")
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if !self.done {
            let _ = self.conn.execute_batch("ROLLBACK");
        }
    }
}

impl std::ops::Deref for Transaction<'_> {
    type Target = Conn;
    fn deref(&self) -> &Conn {
        self.conn
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_is_translated_for_postgres() {
        assert_eq!(
            pg_sql("SELECT ?1, '?2', instr(char(10) || x, ?12) WHERE a = ?3"),
            "SELECT $1, '?2', strpos(chr(10) || x, $12) WHERE a = $3"
        );
    }
}
