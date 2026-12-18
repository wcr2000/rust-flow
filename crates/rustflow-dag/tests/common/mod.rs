//! Helpers for building document trees in tests without a YAML parser.
#![allow(dead_code, missing_docs)]

use rustflow_dag::Value;

pub fn s(v: &str) -> Value {
    Value::Str(v.to_owned())
}

pub fn i(v: i64) -> Value {
    Value::Int(v)
}

pub fn seq<const N: usize>(items: [Value; N]) -> Value {
    Value::Seq(items.into())
}

pub fn strs(items: &[&str]) -> Value {
    Value::Seq(items.iter().map(|v| s(v)).collect())
}

pub fn map<const N: usize>(entries: [(&str, Value); N]) -> Value {
    Value::Map(
        entries
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v))
            .collect(),
    )
}

/// A task with a command and dependencies.
pub fn task(cmd: &[&str], deps: &[&str]) -> Value {
    if deps.is_empty() {
        map([("command", strs(cmd))])
    } else {
        map([("command", strs(cmd)), ("depends_on", strs(deps))])
    }
}

/// A minimal valid pipeline wrapping the given `tasks` entries.
pub fn pipeline(tasks: Vec<(&str, Value)>) -> Value {
    map([
        ("version", i(1)),
        ("name", s("p")),
        (
            "tasks",
            Value::Map(tasks.into_iter().map(|(k, v)| (k.to_owned(), v)).collect()),
        ),
    ])
}

/// Mirror of `specs/fixtures/rf001/daily_etl.yaml` as a document tree.
pub fn daily_etl() -> Value {
    map([
        ("version", i(1)),
        ("name", s("daily_etl")),
        ("schedule", s("0 8 * * *")),
        ("timezone", s("Asia/Bangkok")),
        (
            "tasks",
            map([
                (
                    "extract",
                    map([
                        ("command", strs(&["python", "extract.py"])),
                        ("timeout_seconds", i(300)),
                        ("max_attempts", i(3)),
                        (
                            "env",
                            map([
                                ("LOG_LEVEL", s("info")),
                                ("DB_PASSWORD", map([("from_env", s("ETL_DB_PASSWORD"))])),
                            ]),
                        ),
                    ]),
                ),
                ("transform", task(&["python", "transform.py"], &["extract"])),
                ("load", task(&["python", "load.py"], &["transform"])),
            ]),
        ),
    ])
}
