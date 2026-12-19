//! RF-101: the PostgreSQL client against a real server. Runs only when
//! `RUSTFLOW_TEST_POSTGRES_URL` names one (CI starts a PostgreSQL service);
//! otherwise each test returns early. See specs/RF-101-postgres-store.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_pg::{Client, Config, Error, Value, oid};

fn client() -> Option<Client> {
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_URL").ok()?;
    Some(Client::connect(&Config::parse(&url).unwrap()).unwrap())
}

#[test]
fn connects_and_runs_statements_with_typed_parameters() {
    let Some(mut c) = client() else { return };
    assert_eq!(c.transaction_status(), b'I');
    let out = c
        .run(
            "SELECT $1::bigint + 1, $2 || '!', $3, $4 IS NULL, $5, length($6)",
            &[
                Value::Int(41),
                Value::Text("héllo".into()),
                Value::Bool(true),
                Value::Null(oid::TEXT),
                Value::Float(0.25),
                Value::Bytes(vec![0, 1, 2, 255]),
            ],
        )
        .unwrap();
    assert_eq!(out.rows.len(), 1);
    let r = &out.rows[0];
    assert_eq!(r.text(0).unwrap(), Some("42"));
    assert_eq!(r.text(1).unwrap(), Some("héllo!"));
    assert_eq!(r.text(2).unwrap(), Some("t"));
    assert_eq!(r.text(3).unwrap(), Some("t"));
    assert_eq!(r.text(4).unwrap(), Some("0.25"));
    assert_eq!(r.text(5).unwrap(), Some("4"));
}

#[test]
fn bytea_and_nulls_round_trip_and_counts_are_reported() {
    let Some(mut c) = client() else { return };
    let table = format!("rf101_t_{}", std::process::id());
    c.batch(&format!(
        "DROP TABLE IF EXISTS {table}; CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, b BYTEA, s TEXT)"
    ))
    .unwrap();
    let ins = c
        .run(
            &format!("INSERT INTO {table} (b, s) VALUES ($1, $2), ($3, $4) RETURNING id"),
            &[
                Value::Bytes(vec![0, 10, 200]),
                Value::Text("a".into()),
                Value::Null(oid::BYTEA),
                Value::Null(oid::TEXT),
            ],
        )
        .unwrap();
    assert_eq!(ins.affected, 2);
    assert_eq!(ins.rows.len(), 2);
    let rows = c
        .run(&format!("SELECT b, s FROM {table} ORDER BY id"), &[])
        .unwrap()
        .rows;
    assert_eq!(rows[0].bytes(0).unwrap(), Some(vec![0, 10, 200]));
    assert_eq!(rows[0].text(1).unwrap(), Some("a"));
    assert_eq!(rows[1].bytes(0).unwrap(), None);
    assert_eq!(rows[1].text(1).unwrap(), None);
    let upd = c.run(&format!("UPDATE {table} SET s = 'z'"), &[]).unwrap();
    assert_eq!(upd.affected, 2);
    c.batch(&format!("DROP TABLE {table}")).unwrap();
}

#[test]
fn errors_carry_sqlstate_and_the_connection_stays_usable() {
    let Some(mut c) = client() else { return };
    let e = c.run("SELECT * FROM no_such_table_rf101", &[]).unwrap_err();
    assert_eq!(e.code(), Some("42P01"), "{e}");
    assert!(!c.is_broken());
    // A failed statement inside a transaction leaves it failed until rollback.
    c.batch("BEGIN").unwrap();
    assert_eq!(c.transaction_status(), b'T');
    assert!(c.run("SELECT 1/0", &[]).is_err());
    assert_eq!(c.transaction_status(), b'E');
    c.batch("ROLLBACK").unwrap();
    assert_eq!(c.transaction_status(), b'I');
    assert_eq!(
        c.run("SELECT 1", &[]).unwrap().rows[0].text(0).unwrap(),
        Some("1")
    );
}

#[test]
fn a_wrong_password_is_an_authentication_error() {
    let Ok(url) = std::env::var("RUSTFLOW_TEST_POSTGRES_URL") else {
        return;
    };
    let mut cfg = Config::parse(&url).unwrap();
    cfg.password = Some("definitely-wrong".into());
    match Client::connect(&cfg) {
        Err(Error::Auth(_)) => {}
        other => panic!("expected an authentication error, got {other:?}"),
    }
}
