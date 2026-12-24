//! RF-101: behavior specific to the PostgreSQL store: several stores on one
//! database, migrations started together, reconnecting after the server
//! ends a connection. See specs/RF-101-postgres-store.md.
//!
//! Runs only when `RUSTFLOW_TEST_POSTGRES_URL` names a database the test may
//! create schemas in. (The rest of the store's tests run on both engines
//! through `Store::open_for_tests`.)

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::{Arc, Barrier};
use std::thread;

use rustflow_core::UnixMillis;
use rustflow_storage::{CreatedRun, LATEST_SCHEMA_VERSION, NewRun, NewTask, Store, Trigger};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);

const SNAPSHOT: &str = "version: 1\nname: etl\ntasks:\n  a:\n    command: [\"true\"]\n";

/// The test server's address and a new, empty schema's store address
/// (tagged with `application_name = tag`).
fn fresh(tag: &str) -> Option<(String, String)> {
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_URL").ok()?;
    let n = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let schema = format!("rf_pg_{}_{n}", std::process::id());
    let mut c = rustflow_pg::Client::connect(&rustflow_pg::Config::parse(&url).unwrap()).unwrap();
    c.batch(&format!("CREATE SCHEMA {schema}")).unwrap();
    let sep = if url.contains('?') { '&' } else { '?' };
    let store = format!("{url}{sep}application_name={tag}&options=-c%20search_path%3D{schema}");
    Some((url, store))
}

fn new_run(key: &str) -> NewRun {
    NewRun {
        workflow: "etl".into(),
        snapshot: SNAPSHOT.into(),
        project: "default".into(),
        run_key: key.into(),
        trigger: Trigger::Manual,
        logical_start: None,
        logical_end: None,
        tasks: vec![NewTask {
            task_id: "a".into(),
            max_attempts: 1,
        }],
    }
}

fn created(c: CreatedRun) -> String {
    match c {
        CreatedRun::Created(id) => id,
        other => panic!("expected a new run, got {other:?}"),
    }
}

#[test]
fn stores_on_one_database_share_runs_and_keys() {
    let Some((_, db)) = fresh("rf101_share") else {
        return;
    };
    let mut a = Store::open_postgres(&db).unwrap();
    let mut b = Store::open_postgres(&db).unwrap();
    assert!(a.is_postgres());
    let id = created(a.create_run(&new_run("k1"), T0).unwrap());
    assert_eq!(b.run(&id).unwrap().unwrap().run_key, "k1");
    // The run key is unique across stores, as within one.
    assert_eq!(
        b.create_run(&new_run("k1"), T0).unwrap(),
        CreatedRun::Existing(id)
    );
}

#[test]
fn stores_opened_together_migrate_once() {
    let Some((_, db)) = fresh("rf101_migrate") else {
        return;
    };
    let gate = Arc::new(Barrier::new(4));
    let handles: Vec<_> = (0..4)
        .map(|_| {
            let (db, gate) = (db.clone(), Arc::clone(&gate));
            thread::spawn(move || {
                gate.wait();
                Store::open_postgres(&db).map(|s| s.schema_version().unwrap())
            })
        })
        .collect();
    for h in handles {
        assert_eq!(h.join().unwrap().unwrap(), LATEST_SCHEMA_VERSION);
    }
    let store = Store::open_postgres(&db).unwrap();
    let applied = store.applied_migrations().unwrap();
    assert_eq!(applied, (1..=LATEST_SCHEMA_VERSION).collect::<Vec<_>>());
}

#[test]
fn a_store_reconnects_after_the_server_ends_its_connection() {
    let Some((admin_url, db)) = fresh("rf101_reconnect") else {
        return;
    };
    let mut store = Store::open_postgres(&db).unwrap();
    let id = created(store.create_run(&new_run("k1"), T0).unwrap());

    let mut admin =
        rustflow_pg::Client::connect(&rustflow_pg::Config::parse(&admin_url).unwrap()).unwrap();
    let ended = admin
        .run(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
             WHERE application_name = 'rf101_reconnect'",
            &[],
        )
        .unwrap();
    assert_eq!(ended.rows.len(), 1, "one connection ended");

    // The first statement may fail with the broken connection; the next
    // one reconnects.
    let first = store.run(&id);
    let again = store.run(&id).unwrap().unwrap();
    assert_eq!(again.run_key, "k1");
    if let Err(e) = first {
        assert!(e.is_database_failure(), "{e}");
    }
    // Writes work on the new connection too.
    created(store.create_run(&new_run("k2"), T0).unwrap());
}
