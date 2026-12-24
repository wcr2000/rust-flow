//! RF-007: captured output stored per attempt (migration 3).
//! See specs/RF-007-cli-and-api.md, section Logs.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;

use rustflow_core::TaskState;
use rustflow_core::UnixMillis;
use rustflow_storage::{
    LATEST_SCHEMA_VERSION, LOG_CHUNK_BYTES, LogStream, NewRun, NewTask, Store, StoreError,
    TaskTransition, Trigger,
};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!("rustflow-{tag}-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }
    fn db(&self) -> PathBuf {
        self.0.join("rustflow.db")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A run with one task, claimed once; returns the attempt ID.
fn attempt(store: &mut Store) -> i64 {
    let run = NewRun {
        workflow: "etl".into(),
        snapshot: "version: 1\nname: etl\ntasks:\n  a:\n    command: [\"true\"]\n".into(),
        project: "default".into(),
        run_key: format!("manual:{}", rustflow_core::random_hex(4)),
        trigger: Trigger::Manual,
        logical_start: None,
        logical_end: None,
        tasks: vec![NewTask {
            task_id: "a".into(),
            max_attempts: 1,
        }],
    };
    let run_id = store.create_run(&run, T0).unwrap().run_id().to_owned();
    store
        .transition_task(
            &TaskTransition {
                run_id: &run_id,
                task_id: "a",
                from: TaskState::Pending,
                to: TaskState::Ready,
                eligible_at: None,
                reason: "test",
            },
            T0,
        )
        .unwrap();
    store
        .claim(&run_id, "a", "w1", UnixMillis(T0.0 + 30_000), T0)
        .unwrap()
        .attempt_id
}

#[test]
fn chunks_keep_capture_order_and_streams() {
    let mut store = Store::open_for_tests().unwrap();
    let id = attempt(&mut store);
    store
        .append_log(id, LogStream::Stdout, b"hello\n", T0)
        .unwrap();
    store
        .append_log(id, LogStream::Stderr, b"warn\n", UnixMillis(T0.0 + 1))
        .unwrap();
    store
        .append_log(
            id,
            LogStream::System,
            b"output truncated",
            UnixMillis(T0.0 + 2),
        )
        .unwrap();
    let chunks = store.logs(id, None, 100).unwrap();
    let got: Vec<(u32, LogStream, &[u8], i64)> = chunks
        .iter()
        .map(|c| (c.seq, c.stream, c.data.as_slice(), c.at.0 - T0.0))
        .collect();
    assert_eq!(
        got,
        vec![
            (0, LogStream::Stdout, &b"hello\n"[..], 0),
            (1, LogStream::Stderr, &b"warn\n"[..], 1),
            (2, LogStream::System, &b"output truncated"[..], 2),
        ]
    );
    assert!(chunks.iter().all(|c| c.attempt_id == id));
}

#[test]
fn sequence_numbers_are_per_attempt() {
    let mut store = Store::open_for_tests().unwrap();
    let a = attempt(&mut store);
    let b = attempt(&mut store);
    store.append_log(a, LogStream::Stdout, b"a0", T0).unwrap();
    store.append_log(b, LogStream::Stdout, b"b0", T0).unwrap();
    store.append_log(a, LogStream::Stdout, b"a1", T0).unwrap();
    let seqs = |id| -> Vec<u32> {
        store
            .logs(id, None, 10)
            .unwrap()
            .iter()
            .map(|c| c.seq)
            .collect()
    };
    assert_eq!(seqs(a), vec![0, 1]);
    assert_eq!(seqs(b), vec![0]);
}

#[test]
fn paging_with_after_and_limit() {
    let mut store = Store::open_for_tests().unwrap();
    let id = attempt(&mut store);
    for i in 0..10u8 {
        store
            .append_log(id, LogStream::Stdout, &[b'0' + i], T0)
            .unwrap();
    }
    let page = |after, limit| -> Vec<u32> {
        store
            .logs(id, after, limit)
            .unwrap()
            .iter()
            .map(|c| c.seq)
            .collect()
    };
    assert_eq!(page(None, 3), vec![0, 1, 2]);
    assert_eq!(page(Some(2), 3), vec![3, 4, 5]);
    assert_eq!(page(Some(8), 3), vec![9]);
    assert_eq!(page(Some(9), 3), Vec::<u32>::new());
    assert_eq!(page(None, 0), Vec::<u32>::new());
}

#[test]
fn long_writes_are_split_and_empty_writes_store_nothing() {
    let mut store = Store::open_for_tests().unwrap();
    let id = attempt(&mut store);
    let big: Vec<u8> = (0..(LOG_CHUNK_BYTES * 2 + 5))
        .map(|i| (i % 251) as u8)
        .collect();
    store.append_log(id, LogStream::Stdout, &big, T0).unwrap();
    store.append_log(id, LogStream::Stdout, b"", T0).unwrap();
    let chunks = store.logs(id, None, 100).unwrap();
    let sizes: Vec<usize> = chunks.iter().map(|c| c.data.len()).collect();
    assert_eq!(sizes, vec![LOG_CHUNK_BYTES, LOG_CHUNK_BYTES, 5]);
    let joined: Vec<u8> = chunks.into_iter().flat_map(|c| c.data).collect();
    assert_eq!(joined, big);
}

#[test]
fn unknown_attempt_is_not_found() {
    let mut store = Store::open_for_tests().unwrap();
    match store.append_log(424_242, LogStream::Stdout, b"x", T0) {
        Err(StoreError::NotFound(_)) => {}
        other => panic!("expected NotFound, got {other:?}"),
    }
    assert!(store.logs(424_242, None, 10).unwrap().is_empty());
}

#[test]
fn stream_names_round_trip() {
    for s in [LogStream::Stdout, LogStream::Stderr, LogStream::System] {
        assert_eq!(LogStream::parse(s.as_str()), Some(s));
    }
    assert_eq!(LogStream::parse("bogus"), None);
}

#[test]
fn migration_3_adds_log_storage_to_an_existing_database() {
    let dir = TempDir::new("rf007-migrate");
    let id = {
        let mut store = Store::open(dir.db()).unwrap();
        attempt(&mut store)
    };
    {
        let conn = rusqlite::Connection::open(dir.db()).unwrap();
        conn.execute_batch(
            "DROP INDEX attempt_by_end; DROP INDEX task_instance_by_state_time; DROP TABLE leader; DROP TABLE dataset_consumer; DROP TABLE dataset_event; DROP TABLE run_dataset_event; DROP TABLE task_output; DROP TABLE log_chunk;
             DROP TABLE token_audit; DROP TABLE worker; DROP TABLE variable_audit; DROP TABLE variable; DROP TABLE api_token;
             ALTER TABLE workflow_version DROP COLUMN project;
             DELETE FROM schema_migrations WHERE version >= 3;",
        )
        .unwrap();
    }
    let mut store = Store::open(dir.db()).unwrap();
    // Later migrations (4: RF-112 table rebuild) are applied again after 3.
    assert_eq!(
        store.applied_migrations().unwrap(),
        (1..=LATEST_SCHEMA_VERSION).collect::<Vec<_>>()
    );
    store
        .append_log(id, LogStream::Stdout, b"after upgrade", T0)
        .unwrap();
    assert_eq!(store.logs(id, None, 10).unwrap().len(), 1);
}

#[test]
fn the_log_table_rejects_inconsistent_rows() {
    let dir = TempDir::new("rf007-checks");
    let id = {
        let mut store = Store::open(dir.db()).unwrap();
        let id = attempt(&mut store);
        store.append_log(id, LogStream::Stdout, b"x", T0).unwrap();
        id
    };
    let conn = rusqlite::Connection::open(dir.db()).unwrap();
    conn.pragma_update(None, "foreign_keys", "ON").unwrap();
    for sql in [
        format!("INSERT INTO log_chunk VALUES ({id}, 1, 'bogus', 0, x'00')"),
        format!("INSERT INTO log_chunk VALUES ({id}, -1, 'stdout', 0, x'00')"),
        format!("INSERT INTO log_chunk VALUES ({id}, 2, 'stdout', 0, x'')"),
        format!("INSERT INTO log_chunk VALUES ({id}, 0, 'stdout', 0, x'00')"),
        "INSERT INTO log_chunk VALUES (999999, 0, 'stdout', 0, x'00')".to_owned(),
    ] {
        assert!(conn.execute(&sql, []).is_err(), "accepted: {sql}");
    }
}
