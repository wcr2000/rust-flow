//! RF-132: `rustflow db status` and `rustflow db upgrade`. See
//! specs/RF-132-schema-upgrades.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;
use std::process::{Command, Output};

use rustflow_cli::{Command as Parsed, parse_invocation};
use rustflow_storage::LATEST_SCHEMA_VERSION;

const BIN: &str = env!("CARGO_BIN_EXE_rustflow");

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!("rustflow-{tag}-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn state(&self) -> String {
        self.0.join("state").display().to_string()
    }
    fn db(&self) -> PathBuf {
        self.0.join("state").join("rustflow.db")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn rustflow(args: &[&str]) -> Output {
    Command::new(BIN)
        .args(args)
        .env_remove("RUSTFLOW_HOME")
        .env_remove("RUSTFLOW_DATABASE_URL")
        .env_remove("RUSTFLOW_LOG_FORMAT")
        .output()
        .unwrap()
}

fn out(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).into_owned()
}

fn args(a: &[&str]) -> Vec<String> {
    a.iter().map(|s| (*s).to_owned()).collect()
}

#[test]
fn db_subcommands_parse() {
    assert_eq!(
        parse_invocation(&args(&["db", "status"])).unwrap().command,
        Parsed::Db {
            upgrade: false,
            state_dir: None
        }
    );
    assert_eq!(
        parse_invocation(&args(&["db", "upgrade", "--state-dir", "/x"]))
            .unwrap()
            .command,
        Parsed::Db {
            upgrade: true,
            state_dir: Some(PathBuf::from("/x"))
        }
    );
    assert!(parse_invocation(&args(&["db"])).is_err());
    assert!(parse_invocation(&args(&["db", "frob"])).is_err());
    assert!(parse_invocation(&args(&["db", "status", "upgrade"])).is_err());
}

#[test]
fn status_and_upgrade_of_a_new_store() {
    let d = TempDir::new("rf132-new");
    let o = rustflow(&["db", "status", "--state-dir", &d.state()]);
    assert!(o.status.success());
    assert!(out(&o).contains("(not created yet)"), "{}", out(&o));
    assert!(!d.db().exists(), "status creates nothing");

    let o = rustflow(&["db", "upgrade", "--state-dir", &d.state()]);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    assert!(
        out(&o).contains(&format!(
            "schema: now at version {LATEST_SCHEMA_VERSION} (was empty)"
        )),
        "{}",
        out(&o)
    );
    let files = |d: &TempDir| {
        let mut names: Vec<String> = std::fs::read_dir(d.0.join("state"))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    };
    let before = (files(&d), std::fs::read(d.db()).unwrap());
    let o = rustflow(&["db", "status", "--state-dir", &d.state()]);
    let s = out(&o);
    assert!(
        s.contains(&format!(
            "schema: version {LATEST_SCHEMA_VERSION} (up to date)"
        )),
        "{s}"
    );
    assert_eq!(
        (files(&d), std::fs::read(d.db()).unwrap()),
        before,
        "status changed or created nothing"
    );
    assert!(s.contains("scheduler: no serve holds the lease"), "{s}");
    let o = rustflow(&["db", "upgrade", "--state-dir", &d.state()]);
    assert!(
        out(&o).contains("schema: already at version"),
        "{}",
        out(&o)
    );
}

#[test]
fn an_older_store_is_reported_without_change_then_upgraded() {
    let d = TempDir::new("rf132-old");
    assert!(
        rustflow(&["db", "upgrade", "--state-dir", &d.state()])
            .status
            .success()
    );
    let older = LATEST_SCHEMA_VERSION - 1;
    {
        // Undo the newest migration (RF-105 part 6 token rename, ADR-031):
        // rebuild token_audit without the `renamed` action and drop its
        // version row.
        let c = rusqlite::Connection::open(d.db()).unwrap();
        c.execute_batch(&format!(
            "CREATE TABLE token_audit_old (
                 id         INTEGER PRIMARY KEY AUTOINCREMENT,
                 name       TEXT NOT NULL,
                 action     TEXT NOT NULL CHECK (action IN ('created', 'revoked', 'rotated', 'role_changed')),
                 at         INTEGER NOT NULL,
                 actor      TEXT NOT NULL,
                 role       TEXT NOT NULL CHECK (role IN ('admin', 'operator', 'viewer')),
                 expires_at INTEGER
             );
             INSERT INTO token_audit_old (id, name, action, at, actor, role, expires_at)
                 SELECT id, name, action, at, actor, role, expires_at FROM token_audit;
             DROP TABLE token_audit;
             ALTER TABLE token_audit_old RENAME TO token_audit;
             CREATE INDEX token_audit_by_name ON token_audit (name, id);
             DELETE FROM schema_migrations WHERE version > {older};"
        ))
        .unwrap();
    }
    let o = rustflow(&["db", "status", "--state-dir", &d.state()]);
    assert!(o.status.success());
    assert!(
        out(&o).contains(&format!(
            "schema: version {older}, this build uses {LATEST_SCHEMA_VERSION}"
        )),
        "{}",
        out(&o)
    );
    let c = rusqlite::Connection::open(d.db()).unwrap();
    let v: i64 = c
        .query_row("SELECT MAX(version) FROM schema_migrations", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(v, i64::from(older), "status did not upgrade");
    drop(c);

    let o = rustflow(&["db", "upgrade", "--state-dir", &d.state()]);
    assert!(
        out(&o).contains(&format!(
            "schema: now at version {LATEST_SCHEMA_VERSION} (was {older})"
        )),
        "{}",
        out(&o)
    );
}

#[test]
fn a_newer_store_is_refused_and_left_alone() {
    let d = TempDir::new("rf132-new-schema");
    assert!(
        rustflow(&["db", "upgrade", "--state-dir", &d.state()])
            .status
            .success()
    );
    let newer = i64::from(LATEST_SCHEMA_VERSION) + 1;
    {
        let c = rusqlite::Connection::open(d.db()).unwrap();
        c.execute(
            "INSERT INTO schema_migrations (version, name, applied_at) VALUES (?1, 'future', 0)",
            [newer],
        )
        .unwrap();
    }
    let o = rustflow(&["db", "status", "--state-dir", &d.state()]);
    assert_eq!(o.status.code(), Some(1));
    assert!(out(&o).contains("newer than this build"), "{}", out(&o));
    let o = rustflow(&["db", "upgrade", "--state-dir", &d.state()]);
    assert_eq!(o.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&o.stderr).contains("upgrade RustFlow"));
    let c = rusqlite::Connection::open(d.db()).unwrap();
    let v: i64 = c
        .query_row("SELECT MAX(version) FROM schema_migrations", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(v, newer, "left alone");
}

#[test]
fn an_empty_file_is_not_a_store_yet() {
    let d = TempDir::new("rf132-empty");
    std::fs::create_dir_all(d.0.join("state")).unwrap();
    std::fs::write(d.db(), b"").unwrap();
    let o = rustflow(&["db", "status", "--state-dir", &d.state()]);
    assert!(o.status.success());
    assert!(out(&o).contains("(not created yet)"), "{}", out(&o));
}

#[test]
fn status_shows_the_scheduler_leader() {
    let d = TempDir::new("rf132-lease");
    assert!(
        rustflow(&["db", "upgrade", "--state-dir", &d.state()])
            .status
            .success()
    );
    {
        let mut s = rustflow_storage::Store::open(d.db()).unwrap();
        let ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis();
        let now = rustflow_core::UnixMillis(i64::try_from(ms).unwrap());
        let until = rustflow_core::UnixMillis(now.0 + 60_000);
        assert!(
            s.claim_leadership("scheduler", "serve-x-1-abc", now, until)
                .unwrap()
        );
    }
    let o = rustflow(&["db", "status", "--state-dir", &d.state()]);
    assert!(
        out(&o).contains("scheduler: serve-x-1-abc leads"),
        "{}",
        out(&o)
    );
}
