//! RF-105 part 1 end to end with the real binary: `rustflow token` creates
//! named API tokens, lists them without the value, and revokes them.
//! See specs/RF-105-auth-and-roles.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;
use std::process::{Command, Output};

use rustflow_storage::{Role, Store, hash_token};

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

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    fn state(&self) -> String {
        self.path("state").display().to_string()
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

fn rustflow(args: &[&str]) -> Output {
    Command::new(BIN)
        .args(args)
        .env_remove("RUSTFLOW_HOME")
        .env_remove("RUSTFLOW_API_TOKEN")
        .env_remove("RUSTFLOW_LOG_FORMAT")
        .env_remove("RUSTFLOW_DATABASE_URL")
        .output()
        .unwrap()
}

#[test]
fn token_commands_create_list_and_revoke() {
    let d = TempDir::new("rf105-cli");
    let state = d.state();
    let db = d.path("state/rustflow.db");

    // `token list` needs an existing store; it must not create one.
    let o = rustflow(&["token", "list", "--state-dir", &state]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    assert!(
        text(&o.stderr).contains("no RustFlow store"),
        "{}",
        text(&o.stderr)
    );
    assert!(!db.exists());

    // Creation prints the value once, on its own line, and stores only a hash.
    let o = rustflow(&[
        "token",
        "create",
        "deploy",
        "--role",
        "operator",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let out = text(&o.stdout);
    let lines: Vec<&str> = out.lines().filter(|l| !l.trim().is_empty()).collect();
    assert_eq!(lines.len(), 2, "{out}");
    assert_eq!(lines[0], "token deploy created (role operator)");
    let value = lines[1].trim().to_owned();
    assert_eq!(value.len(), 64, "{value}");
    assert!(
        value
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
        "{value}"
    );
    {
        let store = Store::open(&db).unwrap();
        let record = store.token_for_bearer(&value).unwrap().unwrap();
        assert_eq!(record.name, "deploy");
        assert_eq!(record.role, Role::Operator);
        assert_eq!(store.tokens().unwrap().len(), 1);
    }

    // Listing shows the record; the value and its hash never appear.
    let o = rustflow(&["token", "list", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let listed = text(&o.stdout);
    assert!(listed.contains("deploy role=operator created="), "{listed}");
    assert!(listed.contains("revoked=no"), "{listed}");
    assert!(!listed.contains(&value), "{listed}");
    assert!(!listed.contains(&hash_token(&value)), "{listed}");

    // A duplicate name is a failed operation, not a usage error.
    let o = rustflow(&[
        "token",
        "create",
        "deploy",
        "--role",
        "viewer",
        "--state-dir",
        &state,
    ]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    assert!(
        text(&o.stderr).contains("already exists"),
        "{}",
        text(&o.stderr)
    );

    // Bad CLI input is a usage error and stores nothing new.
    for args in [
        vec!["token"],
        vec!["token", "create", "other"],
        vec!["token", "create", "other", "--role", "root"],
        vec!["token", "create", "other", "--role", "viewer", "extra"],
        vec!["token", "revoke"],
        vec!["token", "list", "extra"],
    ] {
        let mut full = args.clone();
        full.extend(["--state-dir", &state]);
        let o = rustflow(&full);
        assert_eq!(o.status.code(), Some(2), "{args:?}: {}", text(&o.stderr));
    }
    {
        let store = Store::open(&db).unwrap();
        assert_eq!(store.tokens().unwrap().len(), 1);
        assert!(store.token("other").unwrap().is_none());
    }

    // Revocation stops the bearer value and keeps the first revocation time.
    let o = rustflow(&["token", "revoke", "deploy", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let revoked_out = text(&o.stdout);
    assert!(
        revoked_out.starts_with("token deploy revoked (revoked at "),
        "{revoked_out}"
    );
    let first_time = {
        let store = Store::open(&db).unwrap();
        assert!(store.token_for_bearer(&value).unwrap().is_none());
        let record = store.token("deploy").unwrap().unwrap();
        assert!(record.revoked_at.is_some());
        record.revoked_at.unwrap()
    };
    let o = rustflow(&["token", "list", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let listed = text(&o.stdout);
    assert!(listed.contains("revoked="), "{listed}");
    assert!(!listed.contains("revoked=no"), "{listed}");
    assert!(!listed.contains(&value), "{listed}");

    std::thread::sleep(std::time::Duration::from_millis(20));
    let o = rustflow(&["token", "revoke", "deploy", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    {
        let store = Store::open(&db).unwrap();
        let record = store.token("deploy").unwrap().unwrap();
        assert_eq!(record.revoked_at, Some(first_time));
    }

    let o = rustflow(&["token", "revoke", "missing", "--state-dir", &state]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    assert!(
        text(&o.stderr).contains("token missing not found"),
        "{}",
        text(&o.stderr)
    );
}

#[test]
fn every_role_can_be_created_and_is_listed_by_name() {
    let d = TempDir::new("rf105-cli-roles");
    let state = d.state();
    let mut values = Vec::new();
    for (name, role) in [
        ("a_viewer", "viewer"),
        ("b_operator", "operator"),
        ("c_admin", "admin"),
    ] {
        let o = rustflow(&[
            "token",
            "create",
            name,
            "--role",
            role,
            "--state-dir",
            &state,
        ]);
        assert!(o.status.success(), "{name}: {}", text(&o.stderr));
        let out = text(&o.stdout);
        let lines: Vec<&str> = out.lines().filter(|l| !l.trim().is_empty()).collect();
        assert_eq!(lines.len(), 2, "{out}");
        assert_eq!(
            lines[0],
            format!("token {name} created (role {role})"),
            "{out}"
        );
        values.push(lines[1].trim().to_owned());
    }
    assert_eq!(
        values
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        3,
        "each token gets its own value"
    );
    let store = Store::open(&d.path("state/rustflow.db")).unwrap();
    for (value, (name, role)) in values.iter().zip([
        ("a_viewer", Role::Viewer),
        ("b_operator", Role::Operator),
        ("c_admin", Role::Admin),
    ]) {
        let record = store.token_for_bearer(value).unwrap().unwrap();
        assert_eq!(record.name, name);
        assert_eq!(record.role, role);
    }

    let o = rustflow(&["token", "list", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let listed = text(&o.stdout);
    let order: Vec<&str> = listed
        .lines()
        .map(|l| l.split(' ').next().unwrap_or(""))
        .collect();
    assert_eq!(order, vec!["a_viewer", "b_operator", "c_admin"], "{listed}");
    for value in &values {
        assert!(!listed.contains(value), "{listed}");
    }
}
