//! RF-105 part 1 end to end with the real binary: `rustflow token` creates
//! named API tokens, lists them without the value, and revokes them.
//! See specs/RF-105-auth-and-roles.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;
use std::process::{Command, Output};

use rustflow_core::UnixMillis;
use rustflow_storage::{Role, Scope, Store, hash_token};

const BIN: &str = env!("CARGO_BIN_EXE_rustflow");

/// A time after every expiry these tests set (2100-01-01T00:00:00Z).
const AFTER_ALL: UnixMillis = UnixMillis(4_102_444_800_000);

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
        let record = store.token_for_bearer(&value, AFTER_ALL).unwrap().unwrap();
        assert_eq!(record.name, "deploy");
        assert_eq!(record.role, Role::Operator);
        assert_eq!(store.tokens().unwrap().len(), 1);
    }

    // Listing shows the record; the value and its hash never appear.
    let o = rustflow(&["token", "list", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let listed = text(&o.stdout);
    assert!(listed.contains("deploy role=operator created="), "{listed}");
    assert!(listed.contains("expires=no"), "{listed}");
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
        assert!(store.token_for_bearer(&value, AFTER_ALL).unwrap().is_none());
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
    let store = Store::open(d.path("state/rustflow.db")).unwrap();
    for (value, (name, role)) in values.iter().zip([
        ("a_viewer", Role::Viewer),
        ("b_operator", Role::Operator),
        ("c_admin", Role::Admin),
    ]) {
        let record = store.token_for_bearer(value, AFTER_ALL).unwrap().unwrap();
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

#[test]
fn token_create_with_an_expiry_reports_and_enforces_it() {
    let d = TempDir::new("rf105-cli-expiry");
    let state = d.state();
    let db = d.path("state/rustflow.db");

    // 2030-01-01T00:00:00Z in Unix milliseconds.
    let expires = UnixMillis(1_893_456_000_000);
    let o = rustflow(&[
        "token",
        "create",
        "ci",
        "--role",
        "operator",
        "--expires-at",
        "2030-01-01T00:00:00Z",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let out = text(&o.stdout);
    let lines: Vec<&str> = out.lines().filter(|l| !l.trim().is_empty()).collect();
    assert_eq!(lines.len(), 2, "{out}");
    assert_eq!(
        lines[0],
        "token ci created (role operator, expires 2030-01-01T00:00:00.000Z)"
    );
    let value = lines[1].trim().to_owned();
    assert_eq!(value.len(), 64, "{value}");

    // The store keeps the expiry and the bearer stops working at it.
    {
        let store = Store::open(&db).unwrap();
        let record = store.token("ci").unwrap().unwrap();
        assert_eq!(record.expires_at, Some(expires));
        assert_eq!(
            record.expires_at.unwrap().to_rfc3339(),
            "2030-01-01T00:00:00.000Z"
        );
        assert!(
            store
                .token_for_bearer(&value, UnixMillis(expires.0 - 1))
                .unwrap()
                .is_some()
        );
        assert!(store.token_for_bearer(&value, expires).unwrap().is_none());
    }

    let o = rustflow(&["token", "list", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let listed = text(&o.stdout);
    assert!(listed.contains("ci role=operator created="), "{listed}");
    assert!(
        listed.contains("expires=2030-01-01T00:00:00.000Z"),
        "{listed}"
    );
    assert!(listed.contains("revoked=no"), "{listed}");
    assert!(!listed.contains(&value), "{listed}");

    // An offset is accepted and shown in UTC.
    let o = rustflow(&[
        "token",
        "create",
        "offset",
        "--role",
        "viewer",
        "--expires-at",
        "2030-01-01T07:00:00+07:00",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    assert!(
        text(&o.stdout)
            .starts_with("token offset created (role viewer, expires 2030-01-01T00:00:00.000Z)"),
        "{}",
        text(&o.stdout)
    );

    // A past expiry is a failed operation (exit 1), not a usage error.
    let o = rustflow(&[
        "token",
        "create",
        "past",
        "--role",
        "viewer",
        "--expires-at",
        "2020-01-01T00:00:00Z",
        "--state-dir",
        &state,
    ]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    assert!(
        text(&o.stderr).contains("must be in the future"),
        "{}",
        text(&o.stderr)
    );

    // A malformed --expires-at is a usage error (exit 2).
    for bad in ["2030-01-01", "2030-01-01T00:00:00", "tomorrow"] {
        let o = rustflow(&[
            "token",
            "create",
            "bad",
            "--role",
            "viewer",
            "--expires-at",
            bad,
            "--state-dir",
            &state,
        ]);
        assert_eq!(o.status.code(), Some(2), "{bad}: {}", text(&o.stderr));
    }
    {
        let store = Store::open(&db).unwrap();
        let names: Vec<String> = store
            .tokens()
            .unwrap()
            .into_iter()
            .map(|t| t.name)
            .collect();
        assert_eq!(names, vec!["ci".to_owned(), "offset".to_owned()]);
    }

    // An expired token can still be revoked, and the expiry stays listed.
    let o = rustflow(&["token", "revoke", "ci", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let o = rustflow(&["token", "list", "--state-dir", &state]);
    let listed = text(&o.stdout);
    assert!(
        listed.contains("expires=2030-01-01T00:00:00.000Z revoked=2"),
        "{listed}"
    );
}
#[test]
fn token_audit_shows_creations_and_revocations_without_values() {
    let d = TempDir::new("rf105-audit");
    let state = d.state();

    // `token audit` needs an existing store; it must not create one.
    let o = rustflow(&["token", "audit", "--state-dir", &state]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));

    let o = rustflow(&[
        "token",
        "create",
        "ci",
        "--role",
        "operator",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let created = text(&o.stdout);
    let value = created.lines().nth(1).unwrap().trim().to_owned();
    assert_eq!(value.len(), 64, "{created}");
    let o = rustflow(&[
        "token",
        "create",
        "viewer-one",
        "--role",
        "viewer",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));

    let o = rustflow(&["token", "audit", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let out = text(&o.stdout);
    let lines: Vec<&str> = out.lines().filter(|l| !l.trim().is_empty()).collect();
    assert_eq!(lines.len(), 2, "{out}");
    assert!(
        lines[0].contains(" created ci role=operator by=cli expires=no"),
        "{out}"
    );
    assert!(
        lines[1].contains(" created viewer-one role=viewer by=cli expires=no"),
        "{out}"
    );
    assert!(!out.contains(&value), "{out}");
    assert!(!out.contains(&hash_token(&value)), "{out}");

    // Revoking twice records one revocation; filter and limit work.
    for _ in 0..2 {
        let o = rustflow(&["token", "revoke", "ci", "--state-dir", &state]);
        assert!(o.status.success(), "{}", text(&o.stderr));
    }
    let o = rustflow(&["token", "audit", "ci", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let out = text(&o.stdout);
    let lines: Vec<&str> = out.lines().filter(|l| !l.trim().is_empty()).collect();
    assert_eq!(lines.len(), 2, "{out}");
    assert!(
        lines[1].contains(" revoked ci role=operator by=cli expires=no"),
        "{out}"
    );
    assert!(!out.contains("viewer-one"), "{out}");

    let o = rustflow(&["token", "audit", "--limit", "1", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let out = text(&o.stdout);
    let lines: Vec<&str> = out.lines().filter(|l| !l.trim().is_empty()).collect();
    assert_eq!(lines.len(), 1, "{out}");
    assert!(lines[0].contains(" created ci "), "{out}");

    let o = rustflow(&["token", "audit", "nope", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    assert!(text(&o.stdout).trim().is_empty(), "{}", text(&o.stdout));

    // Bad input is a usage error (exit 2).
    for args in [
        vec!["token", "audit", "a", "b"],
        vec!["token", "audit", "--limit", "0"],
        vec!["token", "audit", "--limit", "1001"],
        vec!["token", "audit", "--limit", "x"],
        vec!["token", "list", "--limit", "5"],
    ] {
        let mut full = args.clone();
        full.extend(["--state-dir", &state]);
        let o = rustflow(&full);
        assert_eq!(o.status.code(), Some(2), "{args:?}: {}", text(&o.stderr));
    }
}

#[test]
fn token_rotate_prints_a_new_value_once_and_invalidates_the_old_one() {
    let d = TempDir::new("rf105-rotate");
    let state = d.state();
    let db = d.path("state/rustflow.db");
    // A time after 2030-01-01 and before 2031-06-01.
    const IN_2030: UnixMillis = UnixMillis(1_900_000_000_000);

    let o = rustflow(&[
        "token",
        "create",
        "ci",
        "--role",
        "operator",
        "--expires-at",
        "2030-01-01T00:00:00Z",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let first = text(&o.stdout).lines().nth(1).unwrap().trim().to_owned();
    let created_at = {
        let store = Store::open(&db).unwrap();
        store.token("ci").unwrap().unwrap().created_at
    };

    // Rotating without an expiry prints the new value once and the role it
    // keeps; the old expiry does not carry over.
    let o = rustflow(&["token", "rotate", "ci", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let out = text(&o.stdout);
    let lines: Vec<&str> = out.lines().filter(|l| !l.trim().is_empty()).collect();
    assert_eq!(lines.len(), 2, "{out}");
    assert_eq!(lines[0], "token ci rotated (role operator)");
    let second = lines[1].trim().to_owned();
    assert_eq!(second.len(), 64, "{out}");
    assert_ne!(second, first);
    assert!(!out.contains(&first), "{out}");

    // Rotating with an expiry shows it and keeps name, role and creation time.
    let o = rustflow(&[
        "token",
        "rotate",
        "ci",
        "--expires-at",
        "2031-06-01T00:00:00Z",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let out = text(&o.stdout);
    let lines: Vec<&str> = out.lines().filter(|l| !l.trim().is_empty()).collect();
    assert_eq!(
        lines[0], "token ci rotated (role operator, expires 2031-06-01T00:00:00.000Z)",
        "{out}"
    );
    let third = lines[1].trim().to_owned();
    assert_ne!(third, second);

    {
        let store = Store::open(&db).unwrap();
        let record = store.token("ci").unwrap().unwrap();
        assert_eq!(record.name, "ci");
        assert_eq!(record.role, Role::Operator);
        assert_eq!(record.created_at, created_at);
        assert_eq!(record.revoked_at, None);
        assert_eq!(
            record.expires_at,
            Some(UnixMillis(1_938_038_400_000)),
            "2031-06-01T00:00:00Z"
        );
        assert!(store.token_for_bearer(&first, IN_2030).unwrap().is_none());
        assert!(store.token_for_bearer(&second, IN_2030).unwrap().is_none());
        assert_eq!(
            store
                .token_for_bearer(&third, IN_2030)
                .unwrap()
                .unwrap()
                .role,
            Role::Operator
        );
        assert_eq!(store.tokens().unwrap().len(), 1);
        assert_eq!(
            store
                .token_for_bearer(&third, UnixMillis(1_938_038_400_000))
                .unwrap(),
            None
        );
    }

    // The list keeps the single record and never shows a value; the audit
    // trail records both rotations without any value.
    let o = rustflow(&["token", "list", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let listed = text(&o.stdout);
    assert!(listed.contains("ci role=operator created="), "{listed}");
    for value in [&first, &second, &third] {
        assert!(!listed.contains(value), "{listed}");
    }
    let o = rustflow(&["token", "audit", "ci", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let audited = text(&o.stdout);
    let lines: Vec<&str> = audited.lines().filter(|l| !l.trim().is_empty()).collect();
    assert_eq!(lines.len(), 3, "{audited}");
    assert!(
        lines[0].contains(" created ci role=operator by=cli "),
        "{audited}"
    );
    assert_eq!(
        lines[1]
            .matches(" rotated ci role=operator by=cli expires=no")
            .count(),
        1,
        "{audited}"
    );
    assert!(
        lines[2].contains(" rotated ci role=operator by=cli expires=2031-06-01T00:00:00.000Z"),
        "{audited}"
    );
    for value in [&first, &second, &third] {
        assert!(!audited.contains(value), "{audited}");
        assert!(!audited.contains(&hash_token(value)), "{audited}");
    }

    // Unknown names and a past expiry fail (exit 1) and change nothing.
    let o = rustflow(&["token", "rotate", "nope", "--state-dir", &state]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    assert!(text(&o.stderr).contains("not found"), "{}", text(&o.stderr));
    let o = rustflow(&[
        "token",
        "rotate",
        "ci",
        "--expires-at",
        "2020-01-01T00:00:00Z",
        "--state-dir",
        &state,
    ]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    assert!(
        text(&o.stderr).contains("must be in the future"),
        "{}",
        text(&o.stderr)
    );
    {
        let store = Store::open(&db).unwrap();
        assert_eq!(
            store
                .token_for_bearer(&third, IN_2030)
                .unwrap()
                .unwrap()
                .name,
            "ci",
            "a refused rotation leaves the last value in place"
        );
        assert_eq!(store.token_audit(Some("ci"), 10).unwrap().len(), 3);
    }

    // Revocation is terminal: rotating a revoked token fails (exit 1) and
    // records nothing beyond the revocation itself.
    let o = rustflow(&["token", "revoke", "ci", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let o = rustflow(&["token", "rotate", "ci", "--state-dir", &state]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    assert!(text(&o.stderr).contains("revoked"), "{}", text(&o.stderr));
    {
        let store = Store::open(&db).unwrap();
        assert!(store.token_for_bearer(&third, IN_2030).unwrap().is_none());
        assert_eq!(store.token_audit(Some("ci"), 10).unwrap().len(), 4);
    }

    // A missing name or a malformed expiry is a usage error (exit 2).
    for args in [
        vec!["token", "rotate"],
        vec!["token", "rotate", "ci", "--expires-at", "2030-01-01"],
        vec!["token", "rotate", "ci", "--expires-at", "tomorrow"],
        vec!["token", "list", "--expires-at", "2030-01-01T00:00:00Z"],
        vec![
            "token",
            "revoke",
            "ci",
            "--expires-at",
            "2030-01-01T00:00:00Z",
        ],
    ] {
        let mut full = args.clone();
        full.extend(["--state-dir", &state]);
        let o = rustflow(&full);
        assert_eq!(o.status.code(), Some(2), "{args:?}: {}", text(&o.stderr));
    }
}

#[test]
fn token_role_changes_a_role_in_place_and_records_it() {
    let d = TempDir::new("rf105-role");
    let state = d.state();
    let db = d.path("state/rustflow.db");
    // A time before the 2030-01-01 expiry the token is created with.
    const BEFORE_2030: UnixMillis = UnixMillis(1_800_000_000_000);

    let o = rustflow(&[
        "token",
        "create",
        "ci",
        "--role",
        "operator",
        "--expires-at",
        "2030-01-01T00:00:00Z",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let value = text(&o.stdout).lines().nth(1).unwrap().trim().to_owned();
    let created_at = {
        let store = Store::open(&db).unwrap();
        store.token("ci").unwrap().unwrap().created_at
    };

    // The role changes; the same value now carries the new role and the
    // record keeps its name, expiry and creation time.
    let o = rustflow(&[
        "token",
        "role",
        "ci",
        "--role",
        "admin",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    assert_eq!(text(&o.stdout).trim(), "token ci role set to admin");
    {
        let store = Store::open(&db).unwrap();
        let record = store.token("ci").unwrap().unwrap();
        assert_eq!(record.role, Role::Admin);
        assert_eq!(record.created_at, created_at);
        assert_eq!(
            record.expires_at,
            Some(UnixMillis(1_893_456_000_000)),
            "2030-01-01T00:00:00Z"
        );
        assert_eq!(record.revoked_at, None);
        let bearer = store
            .token_for_bearer(&value, BEFORE_2030)
            .unwrap()
            .unwrap();
        assert_eq!(bearer.role, Role::Admin);
    }

    // Setting the role it already has succeeds and records nothing.
    let o = rustflow(&[
        "token",
        "role",
        "ci",
        "--role",
        "admin",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    assert_eq!(text(&o.stdout).trim(), "token ci role set to admin");

    // The list shows the new role and never the value; the audit trail
    // records one role_changed row with the new role and the expiry kept.
    let o = rustflow(&["token", "list", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let listed = text(&o.stdout);
    assert!(listed.contains("ci role=admin created="), "{listed}");
    assert!(
        listed.contains("expires=2030-01-01T00:00:00.000Z"),
        "{listed}"
    );
    assert!(!listed.contains(&value), "{listed}");
    let o = rustflow(&["token", "audit", "ci", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let audited = text(&o.stdout);
    let lines: Vec<&str> = audited.lines().filter(|l| !l.trim().is_empty()).collect();
    assert_eq!(lines.len(), 2, "{audited}");
    assert!(
        lines[0].contains(" created ci role=operator by=cli "),
        "{audited}"
    );
    assert!(
        lines[1].contains(" role_changed ci role=admin by=cli expires=2030-01-01T00:00:00.000Z"),
        "{audited}"
    );
    assert!(!audited.contains(&value), "{audited}");
    assert!(!audited.contains(&hash_token(&value)), "{audited}");

    // Unknown names and a revoked token fail (exit 1) and change nothing.
    let o = rustflow(&[
        "token",
        "role",
        "nope",
        "--role",
        "admin",
        "--state-dir",
        &state,
    ]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    assert!(text(&o.stderr).contains("not found"), "{}", text(&o.stderr));
    let o = rustflow(&["token", "revoke", "ci", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let o = rustflow(&[
        "token",
        "role",
        "ci",
        "--role",
        "viewer",
        "--state-dir",
        &state,
    ]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    assert!(text(&o.stderr).contains("revoked"), "{}", text(&o.stderr));
    {
        let store = Store::open(&db).unwrap();
        assert_eq!(store.token("ci").unwrap().unwrap().role, Role::Admin);
        assert_eq!(store.token_audit(Some("ci"), 10).unwrap().len(), 3);
    }

    // A missing name, a missing or unknown role and extra arguments are
    // usage errors (exit 2).
    for args in [
        vec!["token", "role"],
        vec!["token", "role", "ci"],
        vec!["token", "role", "ci", "--role", "root"],
        vec!["token", "role", "ci", "--role"],
        vec!["token", "role", "ci", "--role", "admin", "extra"],
        vec![
            "token",
            "role",
            "ci",
            "--role",
            "admin",
            "--expires-at",
            "2030-01-01T00:00:00Z",
        ],
    ] {
        let mut full = args.clone();
        full.extend(["--state-dir", &state]);
        let o = rustflow(&full);
        assert_eq!(o.status.code(), Some(2), "{args:?}: {}", text(&o.stderr));
    }
}

#[test]
fn token_rename_changes_the_name_and_keeps_the_value() {
    let d = TempDir::new("rf105-rename");
    let state = d.state();
    let db = d.path("state/rustflow.db");
    // A time before the 2030-01-01 expiry the token is created with.
    const BEFORE_2030: UnixMillis = UnixMillis(1_800_000_000_000);

    let o = rustflow(&[
        "token",
        "create",
        "ci",
        "--role",
        "operator",
        "--expires-at",
        "2030-01-01T00:00:00Z",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let value = text(&o.stdout).lines().nth(1).unwrap().trim().to_owned();
    let created_at = {
        let store = Store::open(&db).unwrap();
        store.token("ci").unwrap().unwrap().created_at
    };

    // The name changes; the value, role, expiry and creation time stay.
    let o = rustflow(&["token", "rename", "ci", "ci-deploy", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    assert_eq!(text(&o.stdout).trim(), "token ci renamed to ci-deploy");
    {
        let store = Store::open(&db).unwrap();
        assert!(store.token("ci").unwrap().is_none());
        let record = store.token("ci-deploy").unwrap().unwrap();
        assert_eq!(record.role, Role::Operator);
        assert_eq!(record.created_at, created_at);
        assert_eq!(
            record.expires_at,
            Some(UnixMillis(1_893_456_000_000)),
            "2030-01-01T00:00:00Z"
        );
        assert_eq!(record.revoked_at, None);
        let bearer = store
            .token_for_bearer(&value, BEFORE_2030)
            .unwrap()
            .unwrap();
        assert_eq!(bearer.name, "ci-deploy");
    }

    // The list shows only the new name; the audit trail keeps the created row
    // under the old name and records the rename under the new one.
    let o = rustflow(&["token", "list", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let listed = text(&o.stdout);
    assert!(
        listed.contains("ci-deploy role=operator created="),
        "{listed}"
    );
    assert!(!listed.contains("ci role="), "{listed}");
    assert!(!listed.contains(&value), "{listed}");
    let o = rustflow(&["token", "audit", "ci-deploy", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let audited = text(&o.stdout);
    let lines: Vec<&str> = audited.lines().filter(|l| !l.trim().is_empty()).collect();
    assert_eq!(lines.len(), 1, "{audited}");
    assert!(
        lines[0]
            .contains(" renamed ci-deploy role=operator by=cli expires=2030-01-01T00:00:00.000Z"),
        "{audited}"
    );
    assert!(!audited.contains(&value), "{audited}");

    // Renaming to the same name succeeds, prints an unchanged line and writes
    // nothing.
    let o = rustflow(&[
        "token",
        "rename",
        "ci-deploy",
        "ci-deploy",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    assert_eq!(text(&o.stdout).trim(), "token ci-deploy unchanged");

    // Unknown, taken, invalid and revoked names fail (exit 1) and change
    // nothing.
    let o = rustflow(&["token", "rename", "missing", "x", "--state-dir", &state]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    assert!(text(&o.stderr).contains("not found"), "{}", text(&o.stderr));
    let o = rustflow(&[
        "token",
        "create",
        "other",
        "--role",
        "viewer",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let o = rustflow(&[
        "token",
        "rename",
        "ci-deploy",
        "other",
        "--state-dir",
        &state,
    ]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    assert!(
        text(&o.stderr).contains("already exists"),
        "{}",
        text(&o.stderr)
    );
    let o = rustflow(&[
        "token",
        "rename",
        "ci-deploy",
        "bad name",
        "--state-dir",
        &state,
    ]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    let o = rustflow(&["token", "revoke", "other", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let o = rustflow(&["token", "rename", "other", "x", "--state-dir", &state]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    assert!(text(&o.stderr).contains("revoked"), "{}", text(&o.stderr));
    {
        let store = Store::open(&db).unwrap();
        assert_eq!(
            store.token("ci-deploy").unwrap().unwrap().role,
            Role::Operator
        );
        assert!(store.token("ci").unwrap().is_none());
        assert!(store.token("x").unwrap().is_none());
        assert!(store.token("other").unwrap().unwrap().revoked_at.is_some());
        assert_eq!(store.token_audit(Some("ci-deploy"), 10).unwrap().len(), 1);
    }

    // Missing or extra names and options not meant for rename are usage
    // errors (exit 2).
    for args in [
        vec!["token", "rename"],
        vec!["token", "rename", "ci-deploy"],
        vec!["token", "rename", "ci-deploy", "x", "extra"],
        vec![
            "token",
            "rename",
            "ci-deploy",
            "x",
            "--expires-at",
            "2030-01-01T00:00:00Z",
        ],
        vec!["token", "rename", "ci-deploy", "x", "--limit", "5"],
    ] {
        let mut full = args.clone();
        full.extend(["--state-dir", &state]);
        let o = rustflow(&full);
        assert_eq!(o.status.code(), Some(2), "{args:?}: {}", text(&o.stderr));
    }
}

#[test]
fn token_create_with_scopes_prints_stores_and_lists_them() {
    let d = TempDir::new("rf105-scopes");
    let state = d.state();
    let db = d.path("state/rustflow.db");

    // `--scope` may repeat; names are stored and printed sorted by name,
    // whatever order they were given in.
    let o = rustflow(&[
        "token",
        "create",
        "ci",
        "--role",
        "operator",
        "--scope",
        "workflows",
        "--scope",
        "runs",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let out = text(&o.stdout);
    let lines: Vec<&str> = out.lines().filter(|l| !l.trim().is_empty()).collect();
    assert_eq!(lines.len(), 2, "{out}");
    assert_eq!(
        lines[0],
        "token ci created (role operator, scopes runs,workflows)"
    );
    let value = lines[1].trim().to_owned();

    // A token created without `--scope` stays unscoped and prints as before.
    let o = rustflow(&[
        "token",
        "create",
        "plain",
        "--role",
        "viewer",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let out = text(&o.stdout);
    assert_eq!(
        out.lines().next().unwrap(),
        "token plain created (role viewer)"
    );

    {
        let store = Store::open(&db).unwrap();
        let scoped = store.token("ci").unwrap().unwrap();
        assert_eq!(scoped.scopes, Some(vec![Scope::Runs, Scope::Workflows]));
        assert_eq!(store.token("plain").unwrap().unwrap().scopes, None);
        let bearer = store.token_for_bearer(&value, AFTER_ALL).unwrap().unwrap();
        assert_eq!(bearer.scopes, Some(vec![Scope::Runs, Scope::Workflows]));
    }

    // `token list` prints ` scopes=A,B` after `role=ROLE` only when scoped.
    let o = rustflow(&["token", "list", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let listed = text(&o.stdout);
    let scoped_line = listed
        .lines()
        .find(|l| l.starts_with("ci "))
        .expect("the scoped token is listed");
    assert!(
        scoped_line.starts_with("ci role=operator scopes=runs,workflows created="),
        "{listed}"
    );
    let plain_line = listed
        .lines()
        .find(|l| l.starts_with("plain "))
        .expect("the unscoped token is listed");
    assert!(
        plain_line.starts_with("plain role=viewer created="),
        "{listed}"
    );
    assert!(!plain_line.contains("scopes="), "{listed}");
    assert!(!listed.contains(&value), "{listed}");
}

#[test]
fn token_create_with_scopes_and_an_expiry_reports_both() {
    let d = TempDir::new("rf105-scoped-expiry");
    let state = d.state();

    let o = rustflow(&[
        "token",
        "create",
        "metrics-only",
        "--role",
        "viewer",
        "--scope",
        "metrics",
        "--expires-at",
        "2030-01-01T00:00:00Z",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let out = text(&o.stdout);
    assert_eq!(
        out.lines().next().unwrap(),
        "token metrics-only created (role viewer, scopes metrics, \
         expires 2030-01-01T00:00:00.000Z)"
    );
    let o = rustflow(&["token", "list", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let listed = text(&o.stdout);
    assert!(
        listed.contains("metrics-only role=viewer scopes=metrics created="),
        "{listed}"
    );
    assert!(
        listed.contains("expires=2030-01-01T00:00:00.000Z"),
        "{listed}"
    );
}

#[test]
fn bad_scopes_are_usage_errors_and_store_nothing() {
    let d = TempDir::new("rf105-scope-usage");
    let state = d.state();
    let db = d.path("state/rustflow.db");

    // An unknown, repeated, empty or missing scope name is a usage error and
    // no store or token is written.
    for (args, needle) in [
        (
            vec![
                "token", "create", "a", "--role", "viewer", "--scope", "nope",
            ],
            "--scope must be one of",
        ),
        (
            vec![
                "token", "create", "a", "--role", "viewer", "--scope", "runs", "--scope", "runs",
            ],
            "more than once",
        ),
        (
            vec!["token", "create", "a", "--role", "viewer", "--scope", ""],
            "needs a value",
        ),
    ] {
        let mut full = args.clone();
        full.extend(["--state-dir", &state]);
        let o = rustflow(&full);
        assert_eq!(o.status.code(), Some(2), "{args:?}: {}", text(&o.stderr));
        assert!(
            text(&o.stderr).contains(needle),
            "{args:?}: {}",
            text(&o.stderr)
        );
    }
    assert!(!db.exists(), "a refused creation wrote a store");

    // A trailing `--scope` with nothing after it is a usage error too.
    let o = rustflow(&["token", "create", "a", "--role", "viewer", "--scope"]);
    assert_eq!(o.status.code(), Some(2), "{}", text(&o.stderr));
    assert!(
        text(&o.stderr).contains("needs a value"),
        "{}",
        text(&o.stderr)
    );

    // `--scope` is accepted by `token create` only.
    let o = rustflow(&[
        "token",
        "create",
        "base",
        "--role",
        "operator",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    for args in [
        vec!["token", "list", "--scope", "runs"],
        vec!["token", "rotate", "base", "--scope", "runs"],
        vec![
            "token", "role", "base", "--role", "viewer", "--scope", "runs",
        ],
        vec!["token", "rename", "base", "other", "--scope", "runs"],
        vec!["token", "revoke", "base", "--scope", "runs"],
        vec!["token", "audit", "--scope", "runs"],
    ] {
        let mut full = args.clone();
        full.extend(["--state-dir", &state]);
        let o = rustflow(&full);
        assert_eq!(o.status.code(), Some(2), "{args:?}: {}", text(&o.stderr));
        assert!(
            text(&o.stderr).contains("only valid for token create"),
            "{args:?}: {}",
            text(&o.stderr)
        );
    }
    let store = Store::open(&db).unwrap();
    assert_eq!(store.tokens().unwrap().len(), 1);
    assert_eq!(store.token("base").unwrap().unwrap().scopes, None);
}

#[test]
fn rotate_role_change_and_rename_keep_scopes() {
    let d = TempDir::new("rf105-scope-keep");
    let state = d.state();
    let db = d.path("state/rustflow.db");

    let o = rustflow(&[
        "token",
        "create",
        "ci",
        "--role",
        "operator",
        "--scope",
        "tokens",
        "--scope",
        "runs",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let old_value = text(&o.stdout).lines().nth(1).unwrap().trim().to_owned();

    // Rotation replaces the value and expiry and keeps the scopes.
    let o = rustflow(&["token", "rotate", "ci", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    assert!(
        text(&o.stdout).starts_with("token ci rotated (role operator)"),
        "{}",
        text(&o.stdout)
    );
    let new_value = text(&o.stdout).lines().nth(1).unwrap().trim().to_owned();
    assert_ne!(new_value, old_value);
    {
        let store = Store::open(&db).unwrap();
        assert!(
            store
                .token_for_bearer(&old_value, AFTER_ALL)
                .unwrap()
                .is_none()
        );
        let rotated = store
            .token_for_bearer(&new_value, AFTER_ALL)
            .unwrap()
            .unwrap();
        assert_eq!(rotated.scopes, Some(vec![Scope::Runs, Scope::Tokens]));
    }

    // A role change and a rename keep the scopes too.
    let o = rustflow(&[
        "token",
        "role",
        "ci",
        "--role",
        "viewer",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    assert_eq!(text(&o.stdout).trim(), "token ci role set to viewer");

    let o = rustflow(&["token", "rename", "ci", "ci-viewer", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    assert_eq!(text(&o.stdout).trim(), "token ci renamed to ci-viewer");

    {
        let store = Store::open(&db).unwrap();
        let record = store.token("ci-viewer").unwrap().unwrap();
        assert_eq!(record.role, Role::Viewer);
        assert_eq!(record.scopes, Some(vec![Scope::Runs, Scope::Tokens]));
        let bearer = store
            .token_for_bearer(&new_value, AFTER_ALL)
            .unwrap()
            .unwrap();
        assert_eq!(bearer.name, "ci-viewer");
        assert_eq!(bearer.scopes, Some(vec![Scope::Runs, Scope::Tokens]));
    }

    let o = rustflow(&["token", "list", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let listed = text(&o.stdout);
    assert!(
        listed.contains("ci-viewer role=viewer scopes=runs,tokens created="),
        "{listed}"
    );
    assert!(!listed.contains(&new_value), "{listed}");
}

#[test]
fn token_create_with_projects_prints_stores_and_lists_them() {
    let d = TempDir::new("rf105-projects");
    let state = d.state();
    let db = d.path("state/rustflow.db");

    // `--project` may repeat; names are stored and printed sorted by name,
    // whatever order they were given in.
    let o = rustflow(&[
        "token",
        "create",
        "ci",
        "--role",
        "operator",
        "--project",
        "qa",
        "--project",
        "prod",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let out = text(&o.stdout);
    let lines: Vec<&str> = out.lines().filter(|l| !l.trim().is_empty()).collect();
    assert_eq!(lines.len(), 2, "{out}");
    assert_eq!(
        lines[0],
        "token ci created (role operator, projects prod,qa)"
    );
    let value = lines[1].trim().to_owned();

    // A token created without `--project` reaches every project and prints
    // as before.
    let o = rustflow(&[
        "token",
        "create",
        "plain",
        "--role",
        "viewer",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let out = text(&o.stdout);
    assert_eq!(
        out.lines().next().unwrap(),
        "token plain created (role viewer)"
    );

    {
        let store = Store::open(&db).unwrap();
        let restricted = store.token("ci").unwrap().unwrap();
        assert_eq!(
            restricted.projects,
            Some(vec!["prod".to_owned(), "qa".to_owned()])
        );
        assert_eq!(store.token("plain").unwrap().unwrap().projects, None);
        let bearer = store.token_for_bearer(&value, AFTER_ALL).unwrap().unwrap();
        assert_eq!(
            bearer.projects,
            Some(vec!["prod".to_owned(), "qa".to_owned()])
        );
    }

    // `token list` prints ` projects=A,B` after `role=ROLE` (and after any
    // scopes segment) only when the token is project-restricted.
    let o = rustflow(&["token", "list", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let listed = text(&o.stdout);
    let restricted_line = listed
        .lines()
        .find(|l| l.starts_with("ci "))
        .expect("the project-restricted token is listed");
    assert!(
        restricted_line.starts_with("ci role=operator projects=prod,qa created="),
        "{listed}"
    );
    let plain_line = listed
        .lines()
        .find(|l| l.starts_with("plain "))
        .expect("the unrestricted token is listed");
    assert!(
        plain_line.starts_with("plain role=viewer created="),
        "{listed}"
    );
    assert!(!plain_line.contains("projects="), "{listed}");
    assert!(!listed.contains(&value), "{listed}");
}

#[test]
fn token_create_with_scopes_and_projects_and_an_expiry_reports_all() {
    let d = TempDir::new("rf105-project-expiry");
    let state = d.state();

    let o = rustflow(&[
        "token",
        "create",
        "metrics-qa",
        "--role",
        "viewer",
        "--scope",
        "metrics",
        "--project",
        "qa",
        "--expires-at",
        "2030-01-01T00:00:00Z",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let out = text(&o.stdout);
    assert_eq!(
        out.lines().next().unwrap(),
        "token metrics-qa created (role viewer, scopes metrics, projects qa, \
         expires 2030-01-01T00:00:00.000Z)"
    );
    let o = rustflow(&["token", "list", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let listed = text(&o.stdout);
    assert!(
        listed.contains("metrics-qa role=viewer scopes=metrics projects=qa created="),
        "{listed}"
    );
    assert!(
        listed.contains("expires=2030-01-01T00:00:00.000Z"),
        "{listed}"
    );
}

#[test]
fn bad_projects_are_usage_errors_and_store_nothing() {
    let d = TempDir::new("rf105-project-usage");
    let state = d.state();
    let db = d.path("state/rustflow.db");

    // An invalid, repeated, empty or missing project name is a usage error
    // and no store or token is written.
    let long = "a".repeat(65);
    for (args, needle) in [
        (
            vec![
                "token",
                "create",
                "a",
                "--role",
                "viewer",
                "--project",
                "bad name",
            ],
            "--project must be",
        ),
        (
            vec![
                "token",
                "create",
                "a",
                "--role",
                "viewer",
                "--project",
                long.as_str(),
            ],
            "--project must be",
        ),
        (
            vec![
                "token",
                "create",
                "a",
                "--role",
                "viewer",
                "--project",
                "qa",
                "--project",
                "qa",
            ],
            "more than once",
        ),
        (
            vec!["token", "create", "a", "--role", "viewer", "--project", ""],
            "needs a value",
        ),
    ] {
        let mut full = args.clone();
        full.extend(["--state-dir", &state]);
        let o = rustflow(&full);
        assert_eq!(o.status.code(), Some(2), "{args:?}: {}", text(&o.stderr));
        assert!(
            text(&o.stderr).contains(needle),
            "{args:?}: {}",
            text(&o.stderr)
        );
    }
    assert!(!db.exists(), "a refused creation wrote a store");

    // A trailing `--project` with nothing after it is a usage error too.
    let o = rustflow(&["token", "create", "a", "--role", "viewer", "--project"]);
    assert_eq!(o.status.code(), Some(2), "{}", text(&o.stderr));
    assert!(
        text(&o.stderr).contains("needs a value"),
        "{}",
        text(&o.stderr)
    );

    // `--project` is accepted by `token create` only.
    let o = rustflow(&[
        "token",
        "create",
        "base",
        "--role",
        "operator",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    for args in [
        vec!["token", "list", "--project", "qa"],
        vec!["token", "rotate", "base", "--project", "qa"],
        vec![
            "token",
            "role",
            "base",
            "--role",
            "viewer",
            "--project",
            "qa",
        ],
        vec!["token", "rename", "base", "other", "--project", "qa"],
        vec!["token", "revoke", "base", "--project", "qa"],
        vec!["token", "audit", "--project", "qa"],
    ] {
        let mut full = args.clone();
        full.extend(["--state-dir", &state]);
        let o = rustflow(&full);
        assert_eq!(o.status.code(), Some(2), "{args:?}: {}", text(&o.stderr));
        assert!(
            text(&o.stderr).contains("only valid for token create"),
            "{args:?}: {}",
            text(&o.stderr)
        );
    }
    let store = Store::open(&db).unwrap();
    assert_eq!(store.tokens().unwrap().len(), 1);
    assert_eq!(store.token("base").unwrap().unwrap().projects, None);
}

#[test]
fn rotate_role_change_and_rename_keep_projects() {
    let d = TempDir::new("rf105-project-keep");
    let state = d.state();
    let db = d.path("state/rustflow.db");

    let o = rustflow(&[
        "token",
        "create",
        "ci",
        "--role",
        "operator",
        "--project",
        "qa",
        "--project",
        "prod",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let old_value = text(&o.stdout).lines().nth(1).unwrap().trim().to_owned();

    // Rotation keeps the projects.
    let o = rustflow(&["token", "rotate", "ci", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let new_value = text(&o.stdout).lines().nth(1).unwrap().trim().to_owned();
    assert_ne!(new_value, old_value);
    {
        let store = Store::open(&db).unwrap();
        let rotated = store
            .token_for_bearer(&new_value, AFTER_ALL)
            .unwrap()
            .unwrap();
        assert_eq!(
            rotated.projects,
            Some(vec!["prod".to_owned(), "qa".to_owned()])
        );
    }

    // A role change and a rename keep the projects too.
    let o = rustflow(&[
        "token",
        "role",
        "ci",
        "--role",
        "viewer",
        "--state-dir",
        &state,
    ]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let o = rustflow(&["token", "rename", "ci", "ci-viewer", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    {
        let store = Store::open(&db).unwrap();
        let record = store.token("ci-viewer").unwrap().unwrap();
        assert_eq!(record.role, Role::Viewer);
        assert_eq!(
            record.projects,
            Some(vec!["prod".to_owned(), "qa".to_owned()])
        );
    }
    let o = rustflow(&["token", "list", "--state-dir", &state]);
    assert!(o.status.success(), "{}", text(&o.stderr));
    let listed = text(&o.stdout);
    assert!(
        listed.contains("ci-viewer role=viewer projects=prod,qa created="),
        "{listed}"
    );
}
