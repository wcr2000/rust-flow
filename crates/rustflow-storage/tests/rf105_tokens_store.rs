//! RF-105 part 1: named API tokens with roles and revocation in the store.
//! See specs/RF-105-auth-and-roles.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::UnixMillis;
use rustflow_storage::{
    LATEST_SCHEMA_VERSION, MAX_TOKEN_NAME_LEN, MIN_TOKEN_VALUE_LEN, Role, Store, StoreError,
    hash_token, is_token_name, is_token_value,
};

const T0: UnixMillis = UnixMillis(1_766_000_000_000);

fn at(seconds: i64) -> UnixMillis {
    UnixMillis(T0.0 + seconds * 1000)
}

fn value(letter: char) -> String {
    letter.to_string().repeat(64)
}

fn store() -> Store {
    Store::open_for_tests().unwrap()
}

#[test]
fn roles_have_a_fixed_order_and_names() {
    assert_eq!(Role::Admin.as_str(), "admin");
    assert_eq!(Role::Operator.as_str(), "operator");
    assert_eq!(Role::Viewer.as_str(), "viewer");
    assert_eq!(Role::parse("admin"), Some(Role::Admin));
    assert_eq!(Role::parse("operator"), Some(Role::Operator));
    assert_eq!(Role::parse("viewer"), Some(Role::Viewer));
    assert_eq!(Role::parse("Admin"), None);
    assert_eq!(Role::parse("root"), None);
    assert_eq!(Role::parse(""), None);

    assert!(Role::Admin.allows(Role::Admin));
    assert!(Role::Admin.allows(Role::Operator));
    assert!(Role::Admin.allows(Role::Viewer));
    assert!(!Role::Operator.allows(Role::Admin));
    assert!(Role::Operator.allows(Role::Operator));
    assert!(Role::Operator.allows(Role::Viewer));
    assert!(!Role::Viewer.allows(Role::Admin));
    assert!(!Role::Viewer.allows(Role::Operator));
    assert!(Role::Viewer.allows(Role::Viewer));
}

#[test]
fn values_are_hashed_as_sha256_hex() {
    assert_eq!(
        hash_token("abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(hash_token(&value('a')).len(), 64);
    assert_ne!(hash_token(&value('a')), hash_token(&value('b')));
    assert!(
        hash_token(&value('a'))
            .chars()
            .all(|c| c.is_ascii_hexdigit())
    );
}

#[test]
fn token_names_and_values_follow_the_rules() {
    assert!(is_token_name("deploy"));
    assert!(is_token_name("A-z_09"));
    assert!(is_token_name(&"a".repeat(MAX_TOKEN_NAME_LEN)));
    assert!(!is_token_name(""));
    assert!(!is_token_name(&"a".repeat(MAX_TOKEN_NAME_LEN + 1)));
    assert!(!is_token_name("has space"));
    assert!(!is_token_name("dot.name"));
    assert!(!is_token_name("slash/name"));
    assert!(!is_token_name("next\nline"));

    assert!(is_token_value(&value('a')));
    assert!(is_token_value(&"a".repeat(MIN_TOKEN_VALUE_LEN)));
    assert!(is_token_value(&"!".repeat(MIN_TOKEN_VALUE_LEN)));
    assert!(!is_token_value(&"a".repeat(MIN_TOKEN_VALUE_LEN - 1)));
    assert!(!is_token_value(""));
    assert!(!is_token_value(&format!("{} ", value('a'))));
    assert!(!is_token_value(&format!(
        "{}\u{7f}",
        "a".repeat(MIN_TOKEN_VALUE_LEN - 1)
    )));
    assert!(!is_token_value(&"é".repeat(40)));
}

#[test]
fn a_created_token_is_stored_hashed_and_looked_up_by_name_and_bearer() {
    let mut s = store();
    assert_eq!(s.schema_version().unwrap(), LATEST_SCHEMA_VERSION);
    assert!(s.tokens().unwrap().is_empty());

    let deploy = s
        .create_token("deploy", Role::Operator, &value('a'), T0)
        .unwrap();
    assert_eq!(deploy.name, "deploy");
    assert_eq!(deploy.role, Role::Operator);
    assert_eq!(deploy.created_at, T0);
    assert_eq!(deploy.revoked_at, None);
    assert_eq!(s.token("deploy").unwrap(), Some(deploy.clone()));
    assert!(s.token("missing").unwrap().is_none());
    assert_eq!(
        s.token_for_bearer(&value('a')).unwrap(),
        Some(deploy.clone())
    );
    assert!(s.token_for_bearer(&value('b')).unwrap().is_none());
    assert!(s.token_for_bearer("").unwrap().is_none());

    let audit = s
        .create_token("audit", Role::Viewer, &value('b'), at(1))
        .unwrap();
    let admin = s
        .create_token("ops", Role::Admin, &value('c'), at(2))
        .unwrap();
    assert_eq!(s.tokens().unwrap(), vec![audit, deploy, admin]);
    assert_eq!(
        s.token_for_bearer(&value('c')).unwrap().unwrap().role,
        Role::Admin
    );
    assert!(
        s.token_for_bearer(&hash_token(&value('a')))
            .unwrap()
            .is_none()
    );
}

#[test]
fn invalid_names_or_values_are_rejected_without_storing_anything() {
    let mut s = store();
    for bad in [
        "",
        "has space",
        "dot.name",
        &"a".repeat(MAX_TOKEN_NAME_LEN + 1),
    ] {
        let e = s
            .create_token(bad, Role::Viewer, &value('a'), T0)
            .unwrap_err();
        assert!(matches!(e, StoreError::Invalid(_)), "{bad:?}: {e}");
    }
    for bad in [
        "short".to_owned(),
        "a".repeat(MIN_TOKEN_VALUE_LEN - 1),
        format!("{} ", value('a')),
        "é".repeat(40),
    ] {
        let e = s
            .create_token("deploy", Role::Viewer, &bad, T0)
            .unwrap_err();
        assert!(matches!(e, StoreError::Invalid(_)), "{bad:?}: {e}");
    }
    assert!(s.tokens().unwrap().is_empty());
    assert!(matches!(
        s.token("bad name").unwrap_err(),
        StoreError::Invalid(_)
    ));
    assert!(matches!(
        s.revoke_token("bad name", T0).unwrap_err(),
        StoreError::Invalid(_)
    ));
}

#[test]
fn names_and_values_are_unique_even_after_revocation() {
    let mut s = store();
    s.create_token("deploy", Role::Operator, &value('a'), T0)
        .unwrap();
    let e = s
        .create_token("deploy", Role::Viewer, &value('b'), at(1))
        .unwrap_err();
    assert!(matches!(e, StoreError::Conflict(_)), "{e}");
    let e = s
        .create_token("other", Role::Viewer, &value('a'), at(1))
        .unwrap_err();
    assert!(matches!(e, StoreError::Conflict(_)), "{e}");

    let revoked = s.revoke_token("deploy", at(2)).unwrap().unwrap();
    assert_eq!(revoked.revoked_at, Some(at(2)));

    // A revoked token keeps its name and value reserved.
    let e = s
        .create_token("deploy", Role::Viewer, &value('b'), at(3))
        .unwrap_err();
    assert!(matches!(e, StoreError::Conflict(_)), "{e}");
    let e = s
        .create_token("other", Role::Viewer, &value('a'), at(3))
        .unwrap_err();
    assert!(matches!(e, StoreError::Conflict(_)), "{e}");
    assert_eq!(s.tokens().unwrap().len(), 1);
}

#[test]
fn revoking_is_idempotent_and_stops_the_token_immediately() {
    let mut s = store();
    s.create_token("deploy", Role::Operator, &value('a'), T0)
        .unwrap();
    s.create_token("other", Role::Viewer, &value('b'), T0)
        .unwrap();

    assert!(s.revoke_token("missing", at(1)).unwrap().is_none());

    let first = s.revoke_token("deploy", at(2)).unwrap().unwrap();
    assert_eq!(first.revoked_at, Some(at(2)));
    assert!(s.token_for_bearer(&value('a')).unwrap().is_none());

    let second = s.revoke_token("deploy", at(5)).unwrap().unwrap();
    assert_eq!(second.revoked_at, Some(at(2)));
    assert_eq!(s.token("deploy").unwrap().unwrap().revoked_at, Some(at(2)));
    assert!(s.token_for_bearer(&value('a')).unwrap().is_none());
    // Other tokens are unaffected.
    assert_eq!(
        s.token_for_bearer(&value('b')).unwrap().unwrap().name,
        "other"
    );
}
