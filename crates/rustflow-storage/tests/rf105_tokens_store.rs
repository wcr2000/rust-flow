//! RF-105 parts 1 and 2: named API tokens with roles, revocation and an
//! optional expiry in the store. See specs/RF-105-auth-and-roles.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::{MAX_PROJECT_NAME_LEN, UnixMillis, is_project_name};
use rustflow_storage::{
    ConsumeMode, ConsumerDef, LATEST_SCHEMA_VERSION, MAX_TOKEN_NAME_LEN, MIN_TOKEN_VALUE_LEN,
    NewRun, NewTask, Role, ScheduleDef, Scope, Store, StoreError, TokenAuditAction, TokenLimits,
    Trigger, hash_token, is_token_name, is_token_value,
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
    assert_eq!(deploy.expires_at, None);
    assert_eq!(deploy.revoked_at, None);
    assert_eq!(s.token("deploy").unwrap(), Some(deploy.clone()));
    assert!(s.token("missing").unwrap().is_none());
    assert_eq!(
        s.token_for_bearer(&value('a'), T0).unwrap(),
        Some(deploy.clone())
    );
    assert!(s.token_for_bearer(&value('b'), T0).unwrap().is_none());
    assert!(s.token_for_bearer("", T0).unwrap().is_none());

    let audit = s
        .create_token("audit", Role::Viewer, &value('b'), at(1))
        .unwrap();
    let admin = s
        .create_token("ops", Role::Admin, &value('c'), at(2))
        .unwrap();
    assert_eq!(s.tokens().unwrap(), vec![audit, deploy, admin]);
    assert_eq!(
        s.token_for_bearer(&value('c'), T0).unwrap().unwrap().role,
        Role::Admin
    );
    assert!(
        s.token_for_bearer(&hash_token(&value('a')), T0)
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
    assert!(s.token_for_bearer(&value('a'), at(2)).unwrap().is_none());

    let second = s.revoke_token("deploy", at(5)).unwrap().unwrap();
    assert_eq!(second.revoked_at, Some(at(2)));
    assert_eq!(s.token("deploy").unwrap().unwrap().revoked_at, Some(at(2)));
    assert!(s.token_for_bearer(&value('a'), at(5)).unwrap().is_none());
    // Other tokens are unaffected.
    assert_eq!(
        s.token_for_bearer(&value('b'), at(5))
            .unwrap()
            .unwrap()
            .name,
        "other"
    );
}

#[test]
fn an_expiring_token_stops_authenticating_at_its_expiry() {
    let mut s = store();
    let expires = at(60);
    let t = s
        .create_token_with_expiry("ci", Role::Operator, &value('a'), Some(expires), T0)
        .unwrap();
    assert_eq!(t.expires_at, Some(expires));
    assert_eq!(t.created_at, T0);
    assert_eq!(s.token("ci").unwrap().unwrap(), t);
    assert_eq!(s.tokens().unwrap(), vec![t.clone()]);

    // Valid before the expiry instant, expired at it and after it.
    assert_eq!(
        s.token_for_bearer(&value('a'), T0).unwrap(),
        Some(t.clone())
    );
    assert!(s.token_for_bearer(&value('a'), at(59)).unwrap().is_some());
    assert!(s.token_for_bearer(&value('a'), expires).unwrap().is_none());
    assert!(s.token_for_bearer(&value('a'), at(61)).unwrap().is_none());

    // The row keeps its expiry; an expired token can still be revoked once.
    let revoked = s.revoke_token("ci", at(120)).unwrap().unwrap();
    assert_eq!(revoked.revoked_at, Some(at(120)));
    assert_eq!(revoked.expires_at, Some(expires));
    assert_eq!(s.tokens().unwrap().len(), 1);
}

#[test]
fn an_expiry_must_be_in_the_future_when_the_token_is_created() {
    let mut s = store();
    for bad in [T0, at(-1)] {
        let e = s
            .create_token_with_expiry("ci", Role::Viewer, &value('a'), Some(bad), T0)
            .unwrap_err();
        assert!(matches!(e, StoreError::Invalid(_)), "{bad:?}: {e}");
    }
    assert!(s.tokens().unwrap().is_empty());

    // No expiry, and the smallest allowed one.
    let plain = s
        .create_token("plain", Role::Viewer, &value('b'), T0)
        .unwrap();
    assert_eq!(plain.expires_at, None);
    let soon = s
        .create_token_with_expiry("soon", Role::Viewer, &value('c'), Some(at(1)), T0)
        .unwrap();
    assert_eq!(soon.expires_at, Some(at(1)));
    assert!(s.token_for_bearer(&value('c'), T0).unwrap().is_some());
    assert!(s.token_for_bearer(&value('c'), at(1)).unwrap().is_none());
    // A token without an expiry keeps working far in the future.
    assert!(
        s.token_for_bearer(&value('b'), at(10_000_000))
            .unwrap()
            .is_some()
    );
}

#[test]
fn creating_and_first_revoking_a_token_records_an_audit_row() {
    let mut s = store();
    s.set_actor("api");
    assert!(s.token_audit(None, 10).unwrap().is_empty());

    let expires = at(3600);
    s.create_token_with_expiry("ci", Role::Operator, &value('a'), Some(expires), T0)
        .unwrap();
    s.create_token("plain", Role::Viewer, &value('b'), at(1))
        .unwrap();
    // A refused duplicate records nothing.
    let e = s
        .create_token("ci", Role::Admin, &value('c'), at(2))
        .unwrap_err();
    assert!(matches!(e, StoreError::Conflict(_)), "{e}");

    let events = s.token_audit(None, 10).unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].id, 1);
    assert_eq!(events[0].name, "ci");
    assert_eq!(events[0].action, TokenAuditAction::Created);
    assert_eq!(events[0].at, T0);
    assert_eq!(events[0].actor, "api");
    assert_eq!(events[0].role, Role::Operator);
    assert_eq!(events[0].expires_at, Some(expires));
    assert_eq!(events[1].id, 2);
    assert_eq!(events[1].name, "plain");
    assert_eq!(events[1].action, TokenAuditAction::Created);
    assert_eq!(events[1].at, at(1));
    assert_eq!(events[1].role, Role::Viewer);
    assert_eq!(events[1].expires_at, None);

    // Revoking twice records one revocation, with the revoking actor.
    s.set_actor("cli");
    s.revoke_token("ci", at(5)).unwrap();
    s.revoke_token("ci", at(6)).unwrap();
    let ci = s.token_audit(Some("ci"), 10).unwrap();
    assert_eq!(ci.len(), 2);
    assert_eq!(ci[1].id, 3);
    assert_eq!(ci[1].action, TokenAuditAction::Revoked);
    assert_eq!(ci[1].at, at(5));
    assert_eq!(ci[1].actor, "cli");
    assert_eq!(ci[1].role, Role::Operator);
    assert_eq!(ci[1].expires_at, Some(expires));

    // Unknown names are empty, limit bounds the rows, bad names are refused.
    assert!(s.token_audit(Some("nope"), 10).unwrap().is_empty());
    assert!(s.revoke_token("nope", at(7)).unwrap().is_none());
    assert_eq!(s.token_audit(None, 10).unwrap().len(), 3);
    assert_eq!(s.token_audit(None, 1).unwrap().len(), 1);
    assert_eq!(s.token_audit(None, 0).unwrap().len(), 0);
    let e = s.token_audit(Some("bad name"), 10).unwrap_err();
    assert!(matches!(e, StoreError::Invalid(_)), "{e}");
    let e = s.token_audit(Some(""), 10).unwrap_err();
    assert!(matches!(e, StoreError::Invalid(_)), "{e}");
}

#[test]
fn rotating_a_token_replaces_its_value_and_expiry_under_the_same_name() {
    let mut s = store();
    s.set_actor("api");
    let expires = at(3600);
    let created = s
        .create_token_with_expiry("ci", Role::Operator, &value('a'), Some(expires), T0)
        .unwrap();
    assert_eq!(
        s.token_for_bearer(&value('a'), at(1)).unwrap(),
        Some(created)
    );

    s.set_actor("cli");
    let new_expires = at(7200);
    let rotated = s
        .rotate_token("ci", &value('b'), Some(new_expires), at(10))
        .unwrap()
        .unwrap();
    assert_eq!(rotated.name, "ci");
    assert_eq!(rotated.role, Role::Operator);
    assert_eq!(rotated.created_at, T0);
    assert_eq!(rotated.expires_at, Some(new_expires));
    assert_eq!(rotated.revoked_at, None);
    assert_eq!(s.token("ci").unwrap(), Some(rotated));

    // The old value stops working at once; the new one works until the new expiry.
    assert!(s.token_for_bearer(&value('a'), at(11)).unwrap().is_none());
    assert_eq!(
        s.token_for_bearer(&value('b'), at(11))
            .unwrap()
            .unwrap()
            .name,
        "ci"
    );
    assert!(s.token_for_bearer(&value('b'), at(59)).unwrap().is_some());
    assert!(
        s.token_for_bearer(&value('b'), new_expires)
            .unwrap()
            .is_none()
    );
    assert_eq!(s.tokens().unwrap().len(), 1);

    // Audit: created then rotated, with the role and the new expiry.
    assert_eq!(TokenAuditAction::Rotated.as_str(), "rotated");
    assert_eq!(
        TokenAuditAction::parse("rotated"),
        Some(TokenAuditAction::Rotated)
    );
    let events = s.token_audit(Some("ci"), 10).unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].action, TokenAuditAction::Created);
    assert_eq!(events[0].actor, "api");
    assert_eq!(events[1].id, 2);
    assert_eq!(events[1].action, TokenAuditAction::Rotated);
    assert_eq!(events[1].at, at(10));
    assert_eq!(events[1].actor, "cli");
    assert_eq!(events[1].role, Role::Operator);
    assert_eq!(events[1].expires_at, Some(new_expires));
}

#[test]
fn rotation_drops_an_old_expiry_when_none_is_given_and_works_on_an_expired_token() {
    let mut s = store();
    s.create_token_with_expiry("ci", Role::Operator, &value('a'), Some(at(60)), T0)
        .unwrap();
    // Expired from at(60) on; rotating it gives a fresh value and lifetime.
    assert!(s.token_for_bearer(&value('a'), at(60)).unwrap().is_none());
    let rotated = s
        .rotate_token("ci", &value('b'), Some(at(600)), at(120))
        .unwrap()
        .unwrap();
    assert_eq!(rotated.expires_at, Some(at(600)));
    assert!(s.token_for_bearer(&value('b'), at(130)).unwrap().is_some());
    assert!(s.token_for_bearer(&value('a'), at(130)).unwrap().is_none());

    // No expiry given: the rotated token does not expire.
    let no_expiry = s
        .rotate_token("ci", &value('c'), None, at(200))
        .unwrap()
        .unwrap();
    assert_eq!(no_expiry.expires_at, None);
    assert_eq!(no_expiry.created_at, T0);
    assert!(
        s.token_for_bearer(&value('c'), at(10_000_000))
            .unwrap()
            .is_some()
    );
    assert!(s.token_for_bearer(&value('b'), at(201)).unwrap().is_none());
    assert_eq!(s.token_audit(Some("ci"), 10).unwrap().len(), 3);
}

#[test]
fn rotation_is_refused_for_unknown_revoked_or_bad_input_and_changes_nothing() {
    let mut s = store();
    s.create_token("ci", Role::Operator, &value('a'), T0)
        .unwrap();
    s.create_token("other", Role::Viewer, &value('b'), T0)
        .unwrap();

    // Unknown name: no record, nothing written.
    assert!(
        s.rotate_token("missing", &value('c'), None, at(1))
            .unwrap()
            .is_none()
    );

    // A value another token already has is a conflict.
    let e = s.rotate_token("ci", &value('b'), None, at(2)).unwrap_err();
    assert!(matches!(e, StoreError::Conflict(_)), "{e}");

    // Expiry at or before now, a bad value or a bad name are invalid.
    for bad in [at(2), at(1)] {
        let e = s
            .rotate_token("ci", &value('c'), Some(bad), at(2))
            .unwrap_err();
        assert!(matches!(e, StoreError::Invalid(_)), "{bad:?}: {e}");
    }
    let e = s.rotate_token("ci", "short", None, at(2)).unwrap_err();
    assert!(matches!(e, StoreError::Invalid(_)), "{e}");
    let e = s
        .rotate_token("bad name", &value('c'), None, at(2))
        .unwrap_err();
    assert!(matches!(e, StoreError::Invalid(_)), "{e}");

    // The token is unchanged: the old value still works and no rotation is recorded.
    assert_eq!(
        s.token_for_bearer(&value('a'), at(3))
            .unwrap()
            .unwrap()
            .name,
        "ci"
    );
    assert!(s.token_for_bearer(&value('c'), at(3)).unwrap().is_none());
    assert_eq!(s.token_audit(Some("ci"), 10).unwrap().len(), 1);

    // Revocation is terminal: a revoked token cannot be rotated.
    s.revoke_token("ci", at(4)).unwrap();
    let e = s.rotate_token("ci", &value('c'), None, at(5)).unwrap_err();
    assert!(matches!(e, StoreError::Conflict(_)), "{e}");
    assert!(s.token_for_bearer(&value('c'), at(5)).unwrap().is_none());
    let events = s.token_audit(Some("ci"), 10).unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].action, TokenAuditAction::Revoked);
}

#[test]
fn changing_a_role_keeps_the_value_and_records_a_role_changed_row() {
    let mut s = store();
    s.set_actor("api");
    let expires = at(3600);
    s.create_token_with_expiry("ci", Role::Operator, &value('a'), Some(expires), T0)
        .unwrap();

    s.set_actor("cli");
    let changed = s
        .set_token_role("ci", Role::Admin, at(10))
        .unwrap()
        .unwrap();
    assert_eq!(changed.name, "ci");
    assert_eq!(changed.role, Role::Admin);
    assert_eq!(changed.created_at, T0);
    assert_eq!(changed.expires_at, Some(expires));
    assert_eq!(changed.revoked_at, None);
    assert_eq!(s.token("ci").unwrap(), Some(changed));

    // The same value now carries the new role; nothing else about it moved.
    let bearer = s.token_for_bearer(&value('a'), at(11)).unwrap().unwrap();
    assert_eq!(bearer.role, Role::Admin);
    assert_eq!(bearer.expires_at, Some(expires));
    assert_eq!(s.tokens().unwrap().len(), 1);

    // Audit: created then role_changed, with the new role and the expiry it kept.
    assert_eq!(TokenAuditAction::RoleChanged.as_str(), "role_changed");
    assert_eq!(
        TokenAuditAction::parse("role_changed"),
        Some(TokenAuditAction::RoleChanged)
    );
    let events = s.token_audit(Some("ci"), 10).unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].action, TokenAuditAction::Created);
    assert_eq!(events[0].role, Role::Operator);
    assert_eq!(events[1].id, 2);
    assert_eq!(events[1].action, TokenAuditAction::RoleChanged);
    assert_eq!(events[1].at, at(10));
    assert_eq!(events[1].actor, "cli");
    assert_eq!(events[1].role, Role::Admin);
    assert_eq!(events[1].expires_at, Some(expires));
}

#[test]
fn role_changes_are_refused_for_revoked_or_unknown_tokens_and_same_role_writes_nothing() {
    let mut s = store();
    s.create_token("ci", Role::Operator, &value('a'), T0)
        .unwrap();

    // Setting the role it already has returns the record and writes no row.
    let same = s
        .set_token_role("ci", Role::Operator, at(1))
        .unwrap()
        .unwrap();
    assert_eq!(same.role, Role::Operator);
    assert_eq!(s.token_audit(Some("ci"), 10).unwrap().len(), 1);

    // Unknown name: no record; a bad name is invalid.
    assert!(
        s.set_token_role("missing", Role::Viewer, at(2))
            .unwrap()
            .is_none()
    );
    let e = s
        .set_token_role("bad name", Role::Viewer, at(2))
        .unwrap_err();
    assert!(matches!(e, StoreError::Invalid(_)), "{e}");

    // An expired token can still change role: expiry only stops authentication.
    s.create_token_with_expiry("old", Role::Viewer, &value('b'), Some(at(60)), T0)
        .unwrap();
    let renewed = s
        .set_token_role("old", Role::Operator, at(120))
        .unwrap()
        .unwrap();
    assert_eq!(renewed.role, Role::Operator);
    assert_eq!(renewed.expires_at, Some(at(60)));
    assert!(s.token_for_bearer(&value('b'), at(121)).unwrap().is_none());

    // Revocation is terminal: a revoked token's role cannot change.
    s.revoke_token("ci", at(3)).unwrap();
    let e = s.set_token_role("ci", Role::Admin, at(4)).unwrap_err();
    assert!(matches!(e, StoreError::Conflict(_)), "{e}");
    assert_eq!(s.token("ci").unwrap().unwrap().role, Role::Operator);
    let events = s.token_audit(Some("ci"), 10).unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].action, TokenAuditAction::Revoked);
}

#[test]
fn renaming_a_token_keeps_value_role_expiry_and_records_a_renamed_row() {
    let mut s = store();
    s.set_actor("api");
    let expires = at(3600);
    s.create_token_with_expiry("ci", Role::Operator, &value('a'), Some(expires), T0)
        .unwrap();

    s.set_actor("cli");
    let renamed = s.rename_token("ci", "ci-deploy", at(10)).unwrap().unwrap();
    assert_eq!(renamed.name, "ci-deploy");
    assert_eq!(renamed.role, Role::Operator);
    assert_eq!(renamed.created_at, T0);
    assert_eq!(renamed.expires_at, Some(expires));
    assert_eq!(renamed.revoked_at, None);
    assert!(s.token("ci").unwrap().is_none());
    assert_eq!(s.token("ci-deploy").unwrap(), Some(renamed));
    assert_eq!(s.tokens().unwrap().len(), 1);

    // The same value authenticates under the new name with its old role and
    // expiry.
    let bearer = s.token_for_bearer(&value('a'), at(11)).unwrap().unwrap();
    assert_eq!(bearer.name, "ci-deploy");
    assert_eq!(bearer.role, Role::Operator);
    assert_eq!(bearer.expires_at, Some(expires));

    // Audit: the created row stays under the old name and the renamed row is
    // recorded under the new name with the role and expiry it kept.
    assert_eq!(TokenAuditAction::Renamed.as_str(), "renamed");
    assert_eq!(
        TokenAuditAction::parse("renamed"),
        Some(TokenAuditAction::Renamed)
    );
    let old = s.token_audit(Some("ci"), 10).unwrap();
    assert_eq!(old.len(), 1);
    assert_eq!(old[0].action, TokenAuditAction::Created);
    let events = s.token_audit(Some("ci-deploy"), 10).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].action, TokenAuditAction::Renamed);
    assert_eq!(events[0].at, at(10));
    assert_eq!(events[0].actor, "cli");
    assert_eq!(events[0].role, Role::Operator);
    assert_eq!(events[0].expires_at, Some(expires));
    let all = s.token_audit(None, 10).unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].action, TokenAuditAction::Created);
    assert_eq!(all[1].action, TokenAuditAction::Renamed);
}

#[test]
fn rename_refuses_bad_taken_and_revoked_names_and_same_name_writes_nothing() {
    let mut s = store();
    s.set_actor("cli");
    s.create_token("ci", Role::Operator, &value('a'), T0)
        .unwrap();
    s.create_token("other", Role::Viewer, &value('b'), T0)
        .unwrap();

    // Renaming to the name it already has returns the record and writes no
    // audit row.
    let same = s.rename_token("ci", "ci", at(1)).unwrap().unwrap();
    assert_eq!(same.name, "ci");
    assert_eq!(s.token_audit(Some("ci"), 10).unwrap().len(), 1);

    // Unknown old name: no record. Bad old or new name: invalid.
    assert!(s.rename_token("missing", "x", at(2)).unwrap().is_none());
    let e = s.rename_token("bad name", "x", at(2)).unwrap_err();
    assert!(matches!(e, StoreError::Invalid(_)), "{e}");
    let e = s.rename_token("ci", "bad name", at(2)).unwrap_err();
    assert!(matches!(e, StoreError::Invalid(_)), "{e}");

    // A live token's name cannot be taken.
    let e = s.rename_token("ci", "other", at(3)).unwrap_err();
    assert!(matches!(e, StoreError::Conflict(_)), "{e}");
    assert_eq!(s.token("ci").unwrap().unwrap().name, "ci");
    assert_eq!(s.token_audit(None, 10).unwrap().len(), 2);

    // A revoked token cannot be renamed and its name stays reserved.
    s.revoke_token("other", at(4)).unwrap();
    let e = s.rename_token("ci", "other", at(5)).unwrap_err();
    assert!(matches!(e, StoreError::Conflict(_)), "{e}");
    let e = s.rename_token("other", "x", at(5)).unwrap_err();
    assert!(matches!(e, StoreError::Conflict(_)), "{e}");
    assert_eq!(s.token("ci").unwrap().unwrap().name, "ci");
    assert!(s.token("x").unwrap().is_none());

    // A rename frees the old name: a new token may take it while the renamed
    // token keeps its value under the new name.
    let renamed = s.rename_token("ci", "ci-new", at(6)).unwrap().unwrap();
    assert_eq!(renamed.name, "ci-new");
    let fresh = s
        .create_token("ci", Role::Viewer, &value('c'), at(7))
        .unwrap();
    assert_eq!(fresh.name, "ci");
    assert_eq!(
        s.token_for_bearer(&value('a'), at(8))
            .unwrap()
            .unwrap()
            .name,
        "ci-new"
    );
    assert_eq!(
        s.token_for_bearer(&value('c'), at(8))
            .unwrap()
            .unwrap()
            .name,
        "ci"
    );
    assert_eq!(s.token_audit(Some("ci"), 10).unwrap().len(), 2);
    assert_eq!(s.token_audit(Some("ci-new"), 10).unwrap().len(), 1);
}

#[test]
fn scopes_have_fixed_names_and_parse() {
    let names: Vec<&str> = Scope::ALL.iter().map(|scope| scope.as_str()).collect();
    assert_eq!(
        names,
        vec![
            "datasets",
            "metrics",
            "runs",
            "tokens",
            "variables",
            "workers",
            "workflows"
        ]
    );
    for scope in Scope::ALL {
        assert_eq!(Scope::parse(scope.as_str()), Some(scope));
    }
    assert_eq!(Scope::parse("Runs"), None);
    assert_eq!(Scope::parse("all"), None);
    assert_eq!(Scope::parse(""), None);
}

#[test]
fn a_scoped_token_keeps_its_scopes_sorted_and_an_unscoped_one_has_none() {
    let mut s = store();
    let scoped = s
        .create_token_with_scopes(
            "ci-trigger",
            Role::Operator,
            &value('a'),
            Some(at(3600)),
            Some(&[Scope::Workflows, Scope::Runs]),
            T0,
        )
        .unwrap();
    assert_eq!(scoped.role, Role::Operator);
    assert_eq!(scoped.expires_at, Some(at(3600)));
    assert_eq!(scoped.scopes, Some(vec![Scope::Runs, Scope::Workflows]));
    assert_eq!(s.token("ci-trigger").unwrap(), Some(scoped.clone()));
    assert_eq!(s.tokens().unwrap(), vec![scoped]);
    assert_eq!(
        s.token_for_bearer(&value('a'), T0).unwrap().unwrap().scopes,
        Some(vec![Scope::Runs, Scope::Workflows])
    );

    // A token created without scopes keeps its role's full access, and a
    // bearer that is neither revoked nor expired still carries that.
    let plain = s
        .create_token("viewer-one", Role::Viewer, &value('b'), T0)
        .unwrap();
    assert_eq!(plain.scopes, None);
    assert_eq!(
        s.token_for_bearer(&value('b'), T0).unwrap().unwrap().scopes,
        None
    );
}

#[test]
fn empty_or_repeated_scopes_are_refused_without_storing_anything() {
    let mut s = store();
    s.set_actor("cli");
    let e = s
        .create_token_with_scopes("ci", Role::Operator, &value('a'), None, Some(&[]), T0)
        .unwrap_err();
    assert!(matches!(e, StoreError::Invalid(_)), "{e}");
    let e = s
        .create_token_with_scopes(
            "ci",
            Role::Operator,
            &value('a'),
            None,
            Some(&[Scope::Runs, Scope::Runs]),
            T0,
        )
        .unwrap_err();
    assert!(matches!(e, StoreError::Invalid(_)), "{e}");
    // An expiry already in the past is refused even with valid scopes.
    let e = s
        .create_token_with_scopes(
            "ci",
            Role::Operator,
            &value('a'),
            Some(T0),
            Some(&[Scope::Runs]),
            T0,
        )
        .unwrap_err();
    assert!(matches!(e, StoreError::Invalid(_)), "{e}");
    assert!(s.tokens().unwrap().is_empty());
    assert!(s.token_audit(None, 10).unwrap().is_empty());

    // A refusal stored nothing: the name and value are still free.
    let ok = s
        .create_token_with_scopes(
            "ci",
            Role::Operator,
            &value('a'),
            None,
            Some(&[Scope::Metrics]),
            T0,
        )
        .unwrap();
    assert_eq!(ok.scopes, Some(vec![Scope::Metrics]));
    assert_eq!(s.token_audit(Some("ci"), 10).unwrap().len(), 1);
}

#[test]
fn rotation_role_change_and_rename_keep_scopes() {
    let mut s = store();
    s.set_actor("api");
    let scopes = [Scope::Datasets, Scope::Runs];
    s.create_token_with_scopes(
        "ci",
        Role::Operator,
        &value('a'),
        Some(at(3600)),
        Some(&scopes),
        T0,
    )
    .unwrap();

    s.set_actor("cli");
    let rotated = s
        .rotate_token("ci", &value('b'), None, at(5))
        .unwrap()
        .unwrap();
    assert_eq!(rotated.expires_at, None);
    assert_eq!(rotated.scopes, Some(scopes.to_vec()));
    assert_eq!(
        s.token_for_bearer(&value('b'), at(6))
            .unwrap()
            .unwrap()
            .scopes,
        Some(scopes.to_vec())
    );

    let changed = s
        .set_token_role("ci", Role::Viewer, at(7))
        .unwrap()
        .unwrap();
    assert_eq!(changed.role, Role::Viewer);
    assert_eq!(changed.scopes, Some(scopes.to_vec()));

    let renamed = s.rename_token("ci", "ci-2", at(8)).unwrap().unwrap();
    assert_eq!(renamed.name, "ci-2");
    assert_eq!(renamed.scopes, Some(scopes.to_vec()));
    assert_eq!(
        s.token("ci-2").unwrap().unwrap().scopes,
        Some(scopes.to_vec())
    );

    // An unscoped token stays unscoped through the same operations.
    s.create_token("plain", Role::Operator, &value('c'), at(9))
        .unwrap();
    assert_eq!(
        s.rotate_token("plain", &value('d'), None, at(10))
            .unwrap()
            .unwrap()
            .scopes,
        None
    );
    assert_eq!(
        s.set_token_role("plain", Role::Viewer, at(11))
            .unwrap()
            .unwrap()
            .scopes,
        None
    );
    assert_eq!(
        s.rename_token("plain", "plain-2", at(12))
            .unwrap()
            .unwrap()
            .scopes,
        None
    );
}

#[test]
fn project_names_follow_the_token_name_rule() {
    assert!(is_project_name("default"));
    assert!(is_project_name("Team_1-prod"));
    assert!(is_project_name(&"a".repeat(MAX_PROJECT_NAME_LEN)));
    assert!(!is_project_name(""));
    assert!(!is_project_name(&"a".repeat(MAX_PROJECT_NAME_LEN + 1)));
    assert!(!is_project_name("has space"));
    assert!(!is_project_name("dot.name"));
    assert!(!is_project_name("slash/name"));
    assert!(!is_project_name("next\nline"));
}

#[test]
fn a_token_project_list_is_sorted_and_an_unrestricted_token_has_none() {
    let mut s = store();
    let names = ["prod".to_owned(), "team-a".to_owned()];
    let restricted = s
        .create_token_with_limits(
            "ci-prod",
            Role::Operator,
            &value('a'),
            Some(at(3600)),
            TokenLimits {
                scopes: Some(&[Scope::Workflows, Scope::Runs]),
                projects: Some(&names),
            },
            T0,
        )
        .unwrap();
    assert_eq!(
        restricted.projects,
        Some(vec!["prod".to_owned(), "team-a".to_owned()])
    );
    assert_eq!(restricted.scopes, Some(vec![Scope::Runs, Scope::Workflows]));
    assert_eq!(s.token("ci-prod").unwrap(), Some(restricted.clone()));
    assert_eq!(s.tokens().unwrap(), vec![restricted]);
    assert_eq!(
        s.token_for_bearer(&value('a'), T0)
            .unwrap()
            .unwrap()
            .projects,
        Some(vec!["prod".to_owned(), "team-a".to_owned()])
    );

    // A token created without a projects allowlist reaches every project.
    let plain = s
        .create_token("viewer-one", Role::Viewer, &value('b'), T0)
        .unwrap();
    assert_eq!(plain.projects, None);
    assert_eq!(
        s.token_for_bearer(&value('b'), T0)
            .unwrap()
            .unwrap()
            .projects,
        None
    );
}

#[test]
fn empty_repeated_or_invalid_projects_are_refused_without_storing_anything() {
    let mut s = store();
    s.set_actor("cli");
    let empty: [String; 0] = [];
    let repeated = ["prod".to_owned(), "prod".to_owned()];
    let bad = ["has space".to_owned()];
    let too_long = ["a".repeat(MAX_PROJECT_NAME_LEN + 1)];
    for projects in [&empty[..], &repeated[..], &bad[..], &too_long[..]] {
        let e = s
            .create_token_with_limits(
                "ci",
                Role::Operator,
                &value('a'),
                None,
                TokenLimits {
                    scopes: None,
                    projects: Some(projects),
                },
                T0,
            )
            .unwrap_err();
        assert!(matches!(e, StoreError::Invalid(_)), "{e}");
    }
    assert!(s.tokens().unwrap().is_empty());
    assert!(s.token_audit(None, 10).unwrap().is_empty());

    // A refusal stored nothing: the name and value are still free.
    let ok = s
        .create_token_with_limits(
            "ci",
            Role::Operator,
            &value('a'),
            None,
            TokenLimits {
                scopes: None,
                projects: Some(&["prod".to_owned()]),
            },
            T0,
        )
        .unwrap();
    assert_eq!(ok.projects, Some(vec!["prod".to_owned()]));
    assert_eq!(s.token_audit(Some("ci"), 10).unwrap().len(), 1);
}

#[test]
fn rotation_role_change_and_rename_keep_projects() {
    let mut s = store();
    s.set_actor("api");
    let projects = ["prod".to_owned(), "team-a".to_owned()];
    s.create_token_with_limits(
        "ci",
        Role::Operator,
        &value('a'),
        Some(at(3600)),
        TokenLimits {
            scopes: None,
            projects: Some(&projects),
        },
        T0,
    )
    .unwrap();

    s.set_actor("cli");
    let rotated = s
        .rotate_token("ci", &value('b'), None, at(5))
        .unwrap()
        .unwrap();
    assert_eq!(rotated.projects, Some(projects.to_vec()));
    assert_eq!(
        s.token_for_bearer(&value('b'), at(6))
            .unwrap()
            .unwrap()
            .projects,
        Some(projects.to_vec())
    );
    let changed = s
        .set_token_role("ci", Role::Viewer, at(7))
        .unwrap()
        .unwrap();
    assert_eq!(changed.projects, Some(projects.to_vec()));
    let renamed = s.rename_token("ci", "ci-2", at(8)).unwrap().unwrap();
    assert_eq!(renamed.projects, Some(projects.to_vec()));
    assert_eq!(
        s.token("ci-2").unwrap().unwrap().projects,
        Some(projects.to_vec())
    );

    // An unrestricted token stays unrestricted through the same operations.
    s.create_token("plain", Role::Operator, &value('c'), at(9))
        .unwrap();
    assert_eq!(
        s.rotate_token("plain", &value('d'), None, at(10))
            .unwrap()
            .unwrap()
            .projects,
        None
    );
    assert_eq!(
        s.set_token_role("plain", Role::Viewer, at(11))
            .unwrap()
            .unwrap()
            .projects,
        None
    );
    assert_eq!(
        s.rename_token("plain", "plain-2", at(12))
            .unwrap()
            .unwrap()
            .projects,
        None
    );
}

const TEAM_A: &str =
    "version: 1\nname: etl\nproject: team-a\ntasks:\n  a:\n    command: [\"true\"]\n";
const TEAM_B: &str =
    "version: 1\nname: etl\nproject: team-b\ntasks:\n  a:\n    command: [\"true\"]\n";
const PLAIN: &str = "version: 1\nname: etl\ntasks:\n  a:\n    command: [\"true\"]\n";

fn project_run(workflow: &str, snapshot: &str, project: &str, key: &str) -> NewRun {
    NewRun {
        workflow: workflow.into(),
        snapshot: snapshot.into(),
        project: project.into(),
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

#[test]
fn a_run_carries_the_project_of_its_workflow_version() {
    let mut s = store();
    let first = s
        .create_run(&project_run("etl", TEAM_A, "team-a", "k1"), T0)
        .unwrap()
        .run_id()
        .to_owned();
    assert_eq!(s.run_project(&first).unwrap(), Some("team-a".to_owned()));
    assert_eq!(
        s.workflow_project("etl").unwrap(),
        Some("team-a".to_owned())
    );

    // A second run of the same snapshot shares the version and its project.
    let second = s
        .create_run(&project_run("etl", TEAM_A, "team-a", "k2"), at(1))
        .unwrap()
        .run_id()
        .to_owned();
    assert_eq!(s.run_project(&second).unwrap(), Some("team-a".to_owned()));
    let one = s.run(&first).unwrap().unwrap();
    let two = s.run(&second).unwrap().unwrap();
    assert_eq!(one.version_id, two.version_id, "one stored version");

    // A pipeline that sets no project stores `default`.
    let plain = s
        .create_run(&project_run("plain", PLAIN, "default", "k3"), at(2))
        .unwrap()
        .run_id()
        .to_owned();
    assert_eq!(s.run_project(&plain).unwrap(), Some("default".to_owned()));
    assert_eq!(
        s.workflow_project("plain").unwrap(),
        Some("default".to_owned())
    );

    // Unknown names have no project.
    assert_eq!(s.run_project("no-such-run").unwrap(), None);
    assert_eq!(s.workflow_project("no-such-workflow").unwrap(), None);
}

#[test]
fn editing_the_project_mints_a_new_version_and_old_runs_keep_theirs() {
    let mut s = store();
    let old = s
        .create_run(&project_run("etl", TEAM_A, "team-a", "k1"), T0)
        .unwrap()
        .run_id()
        .to_owned();
    let new = s
        .create_run(&project_run("etl", TEAM_B, "team-b", "k2"), at(1))
        .unwrap()
        .run_id()
        .to_owned();
    assert_ne!(
        s.run(&old).unwrap().unwrap().version_id,
        s.run(&new).unwrap().unwrap().version_id,
        "a project edit is a new version"
    );
    assert_eq!(s.run_project(&old).unwrap(), Some("team-a".to_owned()));
    assert_eq!(s.run_project(&new).unwrap(), Some("team-b".to_owned()));
    assert_eq!(
        s.workflow_project("etl").unwrap(),
        Some("team-b".to_owned()),
        "the newest version names the workflow's project"
    );
}

#[test]
fn a_schedule_and_a_dataset_trigger_store_the_project_of_their_version() {
    let mut s = store();
    let schedule = s
        .upsert_schedule(
            &ScheduleDef {
                workflow: "etl".into(),
                snapshot: TEAM_A.into(),
                project: "team-a".into(),
                cron: "0 * * * *".into(),
                timezone: "UTC".into(),
                catchup: false,
                start_date: None,
                cursor: None,
            },
            T0,
        )
        .unwrap();
    assert_eq!(
        s.workflow_project("etl").unwrap(),
        Some("team-a".to_owned())
    );
    let run = s
        .create_run(
            &NewRun {
                trigger: Trigger::Schedule,
                run_key: "schedule:x".into(),
                ..project_run("etl", TEAM_A, "team-a", "ignored")
            },
            at(1),
        )
        .unwrap();
    assert_eq!(
        s.run(run.run_id()).unwrap().unwrap().version_id,
        schedule.version_id
    );
    assert_eq!(
        s.run_project(run.run_id()).unwrap(),
        Some("team-a".to_owned())
    );

    s.upsert_consumer(
        &ConsumerDef {
            workflow: "etl-ds".into(),
            snapshot: TEAM_B.into(),
            project: "team-b".into(),
            datasets: vec!["orders".into()],
            mode: ConsumeMode::All,
        },
        T0,
    )
    .unwrap();
    assert_eq!(
        s.workflow_project("etl-ds").unwrap(),
        Some("team-b".to_owned())
    );
}
