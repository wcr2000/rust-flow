//! RF-116: secret and variable references in task `env`.
//! See specs/RF-116-secrets-and-variables.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_dag::{
    DiagnosticKind as K, Diagnostics, EnvValue, K8sSecretRef, MAX_K8S_SECRET_KEY_LEN,
    MAX_K8S_SECRET_NAME_LEN, MAX_SECRET_FIELD_LEN, MAX_SECRET_NAME_LEN, MAX_SECRET_PROVIDER_LEN,
    MAX_VARIABLE_NAME_LEN, SecretRef, load_pipeline,
};

fn errors(yaml: &str) -> Diagnostics {
    match load_pipeline(yaml) {
        Ok(spec) => panic!("expected diagnostics, decoded {spec:?}"),
        Err(d) => d,
    }
}

fn assert_has(d: &Diagnostics, kind: K, path: &str) {
    assert!(
        d.iter().any(|x| x.kind == kind && x.path == path),
        "expected {kind:?} at `{path}`, got:\n{d}"
    );
}

/// A pipeline whose single task `t` has `env` lines `lines` indented under it.
fn pipeline(lines: &str) -> String {
    format!("version: 1\nname: p\ntasks:\n  t:\n    command: [run]\n    env:\n{lines}")
}

fn secret_ref(provider: &str, name: &str, field: Option<&str>) -> EnvValue {
    EnvValue::Secret(SecretRef {
        provider: provider.into(),
        name: name.into(),
        field: field.map(Into::into),
    })
}

#[test]
fn secret_and_variable_references_decode() {
    let spec = load_pipeline(&pipeline(
        "      PLAIN: literal\n      \
         FROM: { from_env: HOST_VAR }\n      \
         DB: { secret: \"env:DB_PASSWORD\" }\n      \
         CREDS: { secret: \"file:db/creds#password\" }\n      \
         ENDPOINT: { variable: api_endpoint }\n",
    ))
    .unwrap();
    let env = &spec.tasks["t"].env;
    assert_eq!(env["PLAIN"], EnvValue::Literal("literal".into()));
    assert_eq!(env["FROM"], EnvValue::FromEnv("HOST_VAR".into()));
    assert_eq!(env["DB"], secret_ref("env", "DB_PASSWORD", None));
    assert_eq!(
        env["CREDS"],
        secret_ref("file", "db/creds", Some("password"))
    );
    assert_eq!(env["ENDPOINT"], EnvValue::Variable("api_endpoint".into()));
}

#[test]
fn provider_name_and_field_grammars_accept_their_limits() {
    let provider = "a".repeat(MAX_SECRET_PROVIDER_LEN);
    let name = "n".repeat(MAX_SECRET_NAME_LEN);
    let field = "f".repeat(MAX_SECRET_FIELD_LEN);
    let variable = "v".repeat(MAX_VARIABLE_NAME_LEN);
    let spec = load_pipeline(&pipeline(&format!(
        "      A: {{ secret: \"{provider}:{name}\" }}\n      \
         B: {{ secret: \"command:name#field\" }}\n      \
         C: {{ secret: \"file:name#{field}\" }}\n      \
         D: {{ variable: \"{variable}\" }}\n"
    )))
    .unwrap();
    let env = &spec.tasks["t"].env;
    assert_eq!(env["A"], secret_ref(&provider, &name, None));
    assert_eq!(env["B"], secret_ref("command", "name", Some("field")));
    assert_eq!(env["C"], secret_ref("file", "name", Some(&field)));
    assert_eq!(env["D"], EnvValue::Variable(variable));
}

#[test]
fn secret_names_allow_paths_and_dots() {
    let spec = load_pipeline(&pipeline(
        "      A: { secret: \"vault-prod:prod/db/password\" }\n      \
         B: { secret: \"aws_1:app.2026/key#value-1\" }\n",
    ))
    .unwrap();
    let env = &spec.tasks["t"].env;
    assert_eq!(env["A"], secret_ref("vault-prod", "prod/db/password", None));
    assert_eq!(
        env["B"],
        secret_ref("aws_1", "app.2026/key", Some("value-1"))
    );
}

#[test]
fn malformed_secret_references_are_rejected() {
    let long_provider = "a".repeat(MAX_SECRET_PROVIDER_LEN + 1);
    let long_name = "n".repeat(MAX_SECRET_NAME_LEN + 1);
    let long_field = "f".repeat(MAX_SECRET_FIELD_LEN + 1);
    let yaml = pipeline(&format!(
        "      NOCOLON: {{ secret: \"just_a_name\" }}\n      \
         UPPER: {{ secret: \"ENV:name\" }}\n      \
         DIGIT: {{ secret: \"1env:name\" }}\n      \
         NONAME: {{ secret: \"env:\" }}\n      \
         EMPTYFIELD: {{ secret: \"env:name#\" }}\n      \
         BADNAME: {{ secret: \"env:has space\" }}\n      \
         BADFIELD: {{ secret: \"env:name#a b\" }}\n      \
         TWOCOLONS: {{ secret: \"env:name:more\" }}\n      \
         LONGPROVIDER: {{ secret: \"{long_provider}:name\" }}\n      \
         LONGNAME: {{ secret: \"env:{long_name}\" }}\n      \
         LONGFIELD: {{ secret: \"env:name#{long_field}\" }}\n      \
         EMPTY: {{ secret: \"\" }}\n"
    ));
    let d = errors(&yaml);
    for key in [
        "NOCOLON",
        "UPPER",
        "DIGIT",
        "NONAME",
        "EMPTYFIELD",
        "BADNAME",
        "BADFIELD",
        "TWOCOLONS",
        "LONGPROVIDER",
        "LONGNAME",
        "LONGFIELD",
        "EMPTY",
    ] {
        assert_has(&d, K::InvalidValue, &format!("tasks.t.env.{key}.secret"));
    }
}

#[test]
fn malformed_variable_names_are_rejected() {
    let long = "v".repeat(MAX_VARIABLE_NAME_LEN + 1);
    let yaml = pipeline(&format!(
        "      SPACE: {{ variable: \"has space\" }}\n      \
         DOT: {{ variable: \"a.b\" }}\n      \
         EMPTY: {{ variable: \"\" }}\n      \
         LONG: {{ variable: \"{long}\" }}\n"
    ));
    let d = errors(&yaml);
    for key in ["SPACE", "DOT", "EMPTY", "LONG"] {
        assert_has(&d, K::InvalidValue, &format!("tasks.t.env.{key}.variable"));
    }
}

#[test]
fn wrong_types_are_reported_at_the_reference_key() {
    let yaml = pipeline(
        "      NUM: { secret: 3 }\n      \
         MAP: { variable: { name: x } }\n      \
         LIST: { secret: [env, name] }\n",
    );
    let d = errors(&yaml);
    assert_has(&d, K::InvalidType, "tasks.t.env.NUM.secret");
    assert_has(&d, K::InvalidType, "tasks.t.env.MAP.variable");
    assert_has(&d, K::InvalidType, "tasks.t.env.LIST.secret");
}

#[test]
fn references_must_be_given_exactly_one() {
    let yaml = pipeline(
        "      EMPTY: {}\n      \
         TWO: { from_env: A, secret: \"env:B\" }\n      \
         SECRET_AND_VAR: { secret: \"env:A\", variable: B }\n      \
         EXTRA: { secret: \"env:A\", default: x }\n",
    );
    let d = errors(&yaml);
    assert_has(&d, K::MissingField, "tasks.t.env.EMPTY");
    assert_has(&d, K::InvalidValue, "tasks.t.env.TWO");
    assert_has(&d, K::InvalidValue, "tasks.t.env.SECRET_AND_VAR");
    assert_has(&d, K::UnknownField, "tasks.t.env.EXTRA.default");
    assert!(
        !d.iter()
            .any(|x| x.path.starts_with("tasks.t.env.EXTRA.secret")),
        "{d}"
    );
}

fn k8s_secret_ref(name: &str, key: &str) -> EnvValue {
    EnvValue::K8sSecret(K8sSecretRef {
        name: name.into(),
        key: key.into(),
    })
}

#[test]
fn kubernetes_secret_references_decode() {
    let spec = load_pipeline(&pipeline(
        "      DB_PASSWORD: { k8s_secret: \"db-creds#password\" }\n      \
         TLS: { k8s_secret: \"app.2026-db#tls.crt\" }\n      \
         SHORT: { k8s_secret: \"a#k\" }\n",
    ))
    .unwrap();
    let env = &spec.tasks["t"].env;
    assert_eq!(env["DB_PASSWORD"], k8s_secret_ref("db-creds", "password"));
    assert_eq!(env["TLS"], k8s_secret_ref("app.2026-db", "tls.crt"));
    assert_eq!(env["SHORT"], k8s_secret_ref("a", "k"));
}

#[test]
fn malformed_kubernetes_secret_references_are_rejected() {
    let long_name = "a".repeat(MAX_K8S_SECRET_NAME_LEN + 1);
    let long_key = "k".repeat(MAX_K8S_SECRET_KEY_LEN + 1);
    let yaml = pipeline(&format!(
        "      NOKEY: {{ k8s_secret: \"db-creds\" }}\n      \
         UPPER: {{ k8s_secret: \"DB-Creds#password\" }}\n      \
         DASHSTART: {{ k8s_secret: \"-db#password\" }}\n      \
         EMPTYNAME: {{ k8s_secret: \"#password\" }}\n      \
         EMPTYKEY: {{ k8s_secret: \"db-creds#\" }}\n      \
         TWOHASH: {{ k8s_secret: \"db#pass#word\" }}\n      \
         BADKEY: {{ k8s_secret: \"db-creds#pass word\" }}\n      \
         LONGNAME: {{ k8s_secret: \"{long_name}#password\" }}\n      \
         LONGKEY: {{ k8s_secret: \"db-creds#{long_key}\" }}\n      \
         EMPTY: {{ k8s_secret: \"\" }}\n"
    ));
    let d = errors(&yaml);
    for key in [
        "NOKEY",
        "UPPER",
        "DASHSTART",
        "EMPTYNAME",
        "EMPTYKEY",
        "TWOHASH",
        "BADKEY",
        "LONGNAME",
        "LONGKEY",
        "EMPTY",
    ] {
        assert_has(
            &d,
            K::InvalidValue,
            &format!("tasks.t.env.{key}.k8s_secret"),
        );
    }
}

#[test]
fn a_kubernetes_secret_reference_combines_with_no_other_key() {
    let yaml = pipeline(
        "      BOTH: { k8s_secret: \"db-creds#password\", secret: \"env:B\" }\n      \
         WRONG: { k8s_secret: 3 }\n",
    );
    let d = errors(&yaml);
    assert_has(&d, K::InvalidValue, "tasks.t.env.BOTH");
    assert_has(&d, K::InvalidType, "tasks.t.env.WRONG.k8s_secret");
}
