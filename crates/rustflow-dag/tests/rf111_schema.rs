//! RF-111/RF-119: parameter declarations and placeholders in the schema.
//! See specs/RF-111-outputs-and-params.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_dag::{DiagnosticKind as K, Diagnostics, ParamType, ParamValue, load_pipeline};

fn errors(yaml: &str) -> Diagnostics {
    match load_pipeline(yaml) {
        Ok(spec) => panic!("expected diagnostics, decoded {spec:?}"),
        Err(d) => d,
    }
}

fn has(d: &Diagnostics, kind: K, path: &str) -> bool {
    d.iter().any(|x| x.kind == kind && x.path == path)
}

#[test]
fn parameters_decode_with_types_and_bounds() {
    let spec = load_pipeline(
        r#"
version: 1
name: p
params:
  date: { type: string, default: today }
  batch: { type: integer, default: 500, min: 1, max: 10000 }
  ratio: { type: number, default: 0.5, max: 1 }
  mode: { type: string, default: full, allowed: [full, incremental] }
  dry: { type: boolean, default: false }
tasks:
  a:
    command: ["run", "--date=${params.date}", "${params.batch}", "${run.id}"]
    env:
      MODE: "${params.mode}"
      HOME_TOO: "${HOME}"
"#,
    )
    .unwrap();
    assert_eq!(spec.params.len(), 5);
    let batch = &spec.params["batch"];
    assert_eq!(batch.ty, ParamType::Integer);
    assert_eq!(batch.default, ParamValue::Int(500));
    assert!(batch.check(&ParamValue::Int(0)).is_err());
    assert!(batch.check(&ParamValue::Int(10_000)).is_ok());
    let ratio = &spec.params["ratio"];
    assert_eq!(ratio.default, ParamValue::Num("0.5".into()));
    assert!(ratio.check(&ParamValue::Num("1.5".into())).is_err());
    let mode = &spec.params["mode"];
    assert!(mode.check(&ParamValue::Str("other".into())).is_err());
    assert!(mode.check(&ParamValue::Str("incremental".into())).is_ok());
    assert_eq!(spec.params["dry"].default, ParamValue::Bool(false));
}

#[test]
fn bad_parameter_declarations_are_reported() {
    let d = errors(
        r#"
version: 1
name: p
params:
  a: { type: integer, default: "x" }
  b: { type: colour, default: red }
  c: { type: string }
  d: { type: string, default: s, min: 1 }
  e: { type: integer, default: 0, min: 1 }
  f: { type: string, default: z, allowed: [x, y] }
  g: { type: string, default: s, extra: 1 }
  "bad name": { type: string, default: s }
  h: { type: string, default: s, allowed: [] }
tasks:
  t:
    command: ["x"]
"#,
    );
    assert!(has(&d, K::InvalidType, "params.a.default"), "{d}");
    assert!(has(&d, K::InvalidValue, "params.b.type"), "{d}");
    assert!(has(&d, K::MissingField, "params.c.default"), "{d}");
    assert!(has(&d, K::InvalidValue, "params.d.min"), "{d}");
    assert!(has(&d, K::InvalidValue, "params.e.default"), "{d}");
    assert!(has(&d, K::InvalidValue, "params.f.default"), "{d}");
    assert!(has(&d, K::UnknownField, "params.g.extra"), "{d}");
    assert!(has(&d, K::InvalidValue, "params.bad name"), "{d}");
    assert!(has(&d, K::InvalidType, "params.h.allowed"), "{d}");
}

#[test]
fn placeholders_are_checked_against_params_and_upstream() {
    let d = errors(
        r#"
version: 1
name: p
params:
  known: { type: string, default: k }
tasks:
  a:
    command: ["x"]
  b:
    command: ["x", "${params.unknown}", "${output.c}", "${run.nope}"]
    depends_on: [a]
    env:
      OK: "${output.a.count}"
      BAD: "${output.c.n}"
  c:
    command: ["x", "${params.known}", "${output.a}"]
"#,
    );
    assert!(has(&d, K::InvalidValue, "tasks.b.command[1]"), "{d}");
    assert!(has(&d, K::InvalidValue, "tasks.b.command[2]"), "{d}");
    assert!(has(&d, K::InvalidValue, "tasks.b.command[3]"), "{d}");
    assert!(has(&d, K::InvalidValue, "tasks.b.env.BAD"), "{d}");
    assert!(!has(&d, K::InvalidValue, "tasks.b.env.OK"), "{d}");
    // c reads a's output without depending on it.
    assert!(has(&d, K::InvalidValue, "tasks.c.command[2]"), "{d}");
    assert!(!has(&d, K::InvalidValue, "tasks.c.command[1]"), "{d}");
}

#[test]
fn reserved_environment_names_are_refused() {
    let d = errors(
        "version: 1\nname: p\ntasks:\n  a:\n    command: [\"x\"]\n    env:\n      RUSTFLOW_OUTPUT_FILE: /tmp/x\n",
    );
    assert!(
        has(&d, K::InvalidValue, "tasks.a.env.RUSTFLOW_OUTPUT_FILE"),
        "{d}"
    );
}

#[test]
fn shell_syntax_is_not_a_placeholder() {
    let spec = load_pipeline(
        "version: 1\nname: p\ntasks:\n  a:\n    command: [sh, -c, 'echo ${HOME} ${X%%-*} $${params} $$']\n",
    )
    .unwrap();
    assert_eq!(
        spec.tasks["a"].command[2],
        "echo ${HOME} ${X%%-*} $${params} $$"
    );
}
