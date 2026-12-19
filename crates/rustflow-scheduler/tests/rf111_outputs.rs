//! RF-111/RF-119: task outputs and run parameters through the runner.
//! See specs/RF-111-outputs-and-params.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::{Duration, Instant};

use rustflow_core::{AttemptState, Clock, Json, RunState, SystemClock, TaskState, UnixMillis};
use rustflow_dag::load_pipeline;
use rustflow_scheduler::{
    ParamInput, Runner, RunnerConfig, SchedulerError, create_manual_run_with_params,
    effective_params, params_from_json, params_from_text,
};
use rustflow_storage::{LogStream, Store, StoreError};

fn now() -> UnixMillis {
    SystemClock.now()
}

fn drive(store: &mut Store, run_id: &str) -> RunState {
    let mut runner = Runner::new(RunnerConfig {
        parallel: 2,
        env_lookup: |name| (name == "RF111_SECRET").then(|| "hunter2-secret-value".to_owned()),
        ..RunnerConfig::default()
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        runner.step(store, now()).unwrap();
        let state = store.run(run_id).unwrap().unwrap().state;
        if (state.is_terminal() || state == RunState::NeedsReview) && runner.active() == 0 {
            return state;
        }
        assert!(Instant::now() < deadline, "run still {state}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn start(store: &mut Store, pipeline: &str, params: ParamInput<'_>) -> String {
    create_manual_run_with_params(store, pipeline, None, params, now())
        .unwrap()
        .run_id()
        .to_owned()
}

fn logs(store: &Store, run_id: &str, task: &str) -> (String, String) {
    let attempt = store
        .attempts(run_id)
        .unwrap()
        .into_iter()
        .rfind(|a| a.task_id == task)
        .expect("attempt");
    let mut out = (String::new(), String::new());
    for c in store.logs(attempt.attempt_id, None, 1000).unwrap() {
        let s = String::from_utf8_lossy(&c.data).into_owned();
        match c.stream {
            LogStream::Stdout => out.0.push_str(&s),
            LogStream::System => out.1.push_str(&s),
            LogStream::Stderr => {}
        }
    }
    out
}

const FLOW: &str = r#"
version: 1
name: flow
params:
  who: { type: string, default: world }
  n: { type: integer, default: 2 }
tasks:
  extract:
    command:
      - sh
      - -c
      - 'printf "{\"count\": 3, \"items\": [\"a\", \"b\"], \"meta\": {\"id\": \"%s\"}}" "$RUSTFLOW_TASK_ID" > "$RUSTFLOW_OUTPUT_FILE"'
  report:
    depends_on: [extract]
    command: [sh, -c, 'echo "count=$COUNT first=$1 all=$2 who=$3 n=$4 run=$5 attempt=$RUSTFLOW_ATTEMPT"', x,
              "${output.extract.items.0}", "${output.extract}", "${params.who}", "${params.n}", "${run.id}"]
    env:
      COUNT: "${output.extract.count}"
"#;

#[test]
fn outputs_flow_downstream_with_params_and_run_fields() {
    let mut store = Store::open_in_memory().unwrap();
    let pairs = vec![("who".to_owned(), "team".to_owned())];
    let run = start(&mut store, FLOW, ParamInput::Text(&pairs));
    assert_eq!(drive(&mut store, &run), RunState::Succeeded);

    let out = store
        .output(&run, "extract")
        .unwrap()
        .expect("output stored");
    assert_eq!(
        out.value,
        r#"{"count":3,"items":["a","b"],"meta":{"id":"extract"}}"#
    );
    assert!(
        store.output(&run, "report").unwrap().is_none(),
        "no file, no output"
    );

    let (stdout, _) = logs(&store, &run, "report");
    assert!(stdout.contains("count=3 first=a"), "{stdout}");
    assert!(
        stdout.contains(r#"all={"count":3,"items":["a","b"],"meta":{"id":"extract"}}"#),
        "{stdout}"
    );
    assert!(stdout.contains("who=team n=2"), "{stdout}");
    assert!(stdout.contains(&format!("run={run}")), "{stdout}");
    assert!(stdout.contains("attempt=1"), "{stdout}");

    let r = store.run(&run).unwrap().unwrap();
    assert_eq!(r.params.as_deref(), Some(r#"{"n":2,"who":"team"}"#));
}

#[test]
fn bad_outputs_fail_the_attempt_and_retry() {
    for (body, why) in [("not json", "not JSON"), ("{\"a\":1,\"a\":2}", "not JSON")] {
        let pipeline = format!(
            "version: 1\nname: bad\ntasks:\n  t:\n    max_attempts: 2\n    retry_delay_seconds: 0\n    command: [sh, -c, 'printf %s \"$0\" > \"$RUSTFLOW_OUTPUT_FILE\"', '{body}']\n"
        );
        let mut store = Store::open_in_memory().unwrap();
        let run = start(&mut store, &pipeline, ParamInput::None);
        assert_eq!(drive(&mut store, &run), RunState::Failed, "{body}");
        let attempts = store.attempts(&run).unwrap();
        assert_eq!(attempts.len(), 2, "retried");
        for a in &attempts {
            assert_eq!(a.state, AttemptState::Failed);
            assert_eq!(a.exit_code, Some(0));
            assert!(
                a.error.as_deref().is_some_and(|e| e.contains(why)),
                "{:?}",
                a.error
            );
        }
        assert!(logs(&store, &run, "t").1.contains(why));
        assert!(store.output(&run, "t").unwrap().is_none());
    }
}

#[test]
fn an_oversized_output_is_refused() {
    let pipeline = "version: 1\nname: big\ntasks:\n  t:\n    command: [sh, -c, 'head -c 70000 /dev/zero | tr \"\\\\0\" a | sed \"s/^/\\\"/;s/$/\\\"/\" > \"$RUSTFLOW_OUTPUT_FILE\"']\n";
    let mut store = Store::open_in_memory().unwrap();
    let run = start(&mut store, pipeline, ParamInput::None);
    assert_eq!(drive(&mut store, &run), RunState::Failed);
    let a = store.attempts(&run).unwrap().pop().unwrap();
    assert!(
        a.error
            .as_deref()
            .is_some_and(|e| e.contains("larger than 65536")),
        "{:?}",
        a.error
    );
}

#[test]
fn only_the_succeeding_attempt_keeps_its_output() {
    // Attempt 1 writes an output and exits 1; attempt 2 writes another and succeeds.
    let pipeline = "version: 1\nname: retry\ntasks:\n  t:\n    max_attempts: 2\n    retry_delay_seconds: 0\n    command: [sh, -c, 'echo \"{\\\"attempt\\\": $RUSTFLOW_ATTEMPT}\" > \"$RUSTFLOW_OUTPUT_FILE\"; test \"$RUSTFLOW_ATTEMPT\" = 2']\n";
    let mut store = Store::open_in_memory().unwrap();
    let run = start(&mut store, pipeline, ParamInput::None);
    assert_eq!(drive(&mut store, &run), RunState::Succeeded);
    let out = store.output(&run, "t").unwrap().unwrap();
    assert_eq!(out.value, r#"{"attempt":2}"#);
    let attempts = store.attempts(&run).unwrap();
    assert_eq!(out.attempt_id, attempts[1].attempt_id);
}

#[test]
fn a_missing_output_path_stops_the_task_before_it_starts() {
    let pipeline = "version: 1\nname: miss\ntasks:\n  a:\n    command: [sh, -c, 'echo \"{\\\"x\\\":1}\" > \"$RUSTFLOW_OUTPUT_FILE\"']\n  b:\n    depends_on: [a]\n    command: [echo, '${output.a.y}']\n";
    let mut store = Store::open_in_memory().unwrap();
    let run = start(&mut store, pipeline, ParamInput::None);
    assert_eq!(drive(&mut store, &run), RunState::Failed);
    let b = store
        .attempts(&run)
        .unwrap()
        .into_iter()
        .find(|a| a.task_id == "b")
        .unwrap();
    assert!(
        b.error
            .as_deref()
            .is_some_and(|e| e.contains("no value at `y`")),
        "{:?}",
        b.error
    );
    assert_eq!(b.exit_code, None, "never started");
}

#[test]
fn an_upstream_without_output_renders_empty() {
    let pipeline = "version: 1\nname: none\ntasks:\n  a:\n    command: [sh, -c, 'exit 1']\n  b:\n    depends_on: [a]\n    trigger_rule: all_done\n    command: [sh, -c, 'echo \"[$0]\"', '${output.a.anything}']\n";
    let mut store = Store::open_in_memory().unwrap();
    let run = start(&mut store, pipeline, ParamInput::None);
    drive(&mut store, &run);
    assert_eq!(
        store.task(&run, "b").unwrap().unwrap().state,
        TaskState::Succeeded
    );
    assert!(logs(&store, &run, "b").0.contains("[]"));
}

#[test]
fn redaction_keeps_outputs_valid_and_finds_escaped_secrets() {
    // Keys that look sensitive keep their numbers and booleans; the secret
    // is found even when written with JSON escapes (\u0068 is `h`).
    let pipeline = r#"
version: 1
name: red
tasks:
  t:
    command:
      - sh
      - -c
      - 'printf "%s" "{\"token_count\": 42, \"has_password\": true, \"tokens\": [\"a\"], \"s\": \"\\u0068unter2-secret-value\"}" > "$RUSTFLOW_OUTPUT_FILE"'
    env:
      S: {from_env: RF111_SECRET}
"#;
    let mut store = Store::open_in_memory().unwrap();
    let run = start(&mut store, pipeline, ParamInput::None);
    assert_eq!(drive(&mut store, &run), RunState::Succeeded);
    let out = store.output(&run, "t").unwrap().unwrap();
    let v = Json::parse(&out.value).unwrap();
    assert_eq!(
        v.get("token_count").and_then(Json::as_i64),
        Some(42),
        "{}",
        out.value
    );
    assert_eq!(v.get("has_password"), Some(&Json::Bool(true)));
    assert!(!out.value.contains("hunter2"), "{}", out.value);
}

#[test]
fn a_fifo_at_the_output_path_is_refused_without_blocking() {
    let pipeline = "version: 1\nname: fifo\ntasks:\n  t:\n    command: [sh, -c, 'mkfifo \"$RUSTFLOW_OUTPUT_FILE\"']\n";
    let mut store = Store::open_in_memory().unwrap();
    let run = start(&mut store, pipeline, ParamInput::None);
    assert_eq!(drive(&mut store, &run), RunState::Failed);
    let a = store.attempts(&run).unwrap().pop().unwrap();
    assert!(
        a.error
            .as_deref()
            .is_some_and(|e| e.contains("not a regular file")),
        "{:?}",
        a.error
    );
}

#[test]
fn shutdown_keeps_the_output_of_a_finished_process() {
    let pipeline = "version: 1\nname: sd\ntasks:\n  t:\n    command: [sh, -c, 'echo \"{\\\"done\\\": 1}\" > \"$RUSTFLOW_OUTPUT_FILE\"']\n";
    let mut store = Store::open_in_memory().unwrap();
    let run = start(&mut store, pipeline, ParamInput::None);
    let mut runner = Runner::new(RunnerConfig::default());
    runner.step(&mut store, now()).unwrap();
    // Let the process finish, then shut down before the next step collects it.
    std::thread::sleep(Duration::from_millis(500));
    runner.shutdown(&mut store, now()).unwrap();
    assert_eq!(
        store.task(&run, "t").unwrap().unwrap().state,
        TaskState::Succeeded
    );
    assert_eq!(
        store.output(&run, "t").unwrap().unwrap().value,
        r#"{"done":1}"#
    );
}

#[test]
fn dotted_task_ids_are_read_by_the_longest_dependency() {
    let pipeline = r#"
version: 1
name: dots
tasks:
  a:
    command: [sh, -c, 'echo "{\"b\": {\"k\": \"from-a\"}}" > "$RUSTFLOW_OUTPUT_FILE"']
  a.b:
    command: [sh, -c, 'echo "{\"k\": \"from-a.b\"}" > "$RUSTFLOW_OUTPUT_FILE"']
  c:
    depends_on: [a, a.b]
    command: [echo, "${output.a.b.k}"]
"#;
    let mut store = Store::open_in_memory().unwrap();
    let run = start(&mut store, pipeline, ParamInput::None);
    assert_eq!(drive(&mut store, &run), RunState::Succeeded);
    assert!(logs(&store, &run, "c").0.contains("from-a.b"));
}

#[test]
fn secrets_are_redacted_from_outputs() {
    let pipeline = "version: 1\nname: sec\ntasks:\n  t:\n    command: [sh, -c, 'printf \"{\\\"k\\\":\\\"%s\\\"}\" \"$S\" > \"$RUSTFLOW_OUTPUT_FILE\"']\n    env:\n      S: {from_env: RF111_SECRET}\n";
    let mut store = Store::open_in_memory().unwrap();
    let run = start(&mut store, pipeline, ParamInput::None);
    assert_eq!(drive(&mut store, &run), RunState::Succeeded);
    let out = store.output(&run, "t").unwrap().unwrap();
    assert!(!out.value.contains("hunter2"), "{}", out.value);
    assert!(Json::parse(&out.value).is_ok());
}

// ---------------------------------------------------------------- params

const P: &str = r#"
version: 1
name: p
params:
  s: { type: string, default: a, allowed: [a, b] }
  i: { type: integer, default: 1, min: 0, max: 10 }
  f: { type: number, default: 0.5 }
  b: { type: boolean, default: false }
tasks:
  t:
    command: ["true"]
"#;

#[test]
fn json_and_text_parameters_are_checked_by_type() {
    let spec = load_pipeline(P).unwrap();
    let j = |t: &str| params_from_json(&spec, &Json::parse(t).unwrap());
    assert_eq!(j("{}"), Ok(None), "defaults are stored as nothing");
    assert_eq!(
        j(r#"{"f":0.50,"i":1.0}"#),
        Ok(None),
        "numbers compare canonically"
    );
    assert_eq!(j(r#"{"f":5e-1,"i":1e0}"#), Ok(None));
    assert_eq!(j(r#"{"i":1,"s":"a"}"#), Ok(None), "explicit defaults too");
    assert_eq!(
        j(r#"{"i":3,"b":true}"#),
        Ok(Some(r#"{"b":true,"f":0.5,"i":3,"s":"a"}"#.to_owned()))
    );
    assert!(j(r#"{"i":"3"}"#).unwrap_err().contains("must be integer"));
    assert!(j(r#"{"i":1.5}"#).is_err());
    assert!(j(r#"{"s":"a\u0000"}"#).is_err(), "NUL is refused");
    assert!(j(r#"{"i":11}"#).unwrap_err().contains("at most 10"));
    assert!(j(r#"{"s":"c"}"#).unwrap_err().contains("one of"));
    assert!(j(r#"{"x":1}"#).unwrap_err().contains("not declared"));
    assert!(j("[]").is_err());

    let t = |pairs: &[(&str, &str)]| {
        let v: Vec<(String, String)> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        params_from_text(&spec, &v)
    };
    assert_eq!(
        t(&[("i", "7"), ("b", "true"), ("f", "2.25"), ("s", "b")]),
        Ok(Some(r#"{"b":true,"f":2.25,"i":7,"s":"b"}"#.to_owned()))
    );
    assert!(t(&[("b", "yes")]).is_err());
    assert!(t(&[("i", "x")]).is_err());
    assert!(
        t(&[("i", "1"), ("i", "2")])
            .unwrap_err()
            .contains("more than once")
    );

    let eff = effective_params(&spec, Some(r#"{"i":7}"#));
    assert_eq!(eff["i"].to_text(), "7");
    assert_eq!(eff["s"].to_text(), "a");
}

#[test]
fn the_same_key_with_other_parameters_is_a_conflict() {
    let mut store = Store::open_in_memory().unwrap();
    let a = vec![("i".to_owned(), "2".to_owned())];
    let b = vec![("i".to_owned(), "3".to_owned())];
    let first =
        create_manual_run_with_params(&mut store, P, Some("k"), ParamInput::Text(&a), now())
            .unwrap();
    let again =
        create_manual_run_with_params(&mut store, P, Some("k"), ParamInput::Text(&a), now())
            .unwrap();
    assert_eq!(first.run_id(), again.run_id());
    match create_manual_run_with_params(&mut store, P, Some("k"), ParamInput::Text(&b), now()) {
        Err(SchedulerError::Store(StoreError::Conflict(m))) => {
            assert!(m.contains("different parameters"), "{m}");
        }
        other => panic!("expected a conflict, got {other:?}"),
    }
    match create_manual_run_with_params(
        &mut store,
        P,
        None,
        ParamInput::Text(&[("zz".to_owned(), "1".to_owned())]),
        now(),
    ) {
        Err(SchedulerError::InvalidParams(m)) => assert!(m.contains("zz")),
        other => panic!("expected invalid params, got {other:?}"),
    }
}
