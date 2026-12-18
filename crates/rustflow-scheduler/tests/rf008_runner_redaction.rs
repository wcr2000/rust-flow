//! RF-008: the runner redacts output before storing it.
//! See specs/RF-008-logs-and-dashboard.md, section Redaction.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::{Duration, Instant};

use rustflow_core::{Clock, RunState, SystemClock};
use rustflow_scheduler::{Runner, RunnerConfig, create_manual_run};
use rustflow_storage::{LogStream, Store};

const SECRET: &str = "sup3r-secret-value";

fn lookup(name: &str) -> Option<String> {
    match name {
        "RF8_SECRET" => Some(SECRET.to_owned()),
        "RF8_SHORT" => Some("abc".to_owned()),
        _ => None,
    }
}

fn now() -> rustflow_core::UnixMillis {
    SystemClock.now()
}

fn drive(runner: &mut Runner, store: &mut Store, run_id: &str) -> RunState {
    let deadline = Instant::now() + Duration::from_secs(20);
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

fn streams(store: &Store, run_id: &str) -> (String, String, String) {
    let attempt = store.attempts(run_id).unwrap().pop().unwrap();
    let mut out = (String::new(), String::new(), String::new());
    for c in store.logs(attempt.attempt_id, None, 1000).unwrap() {
        let s = String::from_utf8_lossy(&c.data).into_owned();
        match c.stream {
            LogStream::Stdout => out.0.push_str(&s),
            LogStream::Stderr => out.1.push_str(&s),
            LogStream::System => out.2.push_str(&s),
        }
    }
    out
}

const PIPELINE: &str = r#"version: 1
name: red
tasks:
  t:
    command:
      - sh
      - -c
      - |
        printf 'pre %s-' "${SECRET%%-*}"; sleep 0.3; printf '%s post\n' "${SECRET#*-}"
        echo "token=abc" >&2
        echo "plain $PLAIN short $SHORT"
        printf 'tail %s' "$SECRET"
    env:
      SECRET: {from_env: RF8_SECRET}
      SHORT: {from_env: RF8_SHORT}
      PLAIN: literal-value
"#;

#[test]
fn from_env_values_and_patterns_are_redacted_before_storing() {
    let mut store = Store::open_in_memory().unwrap();
    let run_id = create_manual_run(&mut store, PIPELINE, None, now())
        .unwrap()
        .run_id()
        .to_owned();
    let mut runner = Runner::new(RunnerConfig {
        parallel: 1,
        env_lookup: lookup,
        ..RunnerConfig::default()
    });
    assert_eq!(drive(&mut runner, &mut store, &run_id), RunState::Succeeded);
    let (out, err, system) = streams(&store, &run_id);
    assert_eq!(
        out,
        "pre [REDACTED] post\nplain literal-value short abc\ntail [REDACTED]"
    );
    assert_eq!(err, "token=[REDACTED]\n");
    assert_eq!(system, "");
    // Nothing anywhere in the store holds the secret.
    for a in store.attempts(&run_id).unwrap() {
        for c in store.logs(a.attempt_id, None, 1000).unwrap() {
            assert!(!String::from_utf8_lossy(&c.data).contains(SECRET));
        }
    }
}

#[test]
fn output_past_the_cap_keeps_its_marker_after_the_held_line() {
    let mut store = Store::open_in_memory().unwrap();
    // 1.5 MiB on one line, then the process ends: the cap is 1 MiB.
    let p = "version: 1\nname: big\ntasks:\n  t:\n    command: [sh, -c, 'head -c 1572864 /dev/zero | tr \"\\0\" a']\n";
    let run_id = create_manual_run(&mut store, p, None, now())
        .unwrap()
        .run_id()
        .to_owned();
    let mut runner = Runner::new(RunnerConfig {
        parallel: 1,
        ..RunnerConfig::default()
    });
    assert_eq!(drive(&mut runner, &mut store, &run_id), RunState::Succeeded);
    let attempt = store.attempts(&run_id).unwrap().pop().unwrap();
    let chunks = store.logs(attempt.attempt_id, None, 10_000).unwrap();
    let stdout: usize = chunks
        .iter()
        .filter(|c| c.stream == LogStream::Stdout)
        .map(|c| c.data.len())
        .sum();
    assert_eq!(stdout, 1024 * 1024, "everything up to the cap is stored");
    let last = chunks.last().unwrap();
    assert_eq!(last.stream, LogStream::System);
    assert!(String::from_utf8_lossy(&last.data).contains("passed the output limit"));
}
