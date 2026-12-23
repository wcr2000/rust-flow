//! RF-112 part 2, slice 2: the runner starts the hook rows of a run that has
//! ended as processes, with the run summary in `RUSTFLOW_RUN_SUMMARY`.
//! See specs/RF-112-trigger-rules.md and docs/adr/ADR-032-pipeline-hooks.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::OnceLock;
use std::time::{Duration, Instant};

use rustflow_core::{Clock, RunState, SystemClock, TaskState, UnixMillis};
use rustflow_scheduler::{Runner, RunnerConfig, create_run_from_pipeline};
use rustflow_storage::{LogStream, Store, Trigger};

fn now() -> UnixMillis {
    SystemClock.now()
}

fn plain_env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

/// Step the runner until the run has ended, its hooks have all ended and
/// nothing is running any more.
fn drive(store: &mut Store, run_id: &str, env_lookup: fn(&str) -> Option<String>) -> RunState {
    let mut runner = Runner::new(RunnerConfig {
        parallel: 2,
        env_lookup,
        ..RunnerConfig::default()
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        runner.step(store, now()).unwrap();
        let state = store.run(run_id).unwrap().unwrap().state;
        if (state.is_terminal() || state == RunState::NeedsReview)
            && runner.active() == 0
            && store.open_hook_runs().unwrap().is_empty()
        {
            return state;
        }
        assert!(Instant::now() < deadline, "run still {state}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Everything the attempts of `task` wrote to stdout, in attempt order.
fn stdout(store: &Store, run_id: &str, task: &str) -> String {
    let mut out = String::new();
    for a in store
        .attempts(run_id)
        .unwrap()
        .into_iter()
        .filter(|a| a.task_id == task)
    {
        for c in store.logs(a.attempt_id, None, 1000).unwrap() {
            if c.stream == LogStream::Stdout {
                out.push_str(&String::from_utf8_lossy(&c.data));
            }
        }
    }
    out
}

/// The `summary=` path on the first line of the hook's stdout.
fn summary_path(store: &Store, run_id: &str, task: &str) -> String {
    let text = stdout(store, run_id, task);
    let line = text.lines().next().expect("hook stdout");
    line.split_whitespace()
        .find_map(|w| w.strip_prefix("summary="))
        .expect("summary path on the hook's line")
        .to_owned()
}

const HOOKED: &str = r#"
version: 1
name: hooked
params:
  batch: { type: integer, default: 500 }
tasks:
  export:
    command: [sh, -c, "echo exported"]
on_success:
  command:
    - sh
    - -c
    - 'echo "hook=${run.id} key=${run.key} batch=${params.batch} task=$RUSTFLOW_TASK_ID attempt=$RUSTFLOW_ATTEMPT summary=$RUSTFLOW_RUN_SUMMARY"; cat "$RUSTFLOW_RUN_SUMMARY"'
on_finish:
  command:
    - sh
    - -c
    - 'echo "finish task=$RUSTFLOW_TASK_ID summary=$RUSTFLOW_RUN_SUMMARY"'
"#;

#[test]
fn a_succeeded_run_runs_its_hooks_with_the_summary() {
    let mut store = Store::open_for_tests().unwrap();
    let run = create_run_from_pipeline(&mut store, HOOKED, "k", Trigger::Manual, None, now())
        .unwrap()
        .run_id()
        .to_owned();
    assert_eq!(
        drive(&mut store, &run, plain_env),
        RunState::Succeeded,
        "the hooks never changed the run"
    );

    let on_success = store.task(&run, "@on_success").unwrap().unwrap();
    assert_eq!(on_success.state, TaskState::Succeeded);
    assert_eq!(on_success.attempts, 1);
    let on_finish = store.task(&run, "@on_finish").unwrap().unwrap();
    assert_eq!(on_finish.state, TaskState::Succeeded);
    assert_eq!(on_finish.attempts, 1);

    let text = stdout(&store, &run, "@on_success");
    let path = summary_path(&store, &run, "@on_success");
    assert!(
        text.contains(&format!(
            "hook={run} key=k batch=500 task=@on_success attempt=1 summary={path}"
        )),
        "{text}"
    );
    let body = text
        .lines()
        .find(|l| l.starts_with('{'))
        .expect("the summary on the hook's stdout");
    let expected = format!(
        r#"{{"run_id":"{run}","key":"k","pipeline":"hooked","state":"succeeded","trigger":"manual","logical_start":null,"logical_end":null,"tasks":[{{"id":"export","state":"succeeded","attempts":1}}]}}"#
    );
    assert_eq!(
        body, expected,
        "the summary holds the run, its state and its tasks"
    );
    assert!(
        !body.contains("params") && !body.contains("batch"),
        "{body}"
    );
    assert!(!body.contains("RUSTFLOW"), "no environment: {body}");

    let finish = stdout(&store, &run, "@on_finish");
    assert!(
        finish.contains(&format!("task=@on_finish summary={path}")),
        "the same summary for @on_finish: {finish}"
    );
}

const FAILED: &str = r#"
version: 1
name: broken
tasks:
  export:
    command: [sh, -c, "exit 3"]
on_success:
  command: [sh, -c, "echo should-not-run"]
on_failure:
  command: [sh, -c, 'echo "failed summary=$RUSTFLOW_RUN_SUMMARY"; cat "$RUSTFLOW_RUN_SUMMARY"']
on_finish:
  command: [sh, -c, 'echo "finish summary=$RUSTFLOW_RUN_SUMMARY"']
"#;

#[test]
fn a_failed_run_runs_on_failure_and_on_finish_with_the_failed_summary() {
    let mut store = Store::open_for_tests().unwrap();
    let run = create_run_from_pipeline(&mut store, FAILED, "k", Trigger::Manual, None, now())
        .unwrap()
        .run_id()
        .to_owned();
    assert_eq!(drive(&mut store, &run, plain_env), RunState::Failed);

    assert!(store.task(&run, "@on_success").unwrap().is_none());
    assert_eq!(
        store.task(&run, "@on_failure").unwrap().unwrap().state,
        TaskState::Succeeded
    );
    assert_eq!(
        store.task(&run, "@on_finish").unwrap().unwrap().state,
        TaskState::Succeeded
    );
    assert_eq!(stdout(&store, &run, "@on_success"), "");

    let text = stdout(&store, &run, "@on_failure");
    let body = text
        .lines()
        .find(|l| l.starts_with('{'))
        .expect("the summary on the hook's stdout");
    assert!(
        body.contains(r#""state":"failed""#),
        "the run's outcome: {body}"
    );
    assert!(
        body.contains(r#""tasks":[{"id":"export","state":"failed","attempts":1}]"#),
        "{body}"
    );
    assert_eq!(
        store.run(&run).unwrap().unwrap().state,
        RunState::Failed,
        "a hook never changes the run's outcome"
    );
}

fn mark() -> &'static str {
    static MARK: OnceLock<String> = OnceLock::new();
    MARK.get_or_init(|| {
        format!(
            "{}/rf112-hooks-run-mark-{}.txt",
            std::env::temp_dir().display(),
            rustflow_core::random_hex(4)
        )
    })
}

fn mark_env(name: &str) -> Option<String> {
    (name == "RF112_MARK").then(|| mark().to_owned())
}

const ORDERED: &str = r#"
version: 1
name: ordered
tasks:
  export:
    command: [sh, -c, "true"]
on_success:
  command: [sh, -c, 'echo start >> "$MARK"; sleep 0.3; echo end >> "$MARK"']
  env:
    MARK: { from_env: RF112_MARK }
on_finish:
  command: [sh, -c, 'cat "$MARK"']
  env:
    MARK: { from_env: RF112_MARK }
"#;

#[test]
fn on_finish_starts_after_the_outcome_hook_has_ended() {
    let _ = std::fs::remove_file(mark());
    let mut store = Store::open_for_tests().unwrap();
    let run = create_run_from_pipeline(&mut store, ORDERED, "k", Trigger::Manual, None, now())
        .unwrap()
        .run_id()
        .to_owned();
    assert_eq!(drive(&mut store, &run, mark_env), RunState::Succeeded);
    let seen = stdout(&store, &run, "@on_finish");
    assert_eq!(
        seen.trim(),
        "start\nend",
        "@on_finish read the mark after the outcome hook ended: {seen}"
    );
    let _ = std::fs::remove_file(mark());
}

fn retry_mark() -> &'static str {
    static MARK: OnceLock<String> = OnceLock::new();
    MARK.get_or_init(|| {
        format!(
            "{}/rf112-hooks-retry-{}.txt",
            std::env::temp_dir().display(),
            rustflow_core::random_hex(4)
        )
    })
}

fn retry_env(name: &str) -> Option<String> {
    (name == "RF112_MARK").then(|| retry_mark().to_owned())
}

const RETRIED: &str = r#"
version: 1
name: retried
tasks:
  export:
    command: [sh, -c, "true"]
on_success:
  max_attempts: 2
  retry_delay_seconds: 1
  command:
    - sh
    - -c
    - 'n=$(cat "$MARK" 2>/dev/null || echo 0); n=$((n+1)); echo $n > "$MARK"; echo "try $n summary=$RUSTFLOW_RUN_SUMMARY"; cat "$RUSTFLOW_RUN_SUMMARY"; [ "$n" -ge 2 ]'
  env:
    MARK: { from_env: RF112_MARK }
"#;

#[test]
fn a_hook_retry_is_started_and_sees_the_same_summary() {
    let _ = std::fs::remove_file(retry_mark());
    let mut store = Store::open_for_tests().unwrap();
    let run = create_run_from_pipeline(&mut store, RETRIED, "k", Trigger::Manual, None, now())
        .unwrap()
        .run_id()
        .to_owned();
    assert_eq!(drive(&mut store, &run, retry_env), RunState::Succeeded);

    let hook = store.task(&run, "@on_success").unwrap().unwrap();
    assert_eq!(hook.state, TaskState::Succeeded);
    assert_eq!(hook.attempts, 2, "two attempts ran");
    let text = stdout(&store, &run, "@on_success");
    let paths: Vec<&str> = text
        .lines()
        .filter_map(|l| {
            l.split_whitespace()
                .find_map(|w| w.strip_prefix("summary="))
        })
        .collect();
    assert_eq!(paths.len(), 2, "{text}");
    assert_eq!(paths[0], paths[1], "the retry saw the same file: {text}");
    let body = text
        .lines()
        .filter(|l| l.starts_with('{'))
        .next_back()
        .expect("the summary on the hook's stdout");
    assert!(body.contains(&format!(r#"{{"run_id":"{run}""#)), "{body}");
    assert!(
        body.contains(r#""state":"succeeded""#)
            && body.contains(r#"[{"id":"export","state":"succeeded","attempts":1}]"#),
        "{body}"
    );
    let _ = std::fs::remove_file(retry_mark());
}
