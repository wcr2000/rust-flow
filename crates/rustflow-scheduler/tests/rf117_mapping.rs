//! RF-117: dynamic task mapping through the scheduler and runner.
//! See specs/RF-117-dynamic-mapping.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::{Duration, Instant};

use rustflow_core::{Clock, RunState, SystemClock, TaskState, UnixMillis};
use rustflow_scheduler::{
    AttemptEnd, DEFAULT_LEASE, ParamInput, Runner, RunnerConfig, create_manual_run_with_params,
    record_result_with_output, tick,
};
use rustflow_storage::{Expansion, LogStream, Store, StoreError};

fn now() -> UnixMillis {
    SystemClock.now()
}

fn drive(store: &mut Store, run_id: &str) -> RunState {
    let mut runner = Runner::new(RunnerConfig {
        parallel: 4,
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

fn start(store: &mut Store, pipeline: &str) -> String {
    create_manual_run_with_params(store, pipeline, None, ParamInput::None, now())
        .unwrap()
        .run_id()
        .to_owned()
}

fn state(store: &Store, run: &str, task: &str) -> TaskState {
    store.task(run, task).unwrap().unwrap().state
}

fn stdout(store: &Store, run: &str, task: &str) -> String {
    let attempt = store
        .attempts(run)
        .unwrap()
        .into_iter()
        .rfind(|a| a.task_id == task)
        .expect("attempt");
    store
        .logs(attempt.attempt_id, None, 1000)
        .unwrap()
        .into_iter()
        .filter(|c| c.stream == LogStream::Stdout)
        .map(|c| String::from_utf8_lossy(&c.data).into_owned())
        .collect()
}

/// A pipeline whose `list` task outputs `list_json` and whose `each` task
/// maps over it with `map_extra` added to its `map:` block.
fn fan(list_json: &str, map_extra: &str, each_cmd: &str, combine_rule: &str) -> String {
    format!(
        r#"
version: 1
name: fan
tasks:
  list:
    command: [sh, -c, 'printf "%s" "$0" > "$RUSTFLOW_OUTPUT_FILE"', '{list_json}']
  each:
    depends_on: [list]
    map: {{ over: list{map_extra} }}
    max_attempts: 2
    retry_delay_seconds: 0
    command: [sh, -c, '{each_cmd}', "${{map.index}}", "${{map.item}}"]
  combine:
    depends_on: [each]
    trigger_rule: {combine_rule}
    command: [sh, -c, 'echo "got=$0"', "${{output.each}}"]
"#
    )
}

const WRITE_INDEX: &str =
    r#"echo "item=$1 at $0"; printf "{\"i\": %s}" "$0" > "$RUSTFLOW_OUTPUT_FILE""#;

#[test]
fn fans_out_and_in_with_items_indices_and_ordered_outputs() {
    let mut store = Store::open_for_tests().unwrap();
    let run = start(
        &mut store,
        &fan(
            r#"{"files": ["a", "b", "c"]}"#,
            ", path: files",
            WRITE_INDEX,
            "all_success",
        ),
    );
    assert_eq!(drive(&mut store, &run), RunState::Succeeded);
    assert_eq!(state(&store, &run, "each"), TaskState::Succeeded);
    for (i, item) in ["a", "b", "c"].iter().enumerate() {
        let id = format!("each[{i}]");
        assert_eq!(state(&store, &run, &id), TaskState::Succeeded);
        assert!(stdout(&store, &run, &id).contains(&format!("item={item} at {i}")));
    }
    assert!(
        stdout(&store, &run, "combine").contains(r#"got=[{"i":0},{"i":1},{"i":2}]"#),
        "{}",
        stdout(&store, &run, "combine")
    );
    let events = store.events(&run).unwrap();
    assert!(events.iter().any(|e| e.task_id.as_deref() == Some("each")
        && e.to_state.as_deref() == Some("mapped")
        && e.detail.as_deref() == Some("expanded into 3 copies")));
}

#[test]
fn an_empty_list_skips_the_task() {
    let mut store = Store::open_for_tests().unwrap();
    let run = start(&mut store, &fan("[]", "", WRITE_INDEX, "all_success"));
    assert_eq!(drive(&mut store, &run), RunState::Succeeded);
    assert_eq!(state(&store, &run, "each"), TaskState::Skipped);
    assert_eq!(state(&store, &run, "combine"), TaskState::Skipped);
    assert!(store.task(&run, "each[0]").unwrap().is_none());
}

#[test]
fn unusable_lists_fail_the_task() {
    for (list, extra, why) in [
        ("[1,2,3]", ", max_copies: 2", "more than max_copies 2"),
        (r#"{"a": 1}"#, "", "is object, not a list"),
        (r#"{"a": 1}"#, ", path: b", "does not exist"),
    ] {
        let mut store = Store::open_for_tests().unwrap();
        let run = start(&mut store, &fan(list, extra, WRITE_INDEX, "all_success"));
        assert_eq!(drive(&mut store, &run), RunState::Failed, "{list}");
        assert_eq!(state(&store, &run, "each"), TaskState::Failed);
        assert!(store.task(&run, "each[0]").unwrap().is_none());
        let events = store.events(&run).unwrap();
        assert!(
            events.iter().any(|e| e.task_id.as_deref() == Some("each")
                && e.to_state.as_deref() == Some("failed")
                && e.detail.as_deref().is_some_and(|d| d.contains(why))),
            "{list}: {events:?}"
        );
    }
}

#[test]
fn a_failed_copy_fails_the_task_and_fan_in_sees_null() {
    let cmd = r#"test "$0" != 1 || exit 3; printf "{\"i\": %s}" "$0" > "$RUSTFLOW_OUTPUT_FILE""#;
    let mut store = Store::open_for_tests().unwrap();
    let run = start(&mut store, &fan("[10, 20, 30]", "", cmd, "all_done"));
    assert_eq!(drive(&mut store, &run), RunState::Failed);
    assert_eq!(state(&store, &run, "each[1]"), TaskState::Failed);
    assert_eq!(state(&store, &run, "each"), TaskState::Failed);
    assert_eq!(state(&store, &run, "combine"), TaskState::Succeeded);
    assert!(stdout(&store, &run, "combine").contains(r#"got=[{"i":0},null,{"i":2}]"#));
    // Copy 1 used both of its attempts; the others one each.
    let attempts = store.attempts(&run).unwrap();
    assert_eq!(
        attempts.iter().filter(|a| a.task_id == "each[1]").count(),
        2
    );
    assert_eq!(
        attempts.iter().filter(|a| a.task_id == "each[0]").count(),
        1
    );
}

#[test]
fn copies_retry_on_their_own() {
    let cmd = r#"test "$0" = 1 && test "$RUSTFLOW_ATTEMPT" = 1 && exit 1; echo "{}" > "$RUSTFLOW_OUTPUT_FILE""#;
    let mut store = Store::open_for_tests().unwrap();
    let run = start(&mut store, &fan(r#"["x","y"]"#, "", cmd, "all_success"));
    assert_eq!(drive(&mut store, &run), RunState::Succeeded);
    let attempts = store.attempts(&run).unwrap();
    assert_eq!(
        attempts.iter().filter(|a| a.task_id == "each[1]").count(),
        2
    );
    assert_eq!(
        attempts.iter().filter(|a| a.task_id == "each[0]").count(),
        1
    );
}

// ------------------------------------------------- store-level behaviour

const SMALL: &str = r#"
version: 1
name: small
tasks:
  list:
    command: ["true"]
  each:
    depends_on: [list]
    map: { over: list }
    max_concurrency: 2
    max_attempts: 3
    command: ["true"]
"#;

fn lease(t: UnixMillis) -> UnixMillis {
    UnixMillis(t.0 + i64::try_from(DEFAULT_LEASE.as_millis()).unwrap())
}

/// Create a run of SMALL whose `list` succeeded with `output`, ticked once.
fn listed(store: &mut Store, output: &str) -> String {
    let run = start(store, SMALL);
    tick(store, now()).unwrap();
    let c = store.claim(&run, "list", "w", lease(now()), now()).unwrap();
    record_result_with_output(
        store,
        c.attempt_id,
        c.fence,
        &AttemptEnd::Exited(0),
        Some(output),
        now(),
    )
    .unwrap();
    tick(store, now()).unwrap();
    run
}

#[test]
fn the_concurrency_cap_counts_copies() {
    let mut store = Store::open_for_tests().unwrap();
    let run = listed(&mut store, "[1,2,3,4]");
    assert_eq!(state(&store, &run, "each"), TaskState::Mapped);
    let t = store.task(&run, "each[3]").unwrap().unwrap();
    assert_eq!((t.state, t.max_attempts), (TaskState::Ready, 3));
    let mut won = 0;
    for i in 0..4 {
        match store.claim_limited(
            &run,
            &format!("each[{i}]"),
            "w",
            lease(now()),
            now(),
            Some(2),
        ) {
            Ok(_) => won += 1,
            Err(StoreError::LimitReached(_)) => {}
            Err(e) => panic!("{e}"),
        }
    }
    assert_eq!(won, 2);
}

#[test]
fn cancel_while_mapped_cancels_copies_and_the_task() {
    let mut store = Store::open_for_tests().unwrap();
    let run = listed(&mut store, "[1,2]");
    assert!(store.request_cancel(&run, now()).unwrap());
    tick(&mut store, now()).unwrap();
    assert_eq!(state(&store, &run, "each[0]"), TaskState::Canceled);
    assert_eq!(state(&store, &run, "each"), TaskState::Canceled);
    assert_eq!(store.run(&run).unwrap().unwrap().state, RunState::Canceled);
}

#[test]
fn expansion_happens_once_and_all_or_nothing() {
    let mut store = Store::open_for_tests().unwrap();
    let run = listed(&mut store, "[1,2]");
    // A second expansion of the same task is refused and adds nothing.
    match store.expand_task(&run, "each", Expansion::Copies(5), 1, now()) {
        Err(StoreError::Conflict(_)) => {}
        other => panic!("expected a conflict, got {other:?}"),
    }
    let copies = store
        .tasks(&run)
        .unwrap()
        .into_iter()
        .filter(|t| t.task_id.starts_with("each["))
        .count();
    assert_eq!(copies, 2);
    // Repeated ticks do not expand again.
    tick(&mut store, now()).unwrap();
    tick(&mut store, now()).unwrap();
    assert_eq!(
        store
            .tasks(&run)
            .unwrap()
            .into_iter()
            .filter(|t| t.task_id.starts_with("each["))
            .count(),
        2
    );
}

#[test]
fn a_copy_needing_review_makes_the_run_need_review() {
    let mut store = Store::open_for_tests().unwrap();
    let run = listed(&mut store, "[1,2]");
    let c = store
        .claim(&run, "each[0]", "w", lease(now()), now())
        .unwrap();
    record_result_with_output(
        &mut store,
        c.attempt_id,
        c.fence,
        &AttemptEnd::Unknown("lost".into()),
        None,
        now(),
    )
    .unwrap();
    let c = store
        .claim(&run, "each[1]", "w", lease(now()), now())
        .unwrap();
    record_result_with_output(
        &mut store,
        c.attempt_id,
        c.fence,
        &AttemptEnd::Exited(0),
        None,
        now(),
    )
    .unwrap();
    tick(&mut store, now()).unwrap();
    assert_eq!(state(&store, &run, "each[0]"), TaskState::NeedsReview);
    assert_eq!(state(&store, &run, "each"), TaskState::Mapped);
    assert_eq!(
        store.run(&run).unwrap().unwrap().state,
        RunState::NeedsReview
    );
}

#[test]
fn a_skipped_or_failed_listing_task_is_not_a_failure_of_the_mapped_task() {
    // `list` is skipped by its own rule; `each` (none_failed) is skipped too.
    let skipped = r#"
version: 1
name: sk
tasks:
  gate:
    command: ["true"]
  list:
    depends_on: [gate]
    trigger_rule: one_failed
    command: ["true"]
  each:
    depends_on: [list]
    trigger_rule: none_failed
    map: { over: list }
    command: ["true"]
"#;
    let mut store = Store::open_for_tests().unwrap();
    let run = start(&mut store, skipped);
    assert_eq!(drive(&mut store, &run), RunState::Succeeded);
    assert_eq!(state(&store, &run, "list"), TaskState::Skipped);
    assert_eq!(state(&store, &run, "each"), TaskState::Skipped);

    // `list` fails; `each` (all_done) becomes upstream_failed, not failed.
    let failed = r#"
version: 1
name: fl
tasks:
  list:
    command: ["false"]
  each:
    depends_on: [list]
    trigger_rule: all_done
    map: { over: list }
    command: ["true"]
"#;
    let mut store = Store::open_for_tests().unwrap();
    let run = start(&mut store, failed);
    assert_eq!(drive(&mut store, &run), RunState::Failed);
    assert_eq!(state(&store, &run, "each"), TaskState::UpstreamFailed);
}

/// `list` outputs `{"values": [1, 2]}`; `inner` maps over its elements and
/// writes `{"v": element}`; `outer` maps over `inner`, so its copies take
/// the outputs of `inner`'s copies in index order (ADR-018).
const NESTED: &str = r#"
version: 1
name: nested
tasks:
  list:
    command: [sh, -c, 'printf "%s" "$0" > "$RUSTFLOW_OUTPUT_FILE"', '{"values": [1, 2]}']
  inner:
    depends_on: [list]
    map: { over: list, path: values }
    command: [sh, -c, 'echo "inner item=$1"; printf "{\"v\": %s}" "$1" > "$RUSTFLOW_OUTPUT_FILE"', "${map.index}", "${map.item}"]
  outer:
    depends_on: [inner]
    map: { over: inner }
    command: [sh, -c, 'echo "outer item=$1"; printf "{\"o\": %s}" "$0" > "$RUSTFLOW_OUTPUT_FILE"', "${map.index}", "${map.item}"]
  combine:
    depends_on: [outer]
    command: [sh, -c, 'echo "got=$0"', "${output.outer}"]
"#;

#[test]
fn maps_over_a_mapped_task_using_its_copies_outputs() {
    let mut store = Store::open_for_tests().unwrap();
    let run = start(&mut store, NESTED);
    assert_eq!(drive(&mut store, &run), RunState::Succeeded);
    assert_eq!(state(&store, &run, "inner"), TaskState::Succeeded);
    assert_eq!(state(&store, &run, "outer"), TaskState::Succeeded);
    for i in 0..2 {
        assert_eq!(
            state(&store, &run, &format!("inner[{i}]")),
            TaskState::Succeeded
        );
        assert_eq!(
            state(&store, &run, &format!("outer[{i}]")),
            TaskState::Succeeded
        );
    }
    assert!(store.task(&run, "outer[2]").unwrap().is_none());
    assert!(
        stdout(&store, &run, "outer[1]").contains(r#"outer item={"v":2}"#),
        "{}",
        stdout(&store, &run, "outer[1]")
    );
    assert!(
        stdout(&store, &run, "combine").contains(r#"got=[{"o":0},{"o":1}]"#),
        "{}",
        stdout(&store, &run, "combine")
    );
}

#[test]
fn a_failed_inner_copy_leaves_the_outer_mapped_task_upstream_failed() {
    let pipeline = r#"
version: 1
name: nested_fail
tasks:
  list:
    command: [sh, -c, 'printf "%s" "$0" > "$RUSTFLOW_OUTPUT_FILE"', '[0, 1]']
  inner:
    depends_on: [list]
    map: { over: list }
    command: [sh, -c, 'test "$0" != 1 || exit 3', "${map.index}"]
  outer:
    depends_on: [inner]
    map: { over: inner }
    command: ["true"]
"#;
    let mut store = Store::open_for_tests().unwrap();
    let run = start(&mut store, pipeline);
    assert_eq!(drive(&mut store, &run), RunState::Failed);
    assert_eq!(state(&store, &run, "inner[1]"), TaskState::Failed);
    assert_eq!(state(&store, &run, "inner"), TaskState::Failed);
    assert_eq!(state(&store, &run, "outer"), TaskState::UpstreamFailed);
    assert!(store.task(&run, "outer[0]").unwrap().is_none());
}

#[test]
fn an_empty_inner_list_skips_the_outer_mapped_task() {
    let pipeline = r#"
version: 1
name: nested_skip
tasks:
  list:
    command: [sh, -c, 'printf "%s" "$0" > "$RUSTFLOW_OUTPUT_FILE"', '[]']
  inner:
    depends_on: [list]
    map: { over: list }
    command: ["true"]
  outer:
    depends_on: [inner]
    map: { over: inner }
    command: ["true"]
"#;
    let mut store = Store::open_for_tests().unwrap();
    let run = start(&mut store, pipeline);
    assert_eq!(drive(&mut store, &run), RunState::Succeeded);
    assert_eq!(state(&store, &run, "inner"), TaskState::Skipped);
    assert_eq!(state(&store, &run, "outer"), TaskState::Skipped);
    assert!(store.task(&run, "outer[0]").unwrap().is_none());
}

#[test]
fn map_path_reads_into_the_copy_list() {
    let pipeline = r#"
version: 1
name: nested_path
tasks:
  list:
    command: [sh, -c, 'printf "%s" "$0" > "$RUSTFLOW_OUTPUT_FILE"', '[0, 1]']
  inner:
    depends_on: [list]
    map: { over: list }
    command: [sh, -c, 'printf "{\"items\": [%s, %s]}" "$0" "$0" > "$RUSTFLOW_OUTPUT_FILE"', "${map.index}"]
  outer:
    depends_on: [inner]
    map: { over: inner, path: 0.items }
    command: ["true"]
"#;
    let mut store = Store::open_for_tests().unwrap();
    let run = start(&mut store, pipeline);
    assert_eq!(drive(&mut store, &run), RunState::Succeeded);
    assert_eq!(state(&store, &run, "outer"), TaskState::Succeeded);
    assert_eq!(state(&store, &run, "outer[0]"), TaskState::Succeeded);
    assert_eq!(state(&store, &run, "outer[1]"), TaskState::Succeeded);
    assert!(store.task(&run, "outer[2]").unwrap().is_none());
}
