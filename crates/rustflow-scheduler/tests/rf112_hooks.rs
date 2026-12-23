//! RF-112 part 2: pipeline hooks fire as task-like rows of a run that has
//! ended. See specs/RF-112-trigger-rules.md, docs/adr/ADR-032-pipeline-hooks.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::{RunState, TaskState, UnixMillis};
use rustflow_scheduler::{
    AttemptEnd, DEFAULT_LEASE, create_run_from_pipeline, record_result, tick,
};
use rustflow_storage::{Store, Trigger};

use TaskState as T;

const T0: UnixMillis = UnixMillis(1_766_000_000_000);

fn at(ms: i64) -> UnixMillis {
    UnixMillis(T0.0 + ms)
}

/// Both outcome hooks and `on_finish`. `on_failure` retries once.
const HOOKED: &str = r#"
version: 1
name: hooked
tasks:
  export:
    command: ["export"]
on_success:
  command: ["notify", "ok", "${run.id}"]
on_failure:
  command: ["notify", "failed", "${run.id}"]
  retry_delay_seconds: 10
on_finish:
  command: ["audit", "${params.batch}"]
params:
  batch: { type: integer, default: 500 }
"#;

struct Run {
    store: Store,
    id: String,
    clock: i64,
}

impl Run {
    fn new(pipeline: &str) -> Self {
        let mut store = Store::open_for_tests().unwrap();
        let id = create_run_from_pipeline(&mut store, pipeline, "k", Trigger::Manual, None, at(0))
            .unwrap()
            .run_id()
            .to_owned();
        let mut r = Self {
            store,
            id,
            clock: 0,
        };
        r.tick();
        r
    }

    fn tick(&mut self) {
        self.clock += 1;
        let now = at(self.clock);
        tick(&mut self.store, now).unwrap();
    }

    /// Tick at `ms` on the test clock.
    fn tick_at(&mut self, ms: i64) {
        self.clock = ms;
        let now = at(ms);
        tick(&mut self.store, now).unwrap();
    }

    fn state(&self, task: &str) -> Option<TaskState> {
        self.store.task(&self.id, task).unwrap().map(|t| t.state)
    }

    fn run_state(&self) -> RunState {
        self.store.run(&self.id).unwrap().unwrap().state
    }

    /// Claim a ready row (a task or a hook) and record its exit code, then
    /// tick.
    fn finish(&mut self, task: &str, code: i32) {
        assert_eq!(self.state(task), Some(T::Ready), "{task} should be ready");
        self.clock += 1;
        let now = at(self.clock);
        let lease = UnixMillis(now.0 + i64::try_from(DEFAULT_LEASE.as_millis()).unwrap());
        let c = self.store.claim(&self.id, task, "w", lease, now).unwrap();
        record_result(
            &mut self.store,
            c.attempt_id,
            c.fence,
            &AttemptEnd::Exited(code),
            now,
        )
        .unwrap();
        self.tick();
    }

    fn open_hook_runs(&self) -> usize {
        self.store.open_hook_runs().unwrap().len()
    }
}

#[test]
fn a_succeeded_run_fires_on_success_then_on_finish() {
    let mut r = Run::new(HOOKED);
    assert_eq!(r.state("export"), Some(T::Ready));
    assert_eq!(r.state("@on_success"), None, "no row while the run runs");
    assert_eq!(r.open_hook_runs(), 0);

    r.finish("export", 0);
    assert_eq!(r.run_state(), RunState::Succeeded);
    assert_eq!(r.state("@on_success"), Some(T::Ready));
    assert_eq!(
        r.state("@on_finish"),
        Some(T::Pending),
        "waits for the hook"
    );
    assert_eq!(r.state("@on_failure"), None, "the hook that did not fire");

    r.finish("@on_success", 0);
    assert_eq!(r.run_state(), RunState::Succeeded);
    assert_eq!(r.state("@on_finish"), Some(T::Ready));

    r.finish("@on_finish", 0);
    assert_eq!(r.state("@on_finish"), Some(T::Succeeded));
    assert_eq!(r.run_state(), RunState::Succeeded);
    assert_eq!(r.open_hook_runs(), 0, "every hook has ended");
}

#[test]
fn a_failed_run_fires_on_failure_then_on_finish() {
    let mut r = Run::new(HOOKED);
    r.finish("export", 1);
    assert_eq!(r.run_state(), RunState::Failed);
    assert_eq!(r.state("@on_failure"), Some(T::Ready));
    assert_eq!(r.state("@on_finish"), Some(T::Pending));
    assert_eq!(r.state("@on_success"), None);

    r.finish("@on_failure", 0);
    assert_eq!(r.state("@on_finish"), Some(T::Ready));
    r.finish("@on_finish", 0);
    assert_eq!(r.run_state(), RunState::Failed, "a hook never changes it");
}

#[test]
fn a_hook_that_fails_never_fails_or_retries_the_run() {
    let mut r = Run::new(HOOKED);
    r.finish("export", 0);
    r.finish("@on_success", 7);
    assert_eq!(r.state("@on_success"), Some(T::Failed));
    assert_eq!(r.run_state(), RunState::Succeeded);
    assert_eq!(r.state("@on_finish"), Some(T::Ready), "still fires");

    r.finish("@on_finish", 3);
    assert_eq!(r.state("@on_finish"), Some(T::Failed));
    assert_eq!(r.run_state(), RunState::Succeeded);
}

#[test]
fn a_retried_hook_starts_when_its_delay_has_passed() {
    let pipeline = r#"
version: 1
name: retry_hook
tasks:
  export:
    command: ["export"]
on_failure:
  command: ["notify", "failed"]
  max_attempts: 2
  retry_delay_seconds: 10
"#;
    let mut r = Run::new(pipeline);
    r.finish("export", 1);
    r.finish("@on_failure", 1);
    assert_eq!(r.state("@on_failure"), Some(T::RetryWait));

    r.tick_at(2_000);
    assert_eq!(r.state("@on_failure"), Some(T::RetryWait), "delay not over");
    r.tick_at(20_000);
    assert_eq!(r.state("@on_failure"), Some(T::Ready));
    assert_eq!(r.run_state(), RunState::Failed);
}

#[test]
fn on_finish_starts_at_once_without_an_outcome_hook_to_wait_for() {
    // Only `on_finish`: nothing to wait for on either outcome.
    let only_finish = r#"
version: 1
name: only_finish
tasks:
  export:
    command: ["export"]
on_finish:
  command: ["audit"]
"#;
    let mut r = Run::new(only_finish);
    r.finish("export", 0);
    assert_eq!(r.state("@on_finish"), Some(T::Ready));
    assert_eq!(r.state("@on_success"), None);

    // `on_success` only: a failed run fires nothing.
    let only_success = r#"
version: 1
name: only_success
tasks:
  export:
    command: ["export"]
on_success:
  command: ["notify", "ok"]
"#;
    let mut r = Run::new(only_success);
    r.finish("export", 1);
    assert_eq!(r.run_state(), RunState::Failed);
    assert_eq!(r.state("@on_success"), None);
    assert_eq!(r.state("@on_finish"), None);

    let mut r = Run::new(only_success);
    r.finish("export", 0);
    assert_eq!(r.state("@on_success"), Some(T::Ready));
    r.finish("@on_success", 0);
    assert_eq!(r.state("@on_success"), Some(T::Succeeded));
}

#[test]
fn a_canceled_run_fires_no_hook() {
    let mut r = Run::new(HOOKED);
    let now = at(r.clock + 1);
    r.store.request_cancel(&r.id, now).unwrap();
    r.tick();
    assert_eq!(r.run_state(), RunState::Canceled);
    assert_eq!(r.state("@on_success"), None);
    assert_eq!(r.state("@on_failure"), None);
    assert_eq!(r.state("@on_finish"), None);
    assert_eq!(r.open_hook_runs(), 0);
}

#[test]
fn a_pipeline_without_hooks_records_none() {
    let plain = r#"
version: 1
name: plain
tasks:
  export:
    command: ["export"]
"#;
    let mut r = Run::new(plain);
    r.finish("export", 0);
    assert_eq!(r.run_state(), RunState::Succeeded);
    let rows: Vec<String> = r
        .store
        .tasks(&r.id)
        .unwrap()
        .into_iter()
        .map(|t| t.task_id)
        .collect();
    assert_eq!(rows, ["export"]);
    r.tick();
    r.tick();
    assert_eq!(r.open_hook_runs(), 0);
}

#[test]
fn a_hook_row_is_recorded_once_and_the_run_stays_ended() {
    let mut r = Run::new(HOOKED);
    r.finish("export", 0);
    let first: Vec<String> = r
        .store
        .tasks(&r.id)
        .unwrap()
        .into_iter()
        .map(|t| format!("{}={}", t.task_id, t.state))
        .collect();
    r.tick();
    r.tick();
    let again: Vec<String> = r
        .store
        .tasks(&r.id)
        .unwrap()
        .into_iter()
        .map(|t| format!("{}={}", t.task_id, t.state))
        .collect();
    assert_eq!(first, again);
    assert_eq!(r.run_state(), RunState::Succeeded);
}
