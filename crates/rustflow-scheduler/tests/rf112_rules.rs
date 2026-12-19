//! RF-112: trigger rules, `skipped` and `allow_failure`.
//! See specs/RF-112-trigger-rules.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_core::{RunState, TaskState, UnixMillis};
use rustflow_dag::TriggerRule;
use rustflow_scheduler::{
    AttemptEnd, DEFAULT_LEASE, create_run_from_pipeline, record_result, resolve_rule, tick,
};
use rustflow_storage::{Store, Trigger};

use TaskState as T;
use TriggerRule as R;

const T0: UnixMillis = UnixMillis(1_766_000_000_000);

fn at(ms: i64) -> UnixMillis {
    UnixMillis(T0.0 + ms)
}

const ENDED: [TaskState; 5] = [
    T::Succeeded,
    T::Failed,
    T::UpstreamFailed,
    T::Canceled,
    T::Skipped,
];
const WAITING: [TaskState; 6] = [
    T::Pending,
    T::Ready,
    T::Running,
    T::RetryWait,
    T::NeedsReview,
    T::Mapped,
];

/// Short names for the expected-decision tables.
fn short(s: Option<TaskState>) -> &'static str {
    match s {
        None => "wait",
        Some(T::Ready) => "run",
        Some(T::UpstreamFailed) => "upf",
        Some(T::Canceled) => "can",
        Some(T::Skipped) => "skip",
        Some(other) => panic!("unexpected decision {other:?}"),
    }
}

/// Expected decision for every ordered pair of ended upstream states, by
/// rule. Rows/columns: S, F, UF, C, K.
#[test]
fn decision_table_for_every_pair_of_ended_upstreams() {
    let tables: [(TriggerRule, [[&str; 5]; 5]); 6] = [
        (
            R::AllSuccess,
            [
                ["run", "upf", "upf", "can", "skip"],
                ["upf", "upf", "upf", "upf", "upf"],
                ["upf", "upf", "upf", "upf", "upf"],
                ["can", "upf", "upf", "can", "can"],
                ["skip", "upf", "upf", "can", "skip"],
            ],
        ),
        (R::AllDone, [["run"; 5]; 5]),
        (
            R::NoneFailed,
            [
                ["run", "upf", "upf", "can", "run"],
                ["upf", "upf", "upf", "upf", "upf"],
                ["upf", "upf", "upf", "upf", "upf"],
                ["can", "upf", "upf", "can", "can"],
                ["run", "upf", "upf", "can", "run"],
            ],
        ),
        (
            R::OneFailed,
            [
                ["skip", "run", "run", "can", "skip"],
                ["run", "run", "run", "run", "run"],
                ["run", "run", "run", "run", "run"],
                ["can", "run", "run", "can", "can"],
                ["skip", "run", "run", "can", "skip"],
            ],
        ),
        (
            R::AllFailed,
            [
                ["skip", "skip", "skip", "can", "skip"],
                ["skip", "run", "run", "can", "skip"],
                ["skip", "run", "run", "can", "skip"],
                ["can", "can", "can", "can", "can"],
                ["skip", "skip", "skip", "can", "skip"],
            ],
        ),
        (
            R::OneSuccess,
            [
                ["run", "run", "run", "run", "run"],
                ["run", "upf", "upf", "can", "upf"],
                ["run", "upf", "upf", "can", "upf"],
                ["run", "can", "can", "can", "can"],
                ["run", "upf", "upf", "can", "skip"],
            ],
        ),
    ];
    for (rule, table) in tables {
        for (i, a) in ENDED.iter().enumerate() {
            for (j, b) in ENDED.iter().enumerate() {
                let got = short(resolve_rule(rule, &[*a, *b]));
                assert_eq!(got, table[i][j], "{} with [{a}, {b}]", rule.as_str());
            }
        }
    }
}

#[test]
fn no_upstream_means_ready_for_every_rule() {
    for rule in TriggerRule::ALL {
        assert_eq!(resolve_rule(rule, &[]), Some(T::Ready), "{}", rule.as_str());
    }
}

/// Every way to finish the waiting upstreams in `states`.
fn completions(states: &[TaskState]) -> Vec<Vec<TaskState>> {
    let mut out = vec![Vec::new()];
    for s in states {
        let options: Vec<TaskState> = if s.is_terminal() {
            vec![*s]
        } else {
            ENDED.to_vec()
        };
        out = out
            .into_iter()
            .flat_map(|prefix| {
                options.iter().map(move |o| {
                    let mut p = prefix.clone();
                    p.push(*o);
                    p
                })
            })
            .collect();
    }
    out
}

/// A decision made while some upstream task still waits is the decision
/// that every possible completion leads to: completion order cannot change
/// the outcome.
#[test]
fn early_decisions_never_depend_on_completion_order() {
    let all: Vec<TaskState> = ENDED.iter().chain(WAITING.iter()).copied().collect();
    for rule in TriggerRule::ALL {
        for a in &all {
            for b in &all {
                for c in &all {
                    let states = [*a, *b, *c];
                    let Some(early) = resolve_rule(rule, &states) else {
                        continue;
                    };
                    for done in completions(&states) {
                        assert_eq!(
                            resolve_rule(rule, &done),
                            Some(early),
                            "{} decided {early} for {states:?} but {done:?} gives another",
                            rule.as_str()
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn rules_wait_while_an_upstream_waits_unless_decided() {
    for w in WAITING {
        assert_eq!(resolve_rule(R::AllDone, &[T::Succeeded, w]), None);
        assert_eq!(resolve_rule(R::AllSuccess, &[T::Succeeded, w]), None);
        assert_eq!(
            resolve_rule(R::AllSuccess, &[T::Failed, w]),
            Some(T::UpstreamFailed)
        );
        assert_eq!(resolve_rule(R::OneFailed, &[T::Failed, w]), Some(T::Ready));
        assert_eq!(
            resolve_rule(R::OneSuccess, &[T::Succeeded, w]),
            Some(T::Ready)
        );
        assert_eq!(resolve_rule(R::AllSuccess, &[T::Canceled, w]), None);
        assert_eq!(resolve_rule(R::AllSuccess, &[T::Skipped, w]), None);
    }
}

// ---------------------------------------------------------------- pipelines

const ALERTS: &str = r#"
version: 1
name: alerts
tasks:
  export:
    command: ["export"]
  notify_ok:
    command: ["notify"]
    depends_on: [export]
  notify_failed:
    command: ["notify"]
    depends_on: [export]
    trigger_rule: one_failed
  cleanup:
    command: ["cleanup"]
    depends_on: [export]
    trigger_rule: all_done
    allow_failure: true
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
    fn now(&mut self) -> UnixMillis {
        self.clock += 1;
        at(self.clock)
    }
    fn tick(&mut self) {
        let now = self.now();
        tick(&mut self.store, now).unwrap();
    }
    fn state(&self, task: &str) -> TaskState {
        self.store.task(&self.id, task).unwrap().unwrap().state
    }
    fn run_state(&self) -> RunState {
        self.store.run(&self.id).unwrap().unwrap().state
    }
    /// Claim the ready task and record its exit code, then tick.
    fn finish(&mut self, task: &str, code: i32) {
        assert_eq!(self.state(task), T::Ready, "{task} should be ready");
        let now = self.now();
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
}

#[test]
fn alerts_on_success() {
    let mut r = Run::new(ALERTS);
    r.finish("export", 0);
    assert_eq!(r.state("notify_ok"), T::Ready);
    assert_eq!(r.state("notify_failed"), T::Skipped);
    assert_eq!(r.state("cleanup"), T::Ready);
    r.finish("notify_ok", 0);
    r.finish("cleanup", 0);
    assert_eq!(r.run_state(), RunState::Succeeded);
}

#[test]
fn alerts_on_failure_keep_the_run_failed() {
    let mut r = Run::new(ALERTS);
    r.finish("export", 1);
    assert_eq!(r.state("notify_ok"), T::UpstreamFailed);
    assert_eq!(r.state("notify_failed"), T::Ready);
    assert_eq!(r.state("cleanup"), T::Ready);
    r.finish("notify_failed", 0);
    r.finish("cleanup", 0);
    assert_eq!(
        r.run_state(),
        RunState::Failed,
        "the notification does not hide the failure"
    );
}

#[test]
fn an_allowed_failure_does_not_fail_the_run() {
    let mut r = Run::new(ALERTS);
    r.finish("export", 0);
    r.finish("notify_ok", 0);
    r.finish("cleanup", 3);
    assert_eq!(r.state("cleanup"), T::Failed);
    assert_eq!(r.run_state(), RunState::Succeeded);
}

#[test]
fn skipping_spreads_only_as_the_rules_say() {
    let mut r = Run::new(
        r#"
version: 1
name: chain
tasks:
  a:
    command: ["a"]
  on_fail:
    command: ["x"]
    depends_on: [a]
    trigger_rule: one_failed
  after_strict:
    command: ["x"]
    depends_on: [on_fail]
  after_lenient:
    command: ["x"]
    depends_on: [on_fail, a]
    trigger_rule: none_failed
  last:
    command: ["x"]
    depends_on: [after_strict]
"#,
    );
    r.finish("a", 0);
    assert_eq!(r.state("on_fail"), T::Skipped);
    assert_eq!(r.state("after_strict"), T::Skipped);
    assert_eq!(r.state("last"), T::Skipped);
    assert_eq!(r.state("after_lenient"), T::Ready);
    r.finish("after_lenient", 0);
    assert_eq!(r.run_state(), RunState::Succeeded);
    let events = r.store.events(&r.id).unwrap();
    assert!(events.iter().any(|e| {
        e.task_id.as_deref() == Some("on_fail")
            && e.to_state.as_deref() == Some("skipped")
            && e.detail
                .as_deref()
                .is_some_and(|d| d.contains("one_failed"))
    }));
}

const DIAMOND: &str = r#"
version: 1
name: diamond
tasks:
  top:
    command: ["x"]
  left:
    command: ["x"]
    depends_on: [top]
  right:
    command: ["x"]
    depends_on: [top]
  join:
    command: ["x"]
    depends_on: [left, right]
    trigger_rule: one_success
"#;

#[test]
fn a_diamond_gives_the_same_outcome_in_either_order() {
    for order in [["left", "right"], ["right", "left"]] {
        let mut r = Run::new(DIAMOND);
        r.finish("top", 0);
        let codes = |t: &str| if t == "left" { 1 } else { 0 };
        r.finish(order[0], codes(order[0]));
        r.finish(order[1], codes(order[1]));
        assert_eq!(r.state("join"), T::Ready, "order {order:?}");
        r.finish("join", 0);
        assert_eq!(
            r.run_state(),
            RunState::Failed,
            "left failed; order {order:?}"
        );
    }
}
