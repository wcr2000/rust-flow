//! RF-007: the runner loop that executes stored runs with the RF-004
//! executor. See specs/RF-007-cli-and-api.md, section Runner.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::{Duration, Instant};

use rustflow_core::{AttemptState, Clock, RunState, SystemClock, TaskState};
use rustflow_scheduler::{Runner, RunnerConfig, create_manual_run};
use rustflow_storage::{LogStream, Store};

fn now() -> rustflow_core::UnixMillis {
    SystemClock.now()
}

fn config(parallel: usize) -> RunnerConfig {
    RunnerConfig {
        parallel,
        ..RunnerConfig::default()
    }
}

/// Step until the run is terminal or in review, or the deadline passes.
fn drive(runner: &mut Runner, store: &mut Store, run_id: &str, limit: Duration) -> RunState {
    let deadline = Instant::now() + limit;
    loop {
        runner.step(store, now()).unwrap();
        let state = store.run(run_id).unwrap().unwrap().state;
        if (state.is_terminal() || state == RunState::NeedsReview) && runner.active() == 0 {
            return state;
        }
        assert!(
            Instant::now() < deadline,
            "run {run_id} still {state} after {limit:?}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn manual(store: &mut Store, pipeline: &str) -> String {
    create_manual_run(store, pipeline, None, now())
        .unwrap()
        .run_id()
        .to_owned()
}

fn output(store: &Store, run_id: &str, task: &str) -> (String, String, String) {
    let attempt = store
        .attempts(run_id)
        .unwrap()
        .into_iter()
        .rfind(|a| a.task_id == task)
        .expect("attempt");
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

const CHAIN: &str = "version: 1\nname: chain\ntasks:\n  extract:\n    command: [sh, -c, 'echo extracted; echo oops >&2']\n  load:\n    command: [sh, -c, 'echo loaded']\n    depends_on: [extract]\n";

#[test]
fn runs_a_pipeline_to_success_in_dependency_order_and_stores_output() {
    let mut store = Store::open_in_memory().unwrap();
    let run_id = manual(&mut store, CHAIN);
    let mut runner = Runner::new(config(4));
    assert_eq!(
        drive(&mut runner, &mut store, &run_id, Duration::from_secs(20)),
        RunState::Succeeded
    );
    let attempts = store.attempts(&run_id).unwrap();
    assert_eq!(attempts.len(), 2);
    assert!(attempts.iter().all(|a| a.state == AttemptState::Succeeded));
    let extract = attempts.iter().find(|a| a.task_id == "extract").unwrap();
    let load = attempts.iter().find(|a| a.task_id == "load").unwrap();
    assert!(
        load.started_at >= extract.ended_at.unwrap(),
        "load waited for extract"
    );
    assert_eq!(
        output(&store, &run_id, "extract"),
        ("extracted\n".into(), "oops\n".into(), String::new())
    );
    assert_eq!(output(&store, &run_id, "load").0, "loaded\n");
}

#[test]
fn a_failing_task_is_retried_then_fails_the_run() {
    let mut store = Store::open_in_memory().unwrap();
    let p = "version: 1\nname: f\ntasks:\n  bad:\n    command: [sh, -c, 'echo try; exit 4']\n    max_attempts: 2\n    retry_delay_seconds: 0\n  after:\n    command: [\"true\"]\n    depends_on: [bad]\n";
    let run_id = manual(&mut store, p);
    let mut runner = Runner::new(config(2));
    assert_eq!(
        drive(&mut runner, &mut store, &run_id, Duration::from_secs(20)),
        RunState::Failed
    );
    let bad: Vec<_> = store
        .attempts(&run_id)
        .unwrap()
        .into_iter()
        .filter(|a| a.task_id == "bad")
        .collect();
    assert_eq!(bad.len(), 2);
    assert!(bad.iter().all(|a| a.exit_code == Some(4)));
    assert_eq!(
        store.task(&run_id, "after").unwrap().unwrap().state,
        TaskState::UpstreamFailed
    );
}

#[test]
fn the_parallel_limit_caps_running_processes() {
    let mut store = Store::open_in_memory().unwrap();
    let mut p = String::from("version: 1\nname: wide\ntasks:\n");
    for i in 0..6 {
        p.push_str(&format!("  t{i}:\n    command: [sleep, '0.3']\n"));
    }
    let run_id = manual(&mut store, &p);
    let mut runner = Runner::new(config(2));
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut most = 0;
    loop {
        runner.step(&mut store, now()).unwrap();
        most = most.max(runner.active());
        let running = store
            .tasks(&run_id)
            .unwrap()
            .iter()
            .filter(|t| t.state == TaskState::Running)
            .count();
        assert!(running <= 2, "{running} tasks running at once");
        if store.run(&run_id).unwrap().unwrap().state.is_terminal() {
            break;
        }
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(most, 2);
    assert_eq!(
        store.run(&run_id).unwrap().unwrap().state,
        RunState::Succeeded
    );
}

#[test]
fn cancel_request_stops_the_running_process() {
    let mut store = Store::open_in_memory().unwrap();
    let p = "version: 1\nname: slow\ntasks:\n  wait:\n    command: [sleep, '30']\n  after:\n    command: [\"true\"]\n    depends_on: [wait]\n";
    let run_id = manual(&mut store, p);
    let mut runner = Runner::new(config(1));
    let started = Instant::now();
    while runner.active() == 0 {
        runner.step(&mut store, now()).unwrap();
        assert!(started.elapsed() < Duration::from_secs(10));
    }
    assert!(store.request_cancel(&run_id, now()).unwrap());
    let state = drive(&mut runner, &mut store, &run_id, Duration::from_secs(15));
    assert_eq!(state, RunState::Canceled);
    assert!(
        started.elapsed() < Duration::from_secs(15),
        "did not wait for sleep 30"
    );
    let a = &store.attempts(&run_id).unwrap()[0];
    assert_eq!(a.state, AttemptState::Canceled);
    assert_eq!(
        store.task(&run_id, "after").unwrap().unwrap().state,
        TaskState::Canceled
    );
}

#[test]
fn timeout_from_the_pipeline_is_enforced() {
    let mut store = Store::open_in_memory().unwrap();
    let p = "version: 1\nname: t\ntasks:\n  slow:\n    command: [sleep, '30']\n    timeout_seconds: 1\n";
    let run_id = manual(&mut store, p);
    let mut runner = Runner::new(config(1));
    let started = Instant::now();
    assert_eq!(
        drive(&mut runner, &mut store, &run_id, Duration::from_secs(20)),
        RunState::Failed
    );
    assert!(started.elapsed() < Duration::from_secs(15));
    assert_eq!(
        store.attempts(&run_id).unwrap()[0].state,
        AttemptState::TimedOut
    );
}

#[test]
fn environment_literals_and_runner_variables_reach_the_task() {
    fn lookup(name: &str) -> Option<String> {
        (name == "RF007_SECRET_SOURCE").then(|| "from-runner".to_owned())
    }
    let mut store = Store::open_in_memory().unwrap();
    let p = "version: 1\nname: env\ntasks:\n  show:\n    command: [sh, -c, 'test \"$SECRET\" = from-runner && echo \"$PLAIN/ok\"']\n    env:\n      PLAIN: literal\n      SECRET:\n        from_env: RF007_SECRET_SOURCE\n";
    let run_id = manual(&mut store, p);
    let mut runner = Runner::new(RunnerConfig {
        env_lookup: lookup,
        ..config(1)
    });
    assert_eq!(
        drive(&mut runner, &mut store, &run_id, Duration::from_secs(20)),
        RunState::Succeeded
    );
    // RF-008 redacts runner variables in stored output, so the task checks
    // the value itself instead of printing it.
    assert_eq!(output(&store, &run_id, "show").0, "literal/ok\n");
}

#[test]
fn a_missing_runner_variable_fails_the_attempt_without_starting_it() {
    fn lookup(_: &str) -> Option<String> {
        None
    }
    let mut store = Store::open_in_memory().unwrap();
    let p = "version: 1\nname: env\ntasks:\n  show:\n    command: [sh, -c, 'echo started > /dev/null']\n    env:\n      SECRET:\n        from_env: RF007_NOT_SET\n";
    let run_id = manual(&mut store, p);
    let mut runner = Runner::new(RunnerConfig {
        env_lookup: lookup,
        ..config(1)
    });
    assert_eq!(
        drive(&mut runner, &mut store, &run_id, Duration::from_secs(20)),
        RunState::Failed
    );
    let a = &store.attempts(&run_id).unwrap()[0];
    assert_eq!(a.state, AttemptState::Failed);
    let (out, _, system) = output(&store, &run_id, "show");
    assert!(out.is_empty());
    assert!(system.contains("RF007_NOT_SET"), "{system}");
}

#[test]
fn only_run_restricts_which_runs_are_started() {
    let mut store = Store::open_in_memory().unwrap();
    let mine = manual(&mut store, CHAIN);
    let other = manual(&mut store, CHAIN);
    let mut runner = Runner::new(RunnerConfig {
        only_run: Some(mine.clone()),
        ..config(4)
    });
    assert_eq!(
        drive(&mut runner, &mut store, &mine, Duration::from_secs(20)),
        RunState::Succeeded
    );
    assert!(
        store.attempts(&other).unwrap().is_empty(),
        "other run untouched"
    );
}

#[test]
fn shutdown_stops_processes_and_records_an_unknown_outcome() {
    let mut store = Store::open_in_memory().unwrap();
    let p = "version: 1\nname: s\ntasks:\n  plain:\n    command: [sleep, '30']\n  safe:\n    command: [sleep, '30']\n    idempotent: true\n    max_attempts: 2\n    retry_delay_seconds: 0\n";
    let run_id = manual(&mut store, p);
    let mut runner = Runner::new(config(2));
    let started = Instant::now();
    while runner.active() < 2 {
        runner.step(&mut store, now()).unwrap();
        assert!(started.elapsed() < Duration::from_secs(10));
    }
    assert_eq!(runner.shutdown(&mut store, now()).unwrap(), 2);
    assert_eq!(runner.active(), 0);
    assert!(started.elapsed() < Duration::from_secs(15));
    let attempts = store.attempts(&run_id).unwrap();
    assert!(attempts.iter().all(|a| a.state == AttemptState::Lost));
    assert_eq!(
        store.task(&run_id, "plain").unwrap().unwrap().state,
        TaskState::NeedsReview
    );
    assert_eq!(
        store.task(&run_id, "safe").unwrap().unwrap().state,
        TaskState::RetryWait
    );
}

#[test]
fn a_fenced_out_attempt_is_stopped() {
    let mut store = Store::open_in_memory().unwrap();
    let p = "version: 1\nname: lease\ntasks:\n  slow:\n    command: [sleep, '30']\n    idempotent: true\n    max_attempts: 2\n    retry_delay_seconds: 600\n";
    let run_id = manual(&mut store, p);
    // Tiny lease and heartbeat so the lease runs out between steps.
    let mut runner = Runner::new(RunnerConfig {
        lease: Duration::from_millis(300),
        ..config(1)
    });
    let started = Instant::now();
    while runner.active() == 0 {
        runner.step(&mut store, now()).unwrap();
    }
    // Another scheduler expires the lease (as after a long pause of this runner).
    std::thread::sleep(Duration::from_millis(400));
    let report = rustflow_scheduler::tick(&mut store, now()).unwrap();
    assert_eq!(report.lost.len(), 1);
    // The runner's next heartbeat is refused and it stops the process.
    let deadline = Instant::now() + Duration::from_secs(15);
    while runner.active() > 0 {
        runner.step(&mut store, now()).unwrap();
        assert!(Instant::now() < deadline, "fenced-out process kept running");
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(started.elapsed() < Duration::from_secs(20));
    let a = &store.attempts(&run_id).unwrap()[0];
    assert_eq!(
        a.state,
        AttemptState::Lost,
        "the late result was not accepted"
    );
    assert_eq!(
        store.task(&run_id, "slow").unwrap().unwrap().state,
        TaskState::RetryWait
    );
}

#[test]
fn heartbeats_keep_a_long_task_alive_past_its_lease() {
    let mut store = Store::open_in_memory().unwrap();
    let p = "version: 1\nname: hb\ntasks:\n  slow:\n    command: [sleep, '1.2']\n";
    let run_id = manual(&mut store, p);
    let mut runner = Runner::new(RunnerConfig {
        lease: Duration::from_millis(400),
        ..config(1)
    });
    assert_eq!(
        drive(&mut runner, &mut store, &run_id, Duration::from_secs(20)),
        RunState::Succeeded
    );
    assert_eq!(store.attempts(&run_id).unwrap().len(), 1);
}

#[test]
fn output_over_the_cap_is_marked_truncated() {
    let mut store = Store::open_in_memory().unwrap();
    // 1.5 MiB of output; the RF-004 cap keeps 1 MiB.
    let p = "version: 1\nname: big\ntasks:\n  loud:\n    command: [sh, -c, 'head -c 1572864 /dev/zero']\n";
    let run_id = manual(&mut store, p);
    let mut runner = Runner::new(config(1));
    assert_eq!(
        drive(&mut runner, &mut store, &run_id, Duration::from_secs(30)),
        RunState::Succeeded
    );
    let attempt = &store.attempts(&run_id).unwrap()[0];
    let chunks = store.logs(attempt.attempt_id, None, 1000).unwrap();
    let kept: usize = chunks
        .iter()
        .filter(|c| c.stream == LogStream::Stdout)
        .map(|c| c.data.len())
        .sum();
    assert_eq!(kept, 1024 * 1024);
    let system: Vec<_> = chunks
        .iter()
        .filter(|c| c.stream == LogStream::System)
        .collect();
    assert_eq!(system.len(), 1);
    assert!(String::from_utf8_lossy(&system[0].data).contains("stdout"));
}
