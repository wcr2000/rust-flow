//! RF-113: a process task's `resources.memory` is enforced per attempt in a
//! cgroup v2 on Linux, and refused where the host cannot enforce it
//! (ADR-033). See specs/RF-113-worker-pool.md.
//!
//! A host with cgroup v2 delegation runs the task under the limit; a host
//! without it (a CI runner, most developer machines) refuses the attempt
//! before the process starts. Both are correct; running the task unlimited
//! is not.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::Duration;

use rustflow_executor::{CancelToken, ChunkData, ProcessEnd, ProcessOutcome, ProcessSpec, run};

/// A shell string that doubles until it holds 64 MiB: over any limit used
/// here, so a host that enforces the limit must stop it.
const HOG: &str = "s=a; i=0; while [ $i -lt 26 ]; do s=$s$s; i=$((i+1)); done; echo ${#s}";

fn limited(argv: &[&str], bytes: u64) -> ProcessSpec {
    let mut spec = ProcessSpec::new(argv.iter().map(|s| (*s).to_owned()).collect());
    spec.task = Some("t".to_owned());
    spec.memory_bytes = Some(bytes);
    spec.timeout = Some(Duration::from_secs(30));
    spec
}

fn collect(spec: &ProcessSpec) -> (ProcessOutcome, String) {
    let mut out = Vec::new();
    let outcome = run(spec, &CancelToken::new(), &mut |c| {
        if let ChunkData::Bytes(b) = c.data {
            out.extend_from_slice(&b);
        }
    });
    (outcome, String::from_utf8_lossy(&out).into_owned())
}

/// Whether this host can create the attempt's cgroup at all.
fn host_enforces_limits() -> bool {
    let probe = limited(&["/bin/sh", "-c", "true"], 64 << 20);
    !matches!(collect(&probe).0.end, ProcessEnd::SpawnFailed(_))
}

#[test]
fn a_limit_the_host_cannot_enforce_refuses_the_attempt() {
    if host_enforces_limits() {
        return; // the other tests cover that host
    }
    let (outcome, text) = collect(&limited(&["/bin/sh", "-c", "echo started"], 64 << 20));
    match &outcome.end {
        ProcessEnd::SpawnFailed(message) => {
            assert!(message.contains("task t"), "{message}");
            assert!(message.contains("resources.memory"), "{message}");
            assert!(message.contains("the task was not started"), "{message}");
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    assert!(
        !text.contains("started"),
        "the task must not have run: {text}"
    );
}

#[test]
fn a_task_under_its_limit_runs_when_the_host_enforces_it() {
    if !host_enforces_limits() {
        return; // a host without delegation is covered above
    }
    let (outcome, text) = collect(&limited(&["/bin/sh", "-c", "echo ok"], 64 << 20));
    assert_eq!(outcome.end, ProcessEnd::Exited(0));
    assert_eq!(text.trim(), "ok");
}

#[test]
fn a_task_over_its_limit_is_killed_by_the_kernel() {
    if !host_enforces_limits() {
        return;
    }
    let (outcome, _) = collect(&limited(&["/bin/sh", "-c", HOG], 16 << 20));
    assert_eq!(
        outcome.end,
        ProcessEnd::Signaled(9),
        "an allocation over memory.max is an OOM kill"
    );
}

#[test]
fn a_limited_task_never_succeeds_over_its_limit() {
    // The invariant that holds on every host: a task asking for 16 MiB and
    // touching 64 MiB either is refused or is killed, never succeeds.
    let (outcome, text) = collect(&limited(&["/bin/sh", "-c", HOG], 16 << 20));
    match &outcome.end {
        ProcessEnd::SpawnFailed(message) => {
            assert!(message.contains("task t"), "{message}");
            assert!(message.contains("resources.memory"), "{message}");
            assert!(text.is_empty(), "a refused task writes nothing: {text}");
        }
        ProcessEnd::Signaled(9) => {}
        other => panic!("a task over its limit ended {other:?}"),
    }
}

#[test]
fn a_spec_without_a_limit_is_unchanged() {
    let spec = ProcessSpec::new(["/bin/sh", "-c", "echo ok"].map(str::to_owned).to_vec());
    assert!(spec.memory_bytes.is_none());
    let (outcome, text) = collect(&spec);
    assert_eq!(outcome.end, ProcessEnd::Exited(0));
    assert_eq!(text.trim(), "ok");
}
