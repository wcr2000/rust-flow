//! RF-004: local subprocess executor. See specs/RF-004-local-executor.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use rustflow_executor::{
    CancelToken, ChunkData, Executor, OutputChunk, ProcessEnd, ProcessOutcome, ProcessSpec, Stream,
    run,
};

fn spec(argv: &[&str]) -> ProcessSpec {
    ProcessSpec::new(argv.iter().map(|s| (*s).to_owned()).collect())
}

struct Collected {
    outcome: ProcessOutcome,
    chunks: Vec<OutputChunk>,
}

impl Collected {
    fn bytes(&self, stream: Stream) -> Vec<u8> {
        self.chunks
            .iter()
            .filter(|c| c.stream == stream)
            .filter_map(|c| match &c.data {
                ChunkData::Bytes(b) => Some(b.clone()),
                ChunkData::Truncated => None,
            })
            .flatten()
            .collect()
    }
    fn text(&self, stream: Stream) -> String {
        String::from_utf8(self.bytes(stream)).expect("utf8")
    }
}

fn collect(spec: &ProcessSpec) -> Collected {
    collect_with(spec, &CancelToken::new())
}

fn collect_with(spec: &ProcessSpec, cancel: &CancelToken) -> Collected {
    let mut chunks = Vec::new();
    let outcome = run(spec, cancel, &mut |c| chunks.push(c));
    Collected { outcome, chunks }
}

/// Whether `pid` is a live (not zombie) process, waiting up to 3 s for it to go.
fn gone_within(pid: i32, limit: Duration) -> bool {
    let deadline = Instant::now() + limit;
    loop {
        if !alive(pid) {
            return true;
        }
        if Instant::now() > deadline {
            return false;
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn alive(pid: i32) -> bool {
    use nix::sys::signal::kill;
    use nix::unistd::Pid;
    if kill(Pid::from_raw(pid), None).is_err() {
        return false;
    }
    // A zombie still answers kill(pid, 0); on Linux check its state.
    match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(stat) => stat
            .rsplit_once(')')
            .map(|(_, rest)| !rest.trim_start().starts_with('Z'))
            .unwrap_or(true),
        Err(_) => !cfg!(target_os = "linux"),
    }
}

#[test]
fn arguments_are_passed_without_a_shell() {
    let c = collect(&spec(&["echo", "$HOME", "a;b", "*", "`id`", "x y"]));
    assert_eq!(c.outcome.end, ProcessEnd::Exited(0));
    assert_eq!(c.text(Stream::Stdout), "$HOME a;b * `id` x y\n");
}

#[test]
fn exit_status_is_captured() {
    assert_eq!(collect(&spec(&["true"])).outcome.end, ProcessEnd::Exited(0));
    assert!(collect(&spec(&["true"])).outcome.success());
    assert_eq!(
        collect(&spec(&["false"])).outcome.end,
        ProcessEnd::Exited(1)
    );
    let seven = collect(&spec(&["sh", "-c", "exit 7"])).outcome;
    assert_eq!(seven.end, ProcessEnd::Exited(7));
    assert!(!seven.success());
    assert_eq!(
        collect(&spec(&["sh", "-c", "kill -KILL $$"])).outcome.end,
        ProcessEnd::Signaled(9)
    );
}

#[test]
fn spawn_failures_are_reported() {
    let missing = collect(&spec(&["/nonexistent/rustflow-test-program"])).outcome;
    assert!(
        matches!(&missing.end, ProcessEnd::SpawnFailed(m) if m.contains("rustflow-test-program")),
        "{missing:?}"
    );
    let empty = collect(&ProcessSpec::new(Vec::new())).outcome;
    assert!(matches!(empty.end, ProcessEnd::SpawnFailed(_)), "{empty:?}");
}

#[test]
fn environment_is_clean_plus_allow_list_plus_task_env() {
    let mut s = spec(&["env"]);
    s.env = BTreeMap::from([("RUSTFLOW_TASK_VAR".to_owned(), "value 1".to_owned())]);
    let c = collect(&s);
    assert!(c.outcome.success());
    let out = c.text(Stream::Stdout);
    let keys: Vec<&str> = out.lines().filter_map(|l| l.split('=').next()).collect();
    assert!(
        out.lines().any(|l| l == "RUSTFLOW_TASK_VAR=value 1"),
        "{out}"
    );
    // cargo sets CARGO_MANIFEST_DIR for the test process; it must not leak.
    assert!(std::env::var_os("CARGO_MANIFEST_DIR").is_some());
    assert!(!keys.contains(&"CARGO_MANIFEST_DIR"), "{out}");
    if std::env::var_os("PATH").is_some() {
        assert!(keys.contains(&"PATH"), "{out}");
    }
    for k in &keys {
        assert!(
            rustflow_executor::INHERITED_ENV.contains(k) || *k == "RUSTFLOW_TASK_VAR",
            "unexpected variable {k}"
        );
    }
}

#[test]
fn environment_values_are_not_in_debug_output() {
    let mut s = spec(&["true"]);
    s.env = BTreeMap::from([("TOKEN".to_owned(), "s3cr3t-value".to_owned())]);
    let dbg = format!("{s:?}");
    assert!(dbg.contains("TOKEN"), "{dbg}");
    assert!(!dbg.contains("s3cr3t-value"), "{dbg}");
}

#[test]
fn working_directory_is_applied() {
    let dir = std::env::temp_dir().canonicalize().expect("tmp");
    let mut s = spec(&["pwd", "-P"]);
    s.cwd = Some(dir.clone());
    let c = collect(&s);
    assert_eq!(c.text(Stream::Stdout).trim_end(), dir.to_string_lossy());
}

#[test]
fn timeout_stops_the_process() {
    let mut s = spec(&["sleep", "30"]);
    s.timeout = Some(Duration::from_millis(200));
    let started = Instant::now();
    let c = collect(&s);
    assert_eq!(c.outcome.end, ProcessEnd::TimedOut);
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    assert!(c.outcome.duration >= Duration::from_millis(200));
}

#[test]
fn sigkill_follows_sigterm_after_the_grace_period() {
    // Both sh and sleep inherit the ignored SIGTERM, so only SIGKILL stops them.
    let mut s = spec(&["sh", "-c", "trap '' TERM; sleep 30"]);
    s.timeout = Some(Duration::from_millis(100));
    s.grace = Duration::from_millis(400);
    let started = Instant::now();
    let c = collect(&s);
    let took = started.elapsed();
    assert_eq!(c.outcome.end, ProcessEnd::TimedOut);
    assert!(took >= Duration::from_millis(500), "{took:?}");
    assert!(took < Duration::from_secs(5), "{took:?}");
}

#[test]
fn timeout_kills_the_whole_process_group() {
    let mut s = spec(&["sh", "-c", "sleep 30 & echo $!; wait"]);
    s.timeout = Some(Duration::from_millis(300));
    let c = collect(&s);
    assert_eq!(c.outcome.end, ProcessEnd::TimedOut);
    let child: i32 = c.text(Stream::Stdout).trim().parse().expect("child pid");
    assert!(
        gone_within(child, Duration::from_secs(3)),
        "child {child} survived"
    );
}

#[test]
fn background_children_do_not_outlive_a_finished_task() {
    // The leader exits at once; the background sleep would keep stdout open.
    let started = Instant::now();
    let c = collect(&spec(&["sh", "-c", "sleep 30 & echo $!"]));
    assert_eq!(c.outcome.end, ProcessEnd::Exited(0));
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    assert!(c.outcome.stdout.complete);
    let child: i32 = c.text(Stream::Stdout).trim().parse().expect("child pid");
    assert!(
        gone_within(child, Duration::from_secs(3)),
        "child {child} survived"
    );
}

#[test]
fn cancel_stops_a_running_process() {
    let cancel = CancelToken::new();
    let remote = cancel.clone();
    let t = thread::spawn(move || {
        thread::sleep(Duration::from_millis(200));
        remote.cancel();
    });
    let started = Instant::now();
    let c = collect_with(&spec(&["sleep", "30"]), &cancel);
    t.join().expect("cancel thread");
    assert_eq!(c.outcome.end, ProcessEnd::Canceled);
    assert!(cancel.is_canceled());
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[test]
fn stdout_and_stderr_are_captured_as_ordered_chunks() {
    let c = collect(&spec(&[
        "sh",
        "-c",
        "printf out1; printf err1 >&2; sleep 0.05; printf out2; printf err2 >&2",
    ]));
    assert!(c.outcome.success());
    assert_eq!(c.text(Stream::Stdout), "out1out2");
    assert_eq!(c.text(Stream::Stderr), "err1err2");
    for w in c.chunks.windows(2) {
        assert!(w[0].seq < w[1].seq, "sequence numbers increase");
    }
    for stream in [Stream::Stdout, Stream::Stderr] {
        let mut expected = 0;
        for ch in c.chunks.iter().filter(|ch| ch.stream == stream) {
            assert_eq!(ch.offset, expected, "offsets are contiguous");
            if let ChunkData::Bytes(b) = &ch.data {
                assert!(!b.is_empty() && b.len() <= 8192);
                expected += b.len() as u64;
            }
        }
    }
    assert_eq!(c.outcome.stdout.kept, 8);
    assert_eq!(c.outcome.stderr.seen, 8);
    assert!(!c.outcome.stdout.truncated);
}

#[test]
fn output_beyond_the_cap_is_dropped_with_one_marker() {
    let mut s = spec(&["head", "-c", "300000", "/dev/zero"]);
    s.max_output_bytes = 1000;
    let c = collect(&s);
    assert_eq!(c.outcome.end, ProcessEnd::Exited(0), "child never blocked");
    assert_eq!(c.bytes(Stream::Stdout).len(), 1000);
    let st = c.outcome.stdout;
    assert_eq!(
        (st.seen, st.kept, st.truncated, st.complete),
        (300_000, 1000, true, true)
    );
    let markers: Vec<&OutputChunk> = c
        .chunks
        .iter()
        .filter(|ch| ch.data == ChunkData::Truncated)
        .collect();
    assert_eq!(markers.len(), 1);
    assert_eq!(markers[0].offset, 1000);
    assert_eq!(markers[0].stream, Stream::Stdout);
}

#[test]
fn output_under_the_cap_is_kept_whole() {
    let c = collect(&spec(&["head", "-c", "200000", "/dev/zero"]));
    assert_eq!(c.bytes(Stream::Stdout).len(), 200_000);
    assert!(!c.outcome.stdout.truncated);
}

#[test]
fn executor_never_runs_more_than_its_slots() {
    let exec = Executor::new(2);
    let peak = Arc::new(Mutex::new(0usize));
    let started = Instant::now();
    let mut handles = Vec::new();
    for _ in 0..6 {
        handles.push(exec.spawn(
            spec(&["sleep", "0.3"]),
            CancelToken::new(),
            Box::new(|_| {}),
        ));
        let mut p = peak.lock().unwrap();
        *p = (*p).max(exec.running());
    }
    // A third concurrent task is refused while both slots are busy.
    let sampler = {
        let exec = exec.clone();
        let peak = Arc::clone(&peak);
        thread::spawn(move || {
            for _ in 0..40 {
                let mut p = peak.lock().unwrap();
                *p = (*p).max(exec.running());
                drop(p);
                thread::sleep(Duration::from_millis(10));
            }
        })
    };
    for h in handles {
        assert!(h.join().success());
    }
    sampler.join().unwrap();
    assert_eq!(*peak.lock().unwrap(), 2);
    assert!(
        started.elapsed() >= Duration::from_millis(850),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(exec.running(), 0, "slots are released");
}

#[test]
fn try_spawn_refuses_when_full_and_slots_free_after_failures() {
    let exec = Executor::new(1);
    let cancel = CancelToken::new();
    let busy = exec
        .try_spawn(spec(&["sleep", "30"]), cancel.clone(), Box::new(|_| {}))
        .expect("first slot");
    assert!(
        exec.try_spawn(spec(&["true"]), CancelToken::new(), Box::new(|_| {}))
            .is_none()
    );
    cancel.cancel();
    assert_eq!(busy.join().end, ProcessEnd::Canceled);
    let failed = exec
        .try_spawn(
            spec(&["/nonexistent/x"]),
            CancelToken::new(),
            Box::new(|_| {}),
        )
        .expect("slot free again");
    assert!(matches!(failed.join().end, ProcessEnd::SpawnFailed(_)));
    assert_eq!(exec.running(), 0);
    let ok = exec
        .try_spawn(spec(&["true"]), CancelToken::new(), Box::new(|_| {}))
        .expect("slot free after a spawn failure");
    assert!(ok.join().success());
}

#[test]
fn sink_receives_chunks_from_spawned_tasks() {
    let exec = Executor::new(1);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink_seen = Arc::clone(&seen);
    let h = exec.spawn(
        spec(&["printf", "hello"]),
        CancelToken::new(),
        Box::new(move |c: OutputChunk| sink_seen.lock().unwrap().push(c)),
    );
    assert!(h.join().success());
    let got = seen.lock().unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].data, ChunkData::Bytes(b"hello".to_vec()));
}
