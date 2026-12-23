//! RF-121 end to end with the real binary: a producer run by `rustflow run`
//! starts the dataset-triggered pipeline that `serve` has loaded.
//! See specs/RF-121-dataset-triggers.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::sync::mpsc::channel;
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_rustflow");

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!("rustflow-{tag}-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
    fn state(&self) -> String {
        self.path("state").display().to_string()
    }
    fn write(&self, name: &str, text: &str) -> PathBuf {
        let p = self.path(name);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, text).unwrap();
        p
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn cmd(args: &[&str]) -> Command {
    let mut c = Command::new(BIN);
    c.args(args)
        .env_remove("RUSTFLOW_HOME")
        .env_remove("RUSTFLOW_LOG_FORMAT")
        .env_remove("RUSTFLOW_API_TOKEN");
    c
}

fn rustflow(args: &[&str]) -> Output {
    cmd(args).output().unwrap()
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

const LOAD: &str =
    "version: 1\nname: load\ntasks:\n  w:\n    command: [\"true\"]\n    produces: [orders]\n";
const REPORT: &str = "version: 1\nname: report\ntrigger: { datasets: [orders] }\ntasks:\n  b:\n    command: [sh, -c, 'echo built']\n";

#[test]
fn a_producer_run_starts_the_consumer_under_serve() {
    let d = TempDir::new("rf121-serve");
    let load = d.write("producers/load.yaml", LOAD);
    d.write("dags/report.yaml", REPORT);
    let mut child = cmd(&[
        "serve",
        "--pipelines",
        d.path("dags").to_str().unwrap(),
        "--bind",
        "127.0.0.1:0",
        "--state-dir",
        &d.state(),
    ])
    .stdout(Stdio::piped())
    .stderr(Stdio::null())
    .spawn()
    .unwrap();
    let out = child.stdout.take().unwrap();
    let (tx, rx) = channel();
    std::thread::spawn(move || {
        for line in BufReader::new(out).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match rx.recv_timeout(left) {
            Ok(l) if l.starts_with("listening on ") => break,
            Ok(_) => {}
            Err(e) => panic!("serve did not start: {e}"),
        }
    }

    let o = rustflow(&["run", load.to_str().unwrap(), "--state-dir", &d.state()]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));

    let deadline = Instant::now() + Duration::from_secs(30);
    let line = loop {
        let o = rustflow(&["status", "--workflow", "report", "--state-dir", &d.state()]);
        let s = text(&o.stdout);
        if let Some(l) = s.lines().find(|l| l.contains(" report succeeded ")) {
            break l.to_owned();
        }
        assert!(Instant::now() < deadline, "no succeeded report run: {s}");
        std::thread::sleep(Duration::from_millis(100));
    };
    let run_id = line.split(' ').next().unwrap();
    let detail = text(&rustflow(&["status", run_id, "--state-dir", &d.state()]).stdout);
    assert!(detail.contains(" key=dataset:1 "), "{detail}");

    let st = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(st.success());
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert_eq!(status.code(), Some(0));
            break;
        }
        assert!(Instant::now() < deadline, "serve did not stop");
        std::thread::sleep(Duration::from_millis(20));
    }
    // Exactly one dataset run.
    let all =
        text(&rustflow(&["status", "--workflow", "report", "--state-dir", &d.state()]).stdout);
    assert_eq!(all.lines().count(), 1, "{all}");
}

#[test]
fn dataset_update_records_events_that_serve_then_uses() {
    let d = TempDir::new("rf121-dataset");
    d.write("dags/report.yaml", REPORT);

    let mut child = cmd(&[
        "serve",
        "--pipelines",
        d.path("dags").to_str().unwrap(),
        "--bind",
        "127.0.0.1:0",
        "--state-dir",
        &d.state(),
    ])
    .stdout(Stdio::piped())
    .stderr(Stdio::null())
    .spawn()
    .unwrap();
    let out = child.stdout.take().unwrap();
    let (tx, rx) = channel();
    std::thread::spawn(move || {
        for line in BufReader::new(out).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match rx.recv_timeout(left) {
            Ok(l) if l.starts_with("listening on ") => break,
            Ok(_) => {}
            Err(e) => panic!("serve did not start: {e}"),
        }
    }

    // The trigger is registered now, so these two events are the ones it waits for.
    for n in 1..=2 {
        let o = rustflow(&["dataset", "update", "orders", "--state-dir", &d.state()]);
        assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
        assert_eq!(
            text(&o.stdout).trim(),
            format!("dataset orders updated (event {n})")
        );
    }

    // The run list has no key, so read the detail of each succeeded run: the
    // run for the second event is keyed dataset:2. A serve tick between the
    // two updates gives the first event a run of its own (dataset:1), so
    // either one or two runs appear.
    let deadline = Instant::now() + Duration::from_secs(30);
    let run_id = loop {
        let o = rustflow(&["status", "--workflow", "report", "--state-dir", &d.state()]);
        let s = text(&o.stdout);
        let mut found = None;
        for l in s.lines().filter(|l| l.contains(" report succeeded ")) {
            let id = l.split(' ').next().unwrap();
            let detail = text(&rustflow(&["status", id, "--state-dir", &d.state()]).stdout);
            if detail.contains(" key=dataset:2 ") {
                found = Some(id.to_owned());
                break;
            }
        }
        if let Some(id) = found {
            break id;
        }
        assert!(
            Instant::now() < deadline,
            "no succeeded report run for event 2: {s}"
        );
        std::thread::sleep(Duration::from_millis(100));
    };
    let detail = text(&rustflow(&["status", &run_id, "--state-dir", &d.state()]).stdout);
    assert!(detail.contains(" key=dataset:2 "), "{detail}");
    assert!(
        detail.contains("  dataset event 2 orders "),
        "the run records the event that started it: {detail}"
    );

    let st = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(st.success());
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert_eq!(status.code(), Some(0));
            break;
        }
        assert!(Instant::now() < deadline, "serve did not stop");
        std::thread::sleep(Duration::from_millis(20));
    }
    let all =
        text(&rustflow(&["status", "--workflow", "report", "--state-dir", &d.state()]).stdout);
    // A tick between the two updates uses the first event by a run of its
    // own, so the two events take one run (dataset:2) or two (dataset:1,
    // then dataset:2); either way every run is a succeeded dataset run.
    let lines: Vec<&str> = all.lines().collect();
    assert!(
        (1..=2).contains(&lines.len()),
        "one or two runs for the two events: {all}"
    );
    assert!(
        lines.iter().all(|l| l.contains(" report succeeded ")),
        "dataset-triggered runs succeeded: {all}"
    );
}

#[test]
fn dataset_update_refuses_bad_names_and_misuse() {
    let d = TempDir::new("rf121-dataset-bad");
    let o = rustflow(&["dataset", "update", "bad name", "--state-dir", &d.state()]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stdout));
    assert!(
        text(&o.stderr).contains("not a valid dataset name"),
        "{}",
        text(&o.stderr)
    );
    for args in [
        &["dataset"][..],
        &["dataset", "update"][..],
        &["dataset", "nope", "x"][..],
    ] {
        let o = rustflow(args);
        assert_eq!(o.status.code(), Some(2), "{args:?}: {}", text(&o.stderr));
        assert!(o.stdout.is_empty(), "{args:?}");
    }
}
