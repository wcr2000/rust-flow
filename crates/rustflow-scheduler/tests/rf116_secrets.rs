//! RF-116 part 2: secret providers, resolution at task start and redaction.
//! See specs/RF-116-secrets-and-variables.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;
use std::time::{Duration, Instant};

use rustflow_core::{Clock, RunState, SystemClock, TaskState, UnixMillis};
use rustflow_dag::SecretRef;
use rustflow_scheduler::{MAX_SECRET_BYTES, Runner, RunnerConfig, SecretConfig, create_manual_run};
use rustflow_storage::{LogStream, Store};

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

    fn write(&self, name: &str, bytes: &[u8]) -> PathBuf {
        let p = self.path(name);
        if let Some(parent) = p.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&p, bytes).unwrap();
        p
    }

    fn script(&self, name: &str, body: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt as _;
        let p = self.write(name, format!("#!/bin/sh\n{body}\n").as_bytes());
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        p
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn now() -> UnixMillis {
    SystemClock.now()
}

fn lookup(name: &str) -> Option<String> {
    match name {
        "API_TOKEN" => Some("env-secret-value-456".to_owned()),
        "SHORT" => Some("abc".to_owned()),
        "RUSTFLOW_DATABASE_URL" => Some("postgres://user:pass@db/rustflow".to_owned()),
        _ => None,
    }
}

fn reference(provider: &str, name: &str, field: Option<&str>) -> SecretRef {
    SecretRef {
        provider: provider.to_owned(),
        name: name.to_owned(),
        field: field.map(str::to_owned),
    }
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

/// The stdout, stderr and system text of one attempt.
fn streams(store: &Store, attempt_id: i64) -> (String, String, String) {
    let mut out = (String::new(), String::new(), String::new());
    for c in store.logs(attempt_id, None, 1000).unwrap() {
        let s = String::from_utf8_lossy(&c.data).into_owned();
        match c.stream {
            LogStream::Stdout => out.0.push_str(&s),
            LogStream::Stderr => out.1.push_str(&s),
            LogStream::System => out.2.push_str(&s),
        }
    }
    out
}

fn run_pipeline(store: &mut Store, pipeline: &str, config: RunnerConfig) -> (String, RunState) {
    let run_id = create_manual_run(store, pipeline, None, now())
        .unwrap()
        .run_id()
        .to_owned();
    let mut runner = Runner::new(config);
    let state = drive(&mut runner, store, &run_id);
    (run_id, state)
}

#[test]
fn env_and_file_secrets_resolve_at_task_start_and_are_redacted() {
    let d = TempDir::new("rf116-redact");
    let creds = "{\"password\": \"file-secret-value-123\", \"user\": \"svc\"}";
    let creds_path = d.write("secrets/db/creds.json", creds.as_bytes());
    let pipeline = format!(
        "version: 1\nname: secrets\ntasks:\n  show:\n    command:\n      - sh\n      - -c\n      - |\n        \
         printf 'pw=%s\\n' \"$DB_PASSWORD\"\n        \
         printf 'tok=%s\\n' \"$API_TOKEN\"\n        \
         cat '{}'\n    env:\n      DB_PASSWORD: {{secret: \"file:db/creds.json#password\"}}\n      API_TOKEN: {{secret: \"env:API_TOKEN\"}}\n",
        creds_path.display()
    );
    let mut store = Store::open_for_tests().unwrap();
    let config = RunnerConfig {
        parallel: 1,
        env_lookup: lookup,
        secrets: SecretConfig {
            dir: Some(d.path("secrets")),
            ..SecretConfig::default()
        },
        ..RunnerConfig::default()
    };
    let (run_id, state) = run_pipeline(&mut store, &pipeline, config);
    assert_eq!(state, RunState::Succeeded);
    let attempt = store.attempts(&run_id).unwrap().pop().unwrap();
    let (out, err, system) = streams(&store, attempt.attempt_id);
    assert_eq!(
        out, "pw=[REDACTED]\ntok=[REDACTED]\n[REDACTED]",
        "the field value and the whole provider text are redacted"
    );
    assert_eq!(err, "");
    assert_eq!(system, "");
    for needle in ["file-secret-value-123", "env-secret-value-456", creds] {
        assert!(!out.contains(needle), "stdout leaked {needle}");
    }
    // Nothing stored in the logs holds either secret.
    for a in store.attempts(&run_id).unwrap() {
        for c in store.logs(a.attempt_id, None, 1000).unwrap() {
            let text = String::from_utf8_lossy(&c.data);
            assert!(!text.contains("file-secret-value-123"), "{text}");
            assert!(!text.contains("env-secret-value-456"), "{text}");
        }
    }
}

#[test]
fn short_secret_values_resolve_but_are_not_redacted() {
    let pipeline = "version: 1\nname: short\ntasks:\n  t:\n    command: [sh, -c, 'echo \"s=$S\"']\n    env:\n      S: {secret: \"env:SHORT\"}\n";
    let mut store = Store::open_for_tests().unwrap();
    let (run_id, state) = run_pipeline(
        &mut store,
        pipeline,
        RunnerConfig {
            parallel: 1,
            env_lookup: lookup,
            ..RunnerConfig::default()
        },
    );
    assert_eq!(state, RunState::Succeeded);
    let attempt = store.attempts(&run_id).unwrap().pop().unwrap();
    let (out, _, _) = streams(&store, attempt.attempt_id);
    assert_eq!(
        out, "s=abc\n",
        "values under 4 bytes are not redacted (RF-008)"
    );
}

#[test]
fn file_secret_is_used_verbatim_including_line_breaks() {
    let d = TempDir::new("rf116-verbatim");
    let content = "line-one-secret\nline-two-secret\n";
    let path = d.write("secrets/verb/creds.txt", content.as_bytes());
    // The task succeeds only when the variable is the file's exact bytes.
    let pipeline = format!(
        "version: 1\nname: verb\ntasks:\n  check:\n    command:\n      - sh\n      - -c\n      - |\n        \
         printf '%s' \"$PW\" | cmp -s - '{}'\n    env:\n      PW: {{secret: \"file:verb/creds.txt\"}}\n",
        path.display()
    );
    let mut store = Store::open_for_tests().unwrap();
    let (_, state) = run_pipeline(
        &mut store,
        &pipeline,
        RunnerConfig {
            parallel: 1,
            env_lookup: lookup,
            secrets: SecretConfig {
                dir: Some(d.path("secrets")),
                ..SecretConfig::default()
            },
            ..RunnerConfig::default()
        },
    );
    assert_eq!(state, RunState::Succeeded);
}

#[test]
fn field_selection_picks_a_string_member_of_a_json_object() {
    let d = TempDir::new("rf116-field");
    let creds = "{\"password\": \"json-secret-value\", \"count\": 3, \"nested\": {\"a\": \"b\"}}";
    d.write("secrets/ok.json", creds.as_bytes());
    d.write("secrets/list.json", b"[\"a\"]");
    d.write("secrets/bad.json", b"{not json");
    let cfg = SecretConfig {
        dir: Some(d.path("secrets")),
        ..SecretConfig::default()
    };

    // Without a field the whole resolved text is the value.
    let whole = cfg
        .resolve(&reference("file", "ok.json", None), lookup)
        .unwrap();
    assert_eq!(whole.value, creds);
    assert_eq!(whole.redact, vec![creds.to_owned()]);

    // With a field the member's string value is the value, and the whole
    // provider text is redacted as well.
    let picked = cfg
        .resolve(&reference("file", "ok.json", Some("password")), lookup)
        .unwrap();
    assert_eq!(picked.value, "json-secret-value");
    assert_eq!(
        picked.redact,
        vec![creds.to_owned(), "json-secret-value".to_owned()]
    );

    for (name, field, expected) in [
        ("list.json", "a", "not a JSON object"),
        ("bad.json", "a", "not a JSON object"),
        ("ok.json", "missing", "no member `missing`"),
        ("ok.json", "count", "not a string"),
        ("ok.json", "nested", "not a string"),
    ] {
        let err = cfg
            .resolve(&reference("file", name, Some(field)), lookup)
            .unwrap_err();
        assert!(err.contains(expected), "{err}");
        assert!(!err.contains("json-secret-value"), "{err}");
    }
}

#[test]
fn provider_failures_name_the_reference_and_never_a_value() {
    let d = TempDir::new("rf116-fail");
    d.write(
        "secrets/big.txt",
        "x".repeat(MAX_SECRET_BYTES + 1).as_bytes(),
    );
    d.write("secrets/bad.bin", &[0xff, 0xfe]);
    let outside = d.write("outside.txt", b"outside-secret-value");
    let cfg = SecretConfig {
        dir: Some(d.path("secrets")),
        ..SecretConfig::default()
    };
    let err = |cfg: &SecretConfig, r: SecretRef| cfg.resolve(&r, lookup).unwrap_err();

    let e = err(&cfg, reference("vault", "db/password", None));
    assert!(e.contains("vault"), "{e}");
    assert!(e.contains("unknown secret provider"), "{e}");

    let e = err(&cfg, reference("env", "NOT_SET_ANYWHERE", None));
    assert!(
        e.contains("NOT_SET_ANYWHERE") && e.contains("not set"),
        "{e}"
    );

    let e = err(&cfg, reference("env", "RUSTFLOW_DATABASE_URL", None));
    assert!(e.contains("RUSTFLOW_DATABASE_URL"), "{e}");
    assert!(!e.contains("pass@db") && !e.contains("postgres://"), "{e}");

    let e = err(
        &SecretConfig::default(),
        reference("file", "db/creds.json", None),
    );
    assert!(e.contains("RUSTFLOW_SECRETS_DIR"), "{e}");

    let e = err(&cfg, reference("file", "no-such-file", None));
    assert!(
        e.contains("no-such-file") && e.contains("cannot be read"),
        "{e}"
    );

    for name in ["../outside.txt", "/etc/passwd", "db/../../outside.txt"] {
        let e = err(&cfg, reference("file", name, None));
        assert!(e.contains("escapes"), "{name}: {e}");
        assert!(!e.contains("outside-secret-value"), "{e}");
    }

    // A symlink inside the directory must not lead outside it.
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&outside, d.path("secrets/escape.txt")).unwrap();
        let e = err(&cfg, reference("file", "escape.txt", None));
        assert!(e.contains("escapes"), "{e}");
        assert!(!e.contains("outside-secret-value"), "{e}");
    }

    let e = err(&cfg, reference("file", "big.txt", None));
    assert!(e.contains("larger than"), "{e}");

    let e = err(&cfg, reference("file", "bad.bin", None));
    assert!(e.contains("not UTF-8"), "{e}");

    let e = err(
        &SecretConfig::default(),
        reference("command", "api/token", None),
    );
    assert!(e.contains("RUSTFLOW_SECRET_COMMAND"), "{e}");
}

#[test]
fn command_provider_runs_the_helper_with_the_name_as_its_only_argument() {
    let d = TempDir::new("rf116-helper");
    let helper = d.script("helper.sh", "printf 'argc=%s arg=%s\n\n' \"$#\" \"$1\"");
    let cfg = SecretConfig {
        command: Some(helper),
        command_timeout: Duration::from_secs(10),
        ..SecretConfig::default()
    };
    let resolved = cfg
        .resolve(&reference("command", "prod/db.password-1_x", None), lookup)
        .unwrap();
    assert_eq!(resolved.value, "argc=1 arg=prod/db.password-1_x");
    assert_eq!(resolved.redact, vec![resolved.value.clone()]);

    // A field picks one member of the JSON object the helper printed.
    let json_helper = d.script("json.sh", "printf '{\"password\": \"cli-secret-value\"}\n'");
    let json_cfg = SecretConfig {
        command: Some(json_helper),
        command_timeout: Duration::from_secs(10),
        ..SecretConfig::default()
    };
    let fielded = json_cfg
        .resolve(&reference("command", "anything", Some("password")), lookup)
        .unwrap();
    assert_eq!(fielded.value, "cli-secret-value");
    assert_eq!(
        fielded.redact,
        vec![
            "{\"password\": \"cli-secret-value\"}".to_owned(),
            "cli-secret-value".to_owned()
        ]
    );
}

#[test]
fn command_provider_failures_are_bounded_and_never_echo_output() {
    let d = TempDir::new("rf116-helper-fail");
    let run = |body: &str, timeout: Duration| {
        let helper = d.script(&format!("h-{}.sh", body.len()), body);
        SecretConfig {
            command: Some(helper),
            command_timeout: timeout,
            ..SecretConfig::default()
        }
        .resolve(&reference("command", "api/token", None), lookup)
        .unwrap_err()
    };

    let e = run(
        "echo 'stderr-secret-do-not-store' >&2; exit 3",
        Duration::from_secs(5),
    );
    assert!(e.contains("exited with status 3"), "{e}");
    assert!(!e.contains("stderr-secret-do-not-store"), "{e}");

    let e = run(
        "head -c 70000 /dev/zero | tr '\\0' x",
        Duration::from_secs(10),
    );
    assert!(e.contains("more than"), "{e}");

    let e = run("printf '\\377\\376'", Duration::from_secs(10));
    assert!(e.contains("not UTF-8"), "{e}");

    let started = Instant::now();
    let e = run("exec sleep 5", Duration::from_millis(200));
    assert!(e.contains("did not finish"), "{e}");
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "the timeout is enforced"
    );

    let e = run("kill -TERM $$", Duration::from_secs(5));
    assert!(e.contains("signal"), "{e}");
}

#[test]
fn a_secret_helper_open_for_writing_is_retried_until_it_starts() {
    let d = TempDir::new("rf116-busy");
    let helper = d.script("h-busy.sh", "echo busy-secret-value");
    // A helper that a process still has open for writing cannot be executed
    // (ETXTBSY, "Text file busy"): the provider waits for the writer to close
    // it instead of failing the attempt (RSI-002, backlog B09).
    let held = std::fs::OpenOptions::new()
        .write(true)
        .open(&helper)
        .expect("hold the helper open for writing");
    let release = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(80));
        drop(held);
    });
    let value = SecretConfig {
        command: Some(helper),
        command_timeout: Duration::from_secs(10),
        ..SecretConfig::default()
    }
    .resolve(&reference("command", "api/token", None), lookup)
    .expect("the helper starts once the writer closes it");
    release.join().expect("the writer thread");
    assert_eq!(value.value, "busy-secret-value");
}

#[test]
fn a_secret_reference_failure_fails_the_attempt_before_start_and_retries() {
    let pipeline = "version: 1\nname: badenv\ntasks:\n  t:\n    command: [sh, -c, 'echo started']\n    env:\n      DB_PASSWORD: {secret: \"vault:db/password\"}\n    max_attempts: 2\n    retry_delay_seconds: 0\n    idempotent: true\n";
    let mut store = Store::open_for_tests().unwrap();
    let (run_id, state) = run_pipeline(
        &mut store,
        pipeline,
        RunnerConfig {
            parallel: 1,
            ..RunnerConfig::default()
        },
    );
    assert_eq!(state, RunState::Failed);
    let attempts = store.attempts(&run_id).unwrap();
    assert_eq!(attempts.len(), 2, "the retry policy applies (RF-005)");
    for a in &attempts {
        let err = a.error.clone().unwrap_or_default();
        assert!(err.contains("task variable DB_PASSWORD"), "{err}");
        assert!(err.contains("vault:db/password"), "{err}");
        assert!(err.contains("unknown secret provider"), "{err}");
        assert_eq!(a.exit_code, None, "no process was started");
        let (out, errstream, system) = streams(&store, a.attempt_id);
        assert_eq!(out, "", "the task command never ran");
        assert_eq!(errstream, "");
        assert!(system.contains("task variable DB_PASSWORD"), "{system}");
    }
}

#[test]
fn each_attempt_resolves_its_secret_again() {
    let d = TempDir::new("rf116-again");
    d.write("secrets/tok", b"first-secret-value");
    let pipeline = "version: 1\nname: flip\ntasks:\n  t:\n    command: [sh, -c, 'test \"$TOK\" = second-secret-value']\n    env:\n      TOK: {secret: \"file:tok\"}\n    max_attempts: 2\n    retry_delay_seconds: 1\n    idempotent: true\n";
    let mut store = Store::open_for_tests().unwrap();
    let run_id = create_manual_run(&mut store, pipeline, None, now())
        .unwrap()
        .run_id()
        .to_owned();
    let mut runner = Runner::new(RunnerConfig {
        parallel: 1,
        secrets: SecretConfig {
            dir: Some(d.path("secrets")),
            ..SecretConfig::default()
        },
        ..RunnerConfig::default()
    });
    // First attempt: the file still holds the old value, so the task fails.
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        runner.step(&mut store, now()).unwrap();
        if store.attempts(&run_id).unwrap().len() == 1 && runner.active() == 0 {
            break;
        }
        assert!(Instant::now() < deadline, "first attempt did not finish");
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        store.task(&run_id, "t").unwrap().unwrap().state,
        TaskState::RetryWait,
        "the failed attempt is waiting for its retry"
    );
    // Rotate the secret before the retry starts.
    d.write("secrets/tok", b"second-secret-value");
    assert_eq!(drive(&mut runner, &mut store, &run_id), RunState::Succeeded);
    let attempts = store.attempts(&run_id).unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].exit_code, Some(1));
    assert_eq!(attempts[1].exit_code, Some(0));
    // Neither value was ever written to the logs.
    for a in &attempts {
        let (out, err, system) = streams(&store, a.attempt_id);
        for text in [&out, &err, &system] {
            assert!(!text.contains("first-secret-value"), "{text}");
            assert!(!text.contains("second-secret-value"), "{text}");
        }
    }
}
