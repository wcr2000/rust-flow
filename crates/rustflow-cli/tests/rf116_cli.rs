//! RF-116 part 2 end to end with the real binary: secret providers configured
//! from the environment, resolution at task start, redacted logs, and a
//! refused start on invalid provider configuration.
//! See specs/RF-116-secrets-and-variables.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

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

    fn write(&self, name: &str, text: &str) -> PathBuf {
        let p = self.path(name);
        if let Some(parent) = p.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&p, text).unwrap();
        p
    }

    fn script(&self, name: &str, body: &str) -> PathBuf {
        let p = self.write(name, &format!("#!/bin/sh\n{body}\n"));
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        p
    }

    fn state(&self) -> String {
        self.path("state").display().to_string()
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

/// A command with the ambient RustFlow and secret-provider settings removed.
fn cmd(args: &[&str]) -> Command {
    let mut c = Command::new(BIN);
    c.args(args)
        .env_remove("RUSTFLOW_HOME")
        .env_remove("RUSTFLOW_LOG_FORMAT")
        .env_remove("RUSTFLOW_API_TOKEN")
        .env_remove("RUSTFLOW_SECRETS_DIR")
        .env_remove("RUSTFLOW_SECRET_COMMAND");
    c
}

fn rustflow(args: &[&str]) -> Output {
    cmd(args).output().unwrap()
}

const PLAIN: &str = "version: 1\nname: plain\ntasks:\n  t:\n    command: [sh, -c, 'echo ok']\n";

#[test]
fn invalid_secret_provider_configuration_refuses_to_start() {
    let d = TempDir::new("rf116-off");
    let pipeline = d.write("plain.yaml", PLAIN);
    let pipelines_dir = d.path("dags");
    std::fs::create_dir_all(&pipelines_dir).unwrap();
    std::fs::write(pipelines_dir.join("plain.yaml"), PLAIN).unwrap();
    let state = d.state();
    let missing = d.path("no-such-dir");
    let not_exec = d.write("plain-helper.txt", "not executable");

    // `run`: a directory variable that names nothing.
    let o = cmd(&["run", pipeline.to_str().unwrap(), "--state-dir", &state])
        .env("RUSTFLOW_SECRETS_DIR", &missing)
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(2), "{}", text(&o.stderr));
    let err = text(&o.stderr);
    assert!(
        err.contains("RUSTFLOW_SECRETS_DIR") && err.contains("cannot be read"),
        "{err}"
    );
    assert!(!d.path("state").exists(), "no store was created");

    // `run`: a directory variable that names a regular file.
    let o = cmd(&["run", pipeline.to_str().unwrap(), "--state-dir", &state])
        .env("RUSTFLOW_SECRETS_DIR", &not_exec)
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(2), "{}", text(&o.stderr));
    let err = text(&o.stderr);
    assert!(
        err.contains("RUSTFLOW_SECRETS_DIR") && err.contains("not a directory"),
        "{err}"
    );
    assert!(!d.path("state").exists(), "no store was created");

    // `worker`: a helper that is not executable.
    let o = cmd(&["worker", "--state-dir", &state])
        .env("RUSTFLOW_SECRET_COMMAND", &not_exec)
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(2), "{}", text(&o.stderr));
    let err = text(&o.stderr);
    assert!(
        err.contains("RUSTFLOW_SECRET_COMMAND") && err.contains("not executable"),
        "{err}"
    );

    // `serve`: refuses before it binds or opens the store.
    let o = cmd(&[
        "serve",
        "--pipelines",
        pipelines_dir.to_str().unwrap(),
        "--bind",
        "127.0.0.1:0",
        "--state-dir",
        &state,
    ])
    .env("RUSTFLOW_SECRETS_DIR", &missing)
    .output()
    .unwrap();
    assert_eq!(o.status.code(), Some(2), "{}", text(&o.stderr));
    assert!(
        text(&o.stderr).contains("RUSTFLOW_SECRETS_DIR"),
        "{}",
        text(&o.stderr)
    );
    assert!(!d.path("state").exists(), "no store was created");

    // A valid configuration lets `run` start (an empty file helper, no secrets used).
    let o = cmd(&["run", pipeline.to_str().unwrap(), "--state-dir", &state])
        .env("RUSTFLOW_SECRETS_DIR", d.path("."))
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
}

const FILE_SECRET: &str = "cli-file-secret-1234";
const CMD_SECRET: &str = "cli-command-secret-5678";

#[test]
fn run_resolves_file_and_command_secrets_and_redacts_logs() {
    let d = TempDir::new("rf116-run");
    let creds = format!("{{\"password\": \"{FILE_SECRET}\", \"user\": \"svc\"}}");
    d.write("secrets/db/creds.json", &creds);
    let helper = d.script("helper.sh", &format!("printf '{CMD_SECRET}\\n\\n'"));
    let pipeline = d.write(
        "secretive.yaml",
        "version: 1\nname: secretive\ntasks:\n  show:\n    command:\n      - sh\n      - -c\n      - |\n        printf 'pw=%s api=%s\\n' \"$DB_PASSWORD\" \"$API\"\n    env:\n      DB_PASSWORD: {secret: \"file:db/creds.json#password\"}\n      API: {secret: \"command:api/token\"}\n",
    );
    let state = d.state();
    let o = cmd(&["run", pipeline.to_str().unwrap(), "--state-dir", &state])
        .env("RUSTFLOW_SECRETS_DIR", d.path("secrets"))
        .env("RUSTFLOW_SECRET_COMMAND", &helper)
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    let run_id = text(&o.stdout)
        .lines()
        .next()
        .unwrap()
        .trim_start_matches("run ")
        .to_owned();

    let o = rustflow(&["logs", &run_id, "--state-dir", &state]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    let logs = text(&o.stdout);
    assert!(logs.contains("pw=[REDACTED] api=[REDACTED]"), "{logs}");
    for needle in [FILE_SECRET, CMD_SECRET, "\"svc\""] {
        assert!(!logs.contains(needle), "logs hold {needle}: {logs}");
    }
    // Neither resolved value is anywhere in the database file.
    let db = std::fs::read(Path::new(&state).join("rustflow.db")).unwrap();
    for needle in [FILE_SECRET, CMD_SECRET] {
        assert!(
            !db.windows(needle.len()).any(|w| w == needle.as_bytes()),
            "secret found in the database file"
        );
    }
}
