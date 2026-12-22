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

#[test]
fn variable_commands_manage_the_store_and_the_pipeline_reads_the_value() {
    let d = TempDir::new("rf116-vars");
    let pipeline = d.write(
        "vars.yaml",
        "version: 1\nname: vars\ntasks:\n  show:\n    command:\n      - sh\n      - -c\n      - |\n        printf 'endpoint=%s\\n' \"$ENDPOINT\"\n    env:\n      ENDPOINT: {variable: api_endpoint}\n",
    );
    let state = d.state();
    // A fresh state directory has no store to list.
    let o = rustflow(&["variable", "list", "--state-dir", &state]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    assert!(
        text(&o.stderr).contains("no RustFlow store"),
        "{}",
        text(&o.stderr)
    );

    let o = rustflow(&[
        "variable",
        "set",
        "api_endpoint",
        "https://v1.example",
        "--state-dir",
        &state,
    ]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    assert!(
        text(&o.stdout).contains("variable api_endpoint set"),
        "{}",
        text(&o.stdout)
    );
    let o = rustflow(&["variable", "list", "--state-dir", &state]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    assert!(
        text(&o.stdout).contains("api_endpoint=https://v1.example"),
        "{}",
        text(&o.stdout)
    );
    assert!(
        text(&o.stdout).contains("never used"),
        "a variable no task read yet: {}",
        text(&o.stdout)
    );

    // The task sees the stored value.
    let o = cmd(&["run", pipeline.to_str().unwrap(), "--state-dir", &state])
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
    assert!(
        text(&o.stdout).contains("endpoint=https://v1.example"),
        "{}",
        text(&o.stdout)
    );
    // The run recorded that it resolved the variable; list shows the time.
    let o = rustflow(&["variable", "list", "--state-dir", &state]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    assert!(
        text(&o.stdout).contains("last used ") && !text(&o.stdout).contains("never used"),
        "{}",
        text(&o.stdout)
    );

    // Changing the variable changes what the next run sees.
    let o = rustflow(&[
        "variable",
        "set",
        "api_endpoint",
        "https://v2.example",
        "--state-dir",
        &state,
    ]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    let o = cmd(&["run", pipeline.to_str().unwrap(), "--state-dir", &state])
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
    assert!(
        text(&o.stdout).contains("endpoint=https://v2.example"),
        "{}",
        text(&o.stdout)
    );

    // An invalid name and a missing delete are failures, not silent.
    let o = rustflow(&["variable", "set", "a.b", "v", "--state-dir", &state]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    assert!(
        text(&o.stderr).contains("variable name"),
        "{}",
        text(&o.stderr)
    );
    let o = rustflow(&["variable", "delete", "nope", "--state-dir", &state]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    assert!(text(&o.stderr).contains("not found"), "{}", text(&o.stderr));

    let o = rustflow(&["variable", "delete", "api_endpoint", "--state-dir", &state]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    let o = rustflow(&["variable", "list", "--state-dir", &state]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o.stderr));
    assert_eq!(text(&o.stdout).trim(), "", "{}", text(&o.stdout));

    // Usage errors for the argument shapes.
    for args in [
        &["variable"][..],
        &["variable", "set", "only-name"],
        &["variable", "delete"],
        &["variable", "bogus"],
        &["variable", "list", "extra"],
    ] {
        let o = rustflow(args);
        assert_eq!(o.status.code(), Some(2), "{args:?}: {}", text(&o.stderr));
    }
}

#[test]
fn variable_arguments_parse() {
    use rustflow_cli::{Command, VariableAction, parse_args};
    let p =
        |a: &[&str]| parse_args(&a.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>()).unwrap();
    assert_eq!(
        p(&["variable", "list", "--state-dir", "s"]),
        Command::Variable {
            action: VariableAction::List,
            state_dir: Some("s".into()),
        }
    );
    assert_eq!(
        p(&["variable", "set", "name", "value"]),
        Command::Variable {
            action: VariableAction::Set {
                name: "name".into(),
                value: "value".into(),
            },
            state_dir: None,
        }
    );
    assert_eq!(
        p(&["variable", "delete", "name"]),
        Command::Variable {
            action: VariableAction::Delete {
                name: "name".into(),
            },
            state_dir: None,
        }
    );
}
