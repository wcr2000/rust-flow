//! RF-007: command-line argument parsing.
//! See specs/RF-007-cli-and-api.md, section Commands.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::net::SocketAddr;
use std::path::PathBuf;

use rustflow_cli::{Command, parse_args, resolve_state_dir};

fn parse(args: &[&str]) -> Result<Command, String> {
    let v: Vec<String> = args.iter().map(|s| (*s).to_owned()).collect();
    parse_args(&v).map_err(|e| e.to_string())
}

fn err(args: &[&str]) -> String {
    match parse(args) {
        Err(e) => e,
        Ok(c) => panic!("{args:?} parsed as {c:?}"),
    }
}

#[test]
fn version_and_help() {
    assert_eq!(parse(&["--version"]).unwrap(), Command::Version);
    assert_eq!(parse(&["-V"]).unwrap(), Command::Version);
    for h in [&["help"][..], &["--help"], &["-h"]] {
        assert_eq!(parse(h).unwrap(), Command::Help);
    }
}

#[test]
fn no_command_or_unknown_command_is_a_usage_error() {
    assert!(err(&[]).contains("command"));
    assert!(err(&["frobnicate"]).contains("frobnicate"));
}

#[test]
fn validate_takes_one_or_more_files() {
    assert_eq!(
        parse(&["validate", "a.yaml", "b.yml"]).unwrap(),
        Command::Validate {
            files: vec![PathBuf::from("a.yaml"), PathBuf::from("b.yml")]
        }
    );
    assert!(err(&["validate"]).contains("FILE"));
    assert!(err(&["validate", "--bogus", "a.yaml"]).contains("--bogus"));
}

#[test]
fn run_takes_repeated_params() {
    assert_eq!(
        parse(&["run", "p.yaml", "--param", "n=3", "--param=mode=a=b"]).unwrap(),
        Command::Run {
            params: vec![
                ("n".to_owned(), "3".to_owned()),
                ("mode".to_owned(), "a=b".to_owned())
            ],
            file: "p.yaml".into(),
            key: None,
            parallel: None,
            state_dir: None,
        }
    );
    assert!(err(&["run", "p.yaml", "--param", "novalue"]).contains("NAME=VALUE"));
    assert!(err(&["run", "p.yaml", "--param", "=x"]).contains("NAME=VALUE"));
    // Other options still refuse repeats.
    assert!(err(&["run", "p.yaml", "--key", "a", "--key", "b"]).contains("more than once"));
}

#[test]
fn run_options() {
    assert_eq!(
        parse(&["run", "p.yaml"]).unwrap(),
        Command::Run {
            params: vec![],
            file: "p.yaml".into(),
            key: None,
            parallel: None,
            state_dir: None,
        }
    );
    assert_eq!(
        parse(&[
            "run",
            "--key",
            "fix-1",
            "p.yaml",
            "--parallel",
            "3",
            "--state-dir",
            "/tmp/s"
        ])
        .unwrap(),
        Command::Run {
            params: vec![],
            file: "p.yaml".into(),
            key: Some("fix-1".into()),
            parallel: Some(3),
            state_dir: Some("/tmp/s".into()),
        }
    );
    assert!(err(&["run"]).contains("FILE"));
    assert!(err(&["run", "a.yaml", "b.yaml"]).contains("b.yaml"));
    assert!(err(&["run", "a.yaml", "--key"]).contains("--key"));
    assert!(err(&["run", "a.yaml", "--parallel", "0"]).contains("--parallel"));
    assert!(err(&["run", "a.yaml", "--parallel", "257"]).contains("--parallel"));
    assert!(err(&["run", "a.yaml", "--parallel", "x"]).contains("--parallel"));
    assert!(err(&["run", "a.yaml", "--key", "a", "--key", "b"]).contains("--key"));
}

#[test]
fn serve_options_and_defaults() {
    assert_eq!(
        parse(&["serve", "--pipelines", "dags"]).unwrap(),
        Command::Serve {
            pipelines: "dags".into(),
            bind: "127.0.0.1:8080".parse::<SocketAddr>().unwrap(),
            allow_remote: false,
            token_file: None,
            parallel: None,
            state_dir: None,
        }
    );
    assert_eq!(
        parse(&[
            "serve",
            "--pipelines",
            "d",
            "--bind",
            "[::1]:9000",
            "--allow-remote",
            "--token-file",
            "t",
            "--parallel",
            "2",
            "--state-dir",
            "s",
        ])
        .unwrap(),
        Command::Serve {
            pipelines: "d".into(),
            bind: "[::1]:9000".parse().unwrap(),
            allow_remote: true,
            token_file: Some("t".into()),
            parallel: Some(2),
            state_dir: Some("s".into()),
        }
    );
    assert!(err(&["serve"]).contains("--pipelines"));
    assert!(err(&["serve", "--pipelines", "d", "--bind", "localhost:80"]).contains("--bind"));
    assert!(err(&["serve", "--pipelines", "d", "extra"]).contains("extra"));
}

#[test]
fn status_cancel_logs() {
    assert_eq!(
        parse(&["status"]).unwrap(),
        Command::Status {
            run_id: None,
            workflow: None,
            limit: None,
            state_dir: None,
        }
    );
    assert_eq!(
        parse(&["status", "r1", "--state-dir", "s"]).unwrap(),
        Command::Status {
            run_id: Some("r1".into()),
            workflow: None,
            limit: None,
            state_dir: Some("s".into()),
        }
    );
    assert_eq!(
        parse(&["status", "--workflow", "etl", "--limit", "5"]).unwrap(),
        Command::Status {
            run_id: None,
            workflow: Some("etl".into()),
            limit: Some(5),
            state_dir: None,
        }
    );
    assert!(err(&["status", "--limit", "0"]).contains("--limit"));
    assert!(err(&["status", "--limit", "1001"]).contains("--limit"));
    assert_eq!(
        parse(&["cancel", "r1"]).unwrap(),
        Command::Cancel {
            run_id: "r1".into(),
            state_dir: None,
        }
    );
    assert!(err(&["cancel"]).contains("RUN_ID"));
    assert_eq!(
        parse(&["logs", "r1", "--task", "extract", "--attempt", "2"]).unwrap(),
        Command::Logs {
            run_id: "r1".into(),
            task: Some("extract".into()),
            attempt: Some(2),
            state_dir: None,
        }
    );
    assert!(err(&["logs", "r1", "--attempt", "0"]).contains("--attempt"));
    assert!(err(&["logs", "r1", "--attempt", "2"]).contains("--task"));
    assert!(err(&["logs"]).contains("RUN_ID"));
}

#[test]
fn state_dir_resolution_order() {
    assert_eq!(
        resolve_state_dir(Some(PathBuf::from("/x")), Some("/env")),
        PathBuf::from("/x")
    );
    assert_eq!(resolve_state_dir(None, Some("/env")), PathBuf::from("/env"));
    assert_eq!(
        resolve_state_dir(None, Some("")),
        PathBuf::from(".rustflow")
    );
    assert_eq!(resolve_state_dir(None, None), PathBuf::from(".rustflow"));
}
