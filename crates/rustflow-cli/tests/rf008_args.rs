//! RF-008: arguments for retention and export.
//! See specs/RF-008-logs-and-dashboard.md, sections Retention and Export.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rustflow_cli::{Command, Invocation, parse_args, parse_invocation};

fn args(a: &[&str]) -> Vec<String> {
    a.iter().map(|s| (*s).to_owned()).collect()
}

fn err(a: &[&str]) -> String {
    match parse_invocation(&args(a)) {
        Err(e) => e.to_string(),
        Ok(i) => panic!("{a:?} parsed as {i:?}"),
    }
}

#[test]
fn serve_takes_a_log_retention_in_days() {
    let inv = parse_invocation(&args(&[
        "serve",
        "--pipelines",
        "d",
        "--log-retention-days",
        "30",
    ]))
    .unwrap();
    assert_eq!(inv.log_retention_days, Some(30));
    assert!(matches!(inv.command, Command::Serve { .. }));
    // parse_args gives the same command.
    assert_eq!(
        parse_args(&args(&[
            "serve",
            "--pipelines",
            "d",
            "--log-retention-days",
            "30"
        ]))
        .unwrap(),
        inv.command
    );
    let plain = parse_invocation(&args(&["serve", "--pipelines", "d"])).unwrap();
    assert_eq!(
        plain,
        Invocation {
            command: plain.command.clone(),
            log_retention_days: None,
            history_retention_days: None,
            execution: Default::default(),
        }
    );
    for bad in ["0", "36501", "-1", "x"] {
        assert!(
            err(&["serve", "--pipelines", "d", "--log-retention-days", bad])
                .contains("--log-retention-days"),
            "{bad}"
        );
    }
    // Only serve accepts it.
    assert!(err(&["status", "--log-retention-days", "3"]).contains("--log-retention-days"));
}

#[test]
fn prune_logs_needs_a_day_count() {
    assert_eq!(
        parse_args(&args(&[
            "prune-logs",
            "--older-than-days",
            "7",
            "--state-dir",
            "s"
        ]))
        .unwrap(),
        Command::PruneLogs {
            older_than_days: 7,
            state_dir: Some("s".into()),
        }
    );
    assert!(err(&["prune-logs"]).contains("--older-than-days"));
    assert!(err(&["prune-logs", "--older-than-days", "0"]).contains("--older-than-days"));
    assert!(err(&["prune-logs", "--older-than-days", "36501"]).contains("--older-than-days"));
    assert!(err(&["prune-logs", "--older-than-days", "3", "extra"]).contains("extra"));
}

#[test]
fn export_needs_a_run_and_an_output_directory() {
    assert_eq!(
        parse_args(&args(&["export", "r1", "--out", "dir"])).unwrap(),
        Command::Export {
            run_id: "r1".into(),
            out: "dir".into(),
            state_dir: None,
        }
    );
    assert!(err(&["export", "--out", "dir"]).contains("RUN_ID"));
    assert!(err(&["export", "r1"]).contains("--out"));
}
