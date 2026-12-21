//! RF-120 end to end with the real binary and stand-in engines: container
//! tasks through `docker`/`podman` and Kubernetes (`kubectl`), with
//! output, cancel and cleanup. See specs/RF-120-container-tasks.md.
//!
//! The stand-ins are `tests/fixtures/fake-docker` (sh) and
//! `tests/fixtures/fake-kubectl` (python3); they run the container's
//! command as a local process and log every call.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Command, Output};

use rustflow_cli::{Backend, ContainerArgs, parse_invocation};

const BIN: &str = env!("CARGO_BIN_EXE_rustflow");
const SECRET: &str = "rf120-secret-value-42";

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!("rustflow-{tag}-{}-{n}", std::process::id()));
        std::fs::create_dir_all(dir.join("kube")).unwrap();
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
        std::fs::write(&p, text).unwrap();
        p
    }
    /// Copy a stand-in engine here, executable, behind a wrapper that sets
    /// its log and state paths (the container runner passes the engine only
    /// a fixed set of variables, so the test cannot pass them through).
    fn engine(&self, fixture: &str) -> String {
        let src = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(fixture);
        let real = self.path(&format!("{fixture}.real"));
        std::fs::copy(&src, &real).unwrap();
        let wrapper = self.path(fixture);
        let script = format!(
            "#!/bin/sh\nexport FAKE_LOG='{}' FAKE_STATE='{}'\nFAKE_STALE=\"$(cat '{}' 2>/dev/null)\"\nexport FAKE_STALE\nexec '{}' \"$@\"\n",
            self.path("engine.log").display(),
            self.path("kube").display(),
            self.path("stale").display(),
            real.display()
        );
        std::fs::write(&wrapper, script).unwrap();
        for p in [&real, &wrapper] {
            std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        wrapper.display().to_string()
    }
    fn log(&self) -> String {
        std::fs::read_to_string(self.path("engine.log")).unwrap_or_default()
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn rustflow(d: &TempDir, args: &[&str], stale: &str) -> Output {
    std::fs::write(d.path("stale"), stale).unwrap();
    Command::new(BIN)
        .args(args)
        .env_remove("RUSTFLOW_HOME")
        .env_remove("RUSTFLOW_LOG_FORMAT")
        .env("RF120_SECRET", SECRET)
        .output()
        .unwrap()
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

/// `rustflow run` the pipeline with a container backend; returns the run
/// output and the stored logs of the run.
fn run(d: &TempDir, pipeline: &str, backend: &[&str], stale: &str) -> (Output, String) {
    let p = d.write("p.yaml", pipeline);
    let mut args = vec!["run", p.to_str().unwrap()];
    args.extend_from_slice(backend);
    let state = d.state();
    args.extend_from_slice(&["--state-dir", &state]);
    let o = rustflow(d, &args, stale);
    let run_id = text(&o.stdout)
        .lines()
        .next()
        .unwrap_or("")
        .trim_start_matches("run ")
        .to_owned();
    let logs = text(&rustflow(d, &["logs", &run_id, "--state-dir", &state], "").stdout);
    (o, logs)
}

const DOCKER_TASK: &str = r#"
version: 1
name: c
tasks:
  build:
    runtime: container
    image: registry.example.com/etl:1.4
    resources: { cpu: 500m, memory: 256Mi }
    labels: { team: data }
    env:
      TOKEN: { from_env: RF120_SECRET }
      MODE: fast
    command: [sh, -c, 'echo "mode=$MODE token=$TOKEN"; printf "{\"rows\": 7}" > "$RUSTFLOW_OUTPUT_FILE"']
  after:
    depends_on: [build]
    command: [sh, -c, 'echo "got $0"', "${output.build.rows}"]
"#;

#[test]
fn container_options_parse() {
    let inv = parse_invocation(
        &[
            "serve",
            "--pipelines",
            "d",
            "--container-backend",
            "kubernetes",
            "--kube-namespace",
            "etl",
        ]
        .map(str::to_owned),
    )
    .unwrap();
    assert_eq!(
        inv.execution.container,
        Some(ContainerArgs {
            backend: Backend::Kubernetes,
            cli: None,
            namespace: Some("etl".into()),
        })
    );
    for bad in [
        &["worker", "--container-backend", "lxc"][..],
        &["worker", "--container-cli", "/x"],
        &[
            "worker",
            "--container-backend",
            "docker",
            "--kube-namespace",
            "x",
        ],
        &[
            "worker",
            "--container-backend",
            "kubernetes",
            "--kube-namespace",
            "Bad_NS",
        ],
        &[
            "serve",
            "--pipelines",
            "d",
            "--no-execute",
            "--container-backend",
            "docker",
        ],
    ] {
        assert!(
            parse_invocation(&bad.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>()).is_err(),
            "{bad:?}"
        );
    }
}

#[test]
fn a_docker_task_runs_with_limits_env_and_output() {
    let d = TempDir::new("rf120-docker");
    let docker = d.engine("fake-docker");
    let (o, logs) = run(
        &d,
        DOCKER_TASK,
        &["--container-backend", "docker", "--container-cli", &docker],
        "old-container-1",
    );
    assert_eq!(
        o.status.code(),
        Some(0),
        "{}\n{logs}\n{}",
        text(&o.stderr),
        d.log()
    );
    assert!(logs.contains("mode=fast token=[REDACTED]"), "{logs}");
    assert!(logs.contains("got 7"), "{logs}");
    let log = d.log();
    // The secret reaches the container through the environment only.
    assert!(!log.contains(SECRET), "{log}");
    assert!(log.contains("--env-file "), "{log}");
    assert!(
        log.contains(
            "env-names: MODE RUSTFLOW_ATTEMPT RUSTFLOW_RUN_ID RUSTFLOW_TASK_ID TOKEN RUSTFLOW_OUTPUT_FILE"
        ),
        "the worker's own PATH and HOME stay out of the container: {log}"
    );
    assert!(log.contains("--cpus 0.500 --memory 268435456b"), "{log}");
    assert!(log.contains("--label team=data"), "{log}");
    assert!(
        log.contains("--entrypoint sh registry.example.com/etl:1.4 -c"),
        "{log}"
    );
    // A container left by an earlier attempt is removed first, and the
    // task's own container afterwards.
    assert!(log.contains("rm -f old-container-1"), "{log}");
    let removed = log.lines().filter(|l| l.starts_with("rm -f rf-")).count();
    assert!(removed >= 1, "{log}");
}

#[test]
fn a_timed_out_docker_task_is_removed() {
    let d = TempDir::new("rf120-docker-timeout");
    let docker = d.engine("fake-docker");
    let pipeline = "version: 1\nname: c\ntasks:\n  slow:\n    runtime: container\n    image: busybox\n    timeout_seconds: 1\n    command: [sleep, '30']\n";
    let (o, logs) = run(
        &d,
        pipeline,
        &["--container-backend", "podman", "--container-cli", &docker],
        "",
    );
    assert_eq!(o.status.code(), Some(1), "{}\n{logs}", text(&o.stderr));
    assert!(logs.contains("stopping container rf-"), "{logs}");
    assert!(d.log().contains("rm -f --time 0 rf-"), "{}", d.log());
}

const KUBE_TASK: &str = r#"
version: 1
name: k
tasks:
  train:
    runtime: container
    image: registry.example.com/train:2
    resources: { cpu: "2", memory: 4Gi }
    node_selector: { pool: gpu }
    labels: { team: ml }
    annotations: { karpenter.sh/do-not-disrupt: "true" }
    env:
      TOKEN: { from_env: RF120_SECRET }
    command: [sh, -c, 'echo training; printf "{\"loss\": 0.25}" > "$RUSTFLOW_OUTPUT_FILE"']
  report:
    depends_on: [train]
    command: [sh, -c, 'echo "loss $0"', "${output.train.loss}"]
"#;

#[test]
fn a_kubernetes_task_runs_as_a_pod_and_reports_its_output() {
    let d = TempDir::new("rf120-kube");
    let kubectl = d.engine("fake-kubectl");
    let (o, logs) = run(
        &d,
        KUBE_TASK,
        &[
            "--container-backend",
            "kubernetes",
            "--container-cli",
            &kubectl,
            "--kube-namespace",
            "etl",
        ],
        "",
    );
    assert_eq!(
        o.status.code(),
        Some(0),
        "{}\n{logs}\n{}",
        text(&o.stderr),
        d.log()
    );
    assert!(logs.contains("training"), "{logs}");
    assert!(logs.contains("loss 0.25"), "{logs}");
    let log = d.log();
    let pod = log
        .lines()
        .find_map(|l| l.strip_prefix("pod:"))
        .expect("pod created");
    for needle in [
        r#""restartPolicy": "Never""#,
        r#""nodeSelector": {"pool": "gpu"}"#,
        r#""limits": {"cpu": "2", "memory": "4Gi"}"#,
        r#""karpenter.sh/do-not-disrupt": "true""#,
        r#""team": "ml""#,
        r#""rustflow.dev/task-key": "#,
        r#""name": "RUSTFLOW_OUTPUT_FILE", "value": "/dev/termination-log""#,
        r#""image": "registry.example.com/train:2""#,
    ] {
        assert!(pod.contains(needle), "pod lacks {needle}: {pod}");
    }
    assert!(
        log.contains("--namespace etl --request-timeout=20s create -f -"),
        "{log}"
    );
    assert!(
        log.contains("--namespace etl --request-timeout=20s delete pod -l rustflow.dev/task-key="),
        "{log}"
    );
    // The secret is in the pod spec (sent on standard input), never in an
    // argument.
    assert!(
        !log.lines()
            .any(|l| !l.starts_with("pod:") && l.contains(SECRET)),
        "{log}"
    );
    let deleted = std::fs::read_to_string(d.path("kube/deleted")).unwrap_or_default();
    assert_eq!(
        deleted.lines().count(),
        1,
        "the pod is deleted once: {deleted}"
    );
}

#[test]
fn a_pod_that_cannot_start_fails_the_task() {
    let d = TempDir::new("rf120-kube-pull");
    let kubectl = d.engine("fake-kubectl");
    let pipeline = "version: 1\nname: k\ntasks:\n  t:\n    runtime: container\n    image: missing:latest\n    command: [x]\n";
    let (o, logs) = run(
        &d,
        pipeline,
        &[
            "--container-backend",
            "kubernetes",
            "--container-cli",
            &kubectl,
        ],
        "",
    );
    assert_eq!(o.status.code(), Some(1), "{}\n{logs}", text(&o.stderr));
    assert!(
        logs.contains("the pod cannot start: ImagePullBackOff: image not found"),
        "{logs}"
    );
    assert!(std::fs::read_to_string(d.path("kube/deleted")).is_ok());
}

#[test]
fn a_timed_out_pod_is_deleted() {
    let d = TempDir::new("rf120-kube-timeout");
    let kubectl = d.engine("fake-kubectl");
    let pipeline = "version: 1\nname: k\ntasks:\n  t:\n    runtime: container\n    image: busybox\n    timeout_seconds: 1\n    command: [sleep, '30']\n";
    let (o, logs) = run(
        &d,
        pipeline,
        &[
            "--container-backend",
            "kubernetes",
            "--container-cli",
            &kubectl,
        ],
        "",
    );
    assert_eq!(o.status.code(), Some(1), "{}\n{logs}", text(&o.stderr));
    assert!(logs.contains("deleting pod rf-"), "{logs}");
    let deleted = std::fs::read_to_string(d.path("kube/deleted")).unwrap();
    assert!(deleted.starts_with("rf-"), "{deleted}");
}

#[test]
fn a_container_task_without_a_backend_fails_with_a_reason() {
    let d = TempDir::new("rf120-none");
    let pipeline = "version: 1\nname: c\ntasks:\n  t:\n    runtime: container\n    image: busybox\n    command: [x]\n";
    let (o, logs) = run(&d, pipeline, &[], "");
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    assert!(
        logs.contains("this runner has no container backend"),
        "{logs}"
    );
}

#[test]
fn a_task_path_reaches_the_container_but_not_the_engine() {
    let d = TempDir::new("rf120-path");
    let docker = d.engine("fake-docker");
    let pipeline = "version: 1\nname: c\ntasks:\n  t:\n    runtime: container\n    image: busybox\n    env:\n      PATH: /opt/app/bin:/usr/bin:/bin\n      DOCKER_HOST: tcp://elsewhere:2375\n    command: [sh, -c, 'echo \"path=$PATH host=$DOCKER_HOST\"']\n";
    let (o, logs) = run(
        &d,
        pipeline,
        &["--container-backend", "docker", "--container-cli", &docker],
        "",
    );
    assert_eq!(
        o.status.code(),
        Some(0),
        "{}\n{logs}\n{}",
        text(&o.stderr),
        d.log()
    );
    assert!(
        logs.contains("path=/opt/app/bin:/usr/bin:/bin host=tcp://elsewhere:2375"),
        "{logs}"
    );
    // Every engine call, `run` included, went to the configured tool.
    assert!(
        d.log().lines().any(|l| l.starts_with("run --name rf-")),
        "{}",
        d.log()
    );
}

#[test]
fn a_pod_deleted_while_running_fails_the_task() {
    let d = TempDir::new("rf120-kube-gone");
    let kubectl = d.engine("fake-kubectl");
    let pipeline = "version: 1\nname: k\ntasks:\n  t:\n    runtime: container\n    image: busybox\n    timeout_seconds: 60\n    command: [sh, -c, 'sleep 1; rm -rf \"$FAKE_POD_DIR\"; sleep 30']\n";
    let started = std::time::Instant::now();
    let (o, logs) = run(
        &d,
        pipeline,
        &[
            "--container-backend",
            "kubernetes",
            "--container-cli",
            &kubectl,
        ],
        "",
    );
    assert_eq!(o.status.code(), Some(1), "{}\n{logs}", text(&o.stderr));
    assert!(logs.contains("was deleted before it finished"), "{logs}");
    assert!(started.elapsed() < std::time::Duration::from_secs(30));
}

const K8S_SECRET_TASK: &str = r#"
version: 1
name: s
tasks:
  load:
    runtime: container
    image: registry.example.com/etl:1.4
    env:
      DB_PASSWORD: { k8s_secret: "db-creds#password" }
      MODE: fast
    command: [sh, -c, 'echo "mode=$MODE"']
"#;

#[test]
fn a_kubernetes_secret_reference_becomes_a_secret_key_ref() {
    let d = TempDir::new("rf120-k8s-secret");
    let kubectl = d.engine("fake-kubectl");
    let (o, logs) = run(
        &d,
        K8S_SECRET_TASK,
        &[
            "--container-backend",
            "kubernetes",
            "--container-cli",
            &kubectl,
        ],
        "",
    );
    assert_eq!(
        o.status.code(),
        Some(0),
        "{}\n{logs}\n{}",
        text(&o.stderr),
        d.log()
    );
    assert!(logs.contains("mode=fast"), "{logs}");
    let log = d.log();
    let pod = log
        .lines()
        .find_map(|l| l.strip_prefix("pod:"))
        .expect("pod created");
    // The pod spec names the Secret and key; no value for the variable and
    // no value from any provider every travels through the worker.
    assert!(
        pod.contains(
            r#""name": "DB_PASSWORD", "valueFrom": {"secretKeyRef": {"key": "password", "name": "db-creds"}}"#
        ),
        "{pod}"
    );
    assert!(pod.contains(r#""name": "MODE", "value": "fast""#), "{pod}");
    // The reference reaches the engine on standard input, never as an
    // argument.
    assert!(
        !log.lines()
            .any(|l| !l.starts_with("pod:") && l.contains("db-creds")),
        "{log}"
    );
}

#[test]
fn a_kubernetes_secret_reference_on_a_docker_backend_fails_the_task() {
    let d = TempDir::new("rf120-k8s-secret-docker");
    let docker = d.engine("fake-docker");
    let (o, logs) = run(
        &d,
        K8S_SECRET_TASK,
        &["--container-backend", "docker", "--container-cli", &docker],
        "",
    );
    assert_eq!(o.status.code(), Some(1), "{}\n{logs}", text(&o.stderr));
    assert!(
        logs.contains(
            "task variable DB_PASSWORD refers to Kubernetes Secret db-creds#password, \
             which the container backend `docker` cannot supply"
        ),
        "{logs}"
    );
    assert_eq!(d.log(), "", "the engine is never called");
}

#[test]
fn a_kubernetes_secret_reference_on_a_process_task_fails_the_task() {
    let d = TempDir::new("rf120-k8s-secret-process");
    let pipeline = "version: 1\nname: s\ntasks:\n  t:\n    env:\n      \
                    DB_PASSWORD: { k8s_secret: \"db-creds#password\" }\n    \
                    command: [sh, -c, 'echo ran']\n";
    let (o, logs) = run(&d, pipeline, &[], "");
    assert_eq!(o.status.code(), Some(1), "{}\n{logs}", text(&o.stderr));
    assert!(
        logs.contains(
            "task variable DB_PASSWORD refers to a Kubernetes Secret, which only \
             `runtime: container` tasks on the Kubernetes backend can use"
        ),
        "{logs}"
    );
    assert!(!logs.contains("ran"), "the task never started: {logs}");
}
