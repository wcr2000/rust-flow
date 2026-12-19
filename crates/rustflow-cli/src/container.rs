//! The container task runner (RF-120): `rustflow __container-run ...`.
//! See `specs/RF-120-container-tasks.md`.
//!
//! The scheduler's runner starts this as the task's process. It creates the
//! container or pod through the engine's own command-line tool, streams its
//! output to standard output and error, waits for it, reports its exit code
//! as its own, hands its output file back, and removes it. On SIGTERM or
//! SIGINT (cancel, timeout, worker stop) it removes the container or pod
//! before exiting.

use std::collections::BTreeMap;
use std::io::Write as _;
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitCode, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use nix::sys::signal::{SigSet, Signal};
use rustflow_core::Json;

/// Hidden first argument: `rustflow __container-run OPTIONS -- COMMAND...`.
pub const CONTAINER_RUN: &str = "__container-run";

/// Exit code for a failure of the runner itself (not of the task), as
/// container engines use.
const RUNNER_FAILED: u8 = 125;
/// Exit code after a stop signal (128 + SIGTERM).
const STOPPED: u8 = 143;
/// Where the output directory is mounted in a local container.
const OUTPUT_MOUNT: &str = "/rustflow-output";
/// Kubernetes keeps at most this much of a container's termination message.
const K8S_MESSAGE_LIMIT: usize = 4096;
/// How often pod state is read.
const POLL: Duration = Duration::from_millis(500);

/// Which engine runs the container.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    /// Docker Engine through `docker`.
    Docker,
    /// Podman through `podman`.
    Podman,
    /// A Kubernetes cluster through `kubectl`.
    Kubernetes,
}

impl Backend {
    /// Parse a backend name.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "docker" => Some(Self::Docker),
            "podman" => Some(Self::Podman),
            "kubernetes" => Some(Self::Kubernetes),
            _ => None,
        }
    }

    /// Stable name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Docker => "docker",
            Self::Podman => "podman",
            Self::Kubernetes => "kubernetes",
        }
    }

    /// The engine's tool when no path is given.
    pub fn default_cli(self) -> &'static str {
        match self {
            Self::Docker => "docker",
            Self::Podman => "podman",
            Self::Kubernetes => "kubectl",
        }
    }
}

/// Parsed `__container-run` options.
#[derive(Debug, Default)]
struct Opts {
    backend: Option<Backend>,
    cli: String,
    cli_env: Vec<(String, String)>,
    name: String,
    task_key: String,
    attempt: String,
    image: String,
    cpu: Option<String>,
    cpu_millis: Option<u64>,
    memory: Option<String>,
    memory_bytes: Option<u64>,
    namespace: String,
    node_selector: Vec<(String, String)>,
    labels: Vec<(String, String)>,
    annotations: Vec<(String, String)>,
    forward: Vec<String>,
    command: Vec<String>,
}

fn pair(v: &str) -> Result<(String, String), String> {
    v.split_once('=')
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .ok_or_else(|| format!("expected NAME=VALUE, got `{v}`"))
}

fn parse(args: &[String]) -> Result<Opts, String> {
    let mut o = Opts {
        namespace: "default".to_owned(),
        ..Opts::default()
    };
    let mut it = args.iter();
    while let Some(a) = it.next() {
        if a == "--" {
            o.command = it.cloned().collect();
            break;
        }
        let v = it.next().ok_or_else(|| format!("{a} needs a value"))?;
        match a.as_str() {
            "--backend" => {
                o.backend =
                    Some(Backend::parse(v).ok_or_else(|| format!("unknown backend `{v}`"))?);
            }
            "--cli" => o.cli = v.clone(),
            "--cli-env" => o.cli_env.push(pair(v)?),
            "--name" => o.name = v.clone(),
            "--task-key" => o.task_key = v.clone(),
            "--attempt" => o.attempt = v.clone(),
            "--image" => o.image = v.clone(),
            "--cpu" => o.cpu = Some(v.clone()),
            "--cpu-millis" => o.cpu_millis = Some(v.parse().map_err(|_| "bad --cpu-millis")?),
            "--memory" => o.memory = Some(v.clone()),
            "--memory-bytes" => {
                o.memory_bytes = Some(v.parse().map_err(|_| "bad --memory-bytes")?);
            }
            "--namespace" => o.namespace = v.clone(),
            "--node-selector" => o.node_selector.push(pair(v)?),
            "--label" => o.labels.push(pair(v)?),
            "--annotation" => o.annotations.push(pair(v)?),
            "--forward" => o.forward.push(v.clone()),
            other => return Err(format!("unknown option `{other}`")),
        }
    }
    if o.backend.is_none() || o.cli.is_empty() || o.name.is_empty() || o.image.is_empty() {
        return Err("--backend, --cli, --name and --image are required".to_owned());
    }
    if o.command.is_empty() {
        return Err("a command is required after `--`".to_owned());
    }
    Ok(o)
}

/// Run `__container-run` with `args` (after the hidden word).
pub fn container_run(args: &[String]) -> ExitCode {
    let opts = match parse(args) {
        Ok(o) => o,
        Err(e) => {
            eprintln!("rustflow container runner: {e}");
            return ExitCode::from(RUNNER_FAILED);
        }
    };
    let stop = match stop_flag() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("rustflow container runner: {e}");
            return ExitCode::from(RUNNER_FAILED);
        }
    };
    // The task's environment is this process's environment (the runner
    // starts it with a clean one); the output file is handled here.
    let mut task_env: BTreeMap<String, String> = std::env::vars().collect();
    let output = task_env.remove("RUSTFLOW_OUTPUT_FILE").map(PathBuf::from);
    // Only the variables the runner names go into the container.
    task_env.retain(|k, _| opts.forward.contains(k));
    let engine = Engine {
        opts: &opts,
        task_env,
        output,
        stop,
    };
    let code = match opts.backend {
        Some(Backend::Kubernetes) => engine.run_pod(),
        _ => engine.run_local(),
    };
    let _ = std::io::stdout().flush();
    ExitCode::from(code)
}

/// Block SIGINT and SIGTERM here and set the returned flag when one comes.
/// Children are started through the task launcher, which clears the mask.
fn stop_flag() -> Result<Arc<AtomicBool>, String> {
    let mut set = SigSet::empty();
    set.add(Signal::SIGINT);
    set.add(Signal::SIGTERM);
    set.thread_block()
        .map_err(|e| format!("cannot set up signal handling: {e}"))?;
    let flag = Arc::new(AtomicBool::new(false));
    let raised = Arc::clone(&flag);
    std::thread::Builder::new()
        .name("container-signals".to_owned())
        .spawn(move || {
            while set.wait().is_ok() {
                raised.store(true, Ordering::SeqCst);
            }
        })
        .map_err(|e| format!("cannot start the signal thread: {e}"))?;
    Ok(flag)
}

struct Engine<'a> {
    opts: &'a Opts,
    task_env: BTreeMap<String, String>,
    output: Option<PathBuf>,
    stop: Arc<AtomicBool>,
}

impl Engine<'_> {
    fn stopped(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }

    /// The engine tool with `args`, with only the configured environment
    /// (plus `extra`), started with a clear signal mask in its own process
    /// group so a stop signal reaches this runner only.
    fn cli(&self, args: &[String], extra: &BTreeMap<String, String>) -> Command {
        let mut c = match std::env::current_exe() {
            Ok(exe) => {
                let mut c = Command::new(exe);
                c.arg(crate::EXEC_TASK).arg(&self.opts.cli);
                c
            }
            Err(_) => Command::new(&self.opts.cli),
        };
        c.args(args).env_clear().process_group(0);
        for (k, v) in &self.opts.cli_env {
            c.env(k, v);
        }
        for (k, v) in extra {
            c.env(k, v);
        }
        c
    }

    /// Run the tool to completion; its standard output, or why it failed.
    fn output_of(&self, args: &[String], stdin: Option<&str>) -> Result<String, String> {
        let mut cmd = self.cli(args, &BTreeMap::new());
        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
        if stdin.is_some() {
            cmd.stdin(Stdio::piped());
        } else {
            cmd.stdin(Stdio::null());
        }
        let mut child = cmd
            .spawn()
            .map_err(|e| format!("cannot run {}: {e}", self.opts.cli))?;
        if let (Some(text), Some(mut pipe)) = (stdin, child.stdin.take()) {
            pipe.write_all(text.as_bytes())
                .map_err(|e| format!("writing to {}: {e}", self.opts.cli))?;
        }
        let out = child
            .wait_with_output()
            .map_err(|e| format!("waiting for {}: {e}", self.opts.cli))?;
        if out.status.success() {
            Ok(String::from_utf8_lossy(&out.stdout).into_owned())
        } else {
            Err(format!(
                "{} {} failed: {}",
                self.opts.cli,
                args.first().map_or("", String::as_str),
                String::from_utf8_lossy(&out.stderr).trim()
            ))
        }
    }

    /// Wait for `child`, or stop it when a stop signal comes. Returns its
    /// exit code, or `None` if stopped.
    fn wait(&self, child: &mut Child) -> Option<i32> {
        loop {
            match child.try_wait() {
                Ok(Some(status)) => return Some(status.code().unwrap_or(1)),
                Ok(None) => {}
                Err(_) => return Some(1),
            }
            if self.stopped() {
                return None;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    // ---- local engines (docker, podman) ----

    fn run_local(&self) -> u8 {
        let o = self.opts;
        // A container left by an earlier attempt of this task (its runner
        // died) is removed first, so two never run at once.
        if let Ok(ids) = self.output_of(
            &[
                "ps".into(),
                "-aq".into(),
                "--filter".into(),
                format!("label=rustflow.task-key={}", o.task_key),
            ],
            None,
        ) {
            for id in ids.split_whitespace() {
                let _ = self.output_of(&["rm".into(), "-f".into(), id.to_owned()], None);
            }
        }
        let out_dir = match self.output.as_deref().map(prepare_output_dir).transpose() {
            Ok(d) => d,
            Err(e) => {
                eprintln!("rustflow container runner: {e}");
                return RUNNER_FAILED;
            }
        };
        let mut args: Vec<String> = vec![
            "run".into(),
            "--name".into(),
            o.name.clone(),
            "--label".into(),
            format!("rustflow.task-key={}", o.task_key),
            "--label".into(),
            format!("rustflow.attempt={}", o.attempt),
        ];
        for (k, v) in &o.labels {
            args.push("--label".into());
            args.push(format!("{k}={v}"));
        }
        if let Some(m) = o.cpu_millis {
            args.push("--cpus".into());
            args.push(format!("{}.{:03}", m / 1000, m % 1000));
        }
        if let Some(b) = o.memory_bytes {
            args.push("--memory".into());
            args.push(format!("{b}b"));
        }
        // Values reach the engine through its environment, not its
        // arguments, so they never show in a process listing.
        for k in self.task_env.keys() {
            args.push("--env".into());
            args.push(k.clone());
        }
        if let Some(dir) = &out_dir {
            args.push("--volume".into());
            args.push(format!("{}:{OUTPUT_MOUNT}", dir.display()));
            args.push("--env".into());
            args.push(format!("RUSTFLOW_OUTPUT_FILE={OUTPUT_MOUNT}/output.json"));
        }
        args.push("--entrypoint".into());
        args.push(o.command[0].clone());
        args.push(o.image.clone());
        args.extend(o.command[1..].iter().cloned());

        let mut cmd = self.cli(&args, &self.task_env);
        cmd.stdin(Stdio::null());
        let code = match cmd.spawn() {
            Ok(mut child) => {
                let code = self.wait(&mut child);
                if code.is_none() {
                    eprintln!("rustflow container runner: stopping container {}", o.name);
                    let _ = self.output_of(&["rm".into(), "-f".into(), o.name.clone()], None);
                    let _ = child.kill();
                    let _ = child.wait();
                }
                code
            }
            Err(e) => {
                eprintln!("rustflow container runner: cannot run {}: {e}", o.cli);
                Some(i32::from(RUNNER_FAILED))
            }
        };
        let _ = self.output_of(&["rm".into(), "-f".into(), o.name.clone()], None);
        if let (Some(dir), Some(host)) = (&out_dir, &self.output) {
            hand_back(&dir.join("output.json"), host);
            let _ = std::fs::remove_dir_all(dir);
        }
        code.map_or(STOPPED, exit_byte)
    }

    // ---- Kubernetes ----

    fn kubectl(&self, args: &[&str]) -> Vec<String> {
        let mut v = vec!["--namespace".to_owned(), self.opts.namespace.clone()];
        v.extend(args.iter().map(|s| (*s).to_owned()));
        v
    }

    fn delete_pod(&self, grace: u32) {
        let g = format!("--grace-period={grace}");
        let _ = self.output_of(
            &self.kubectl(&[
                "delete",
                "pod",
                &self.opts.name,
                "--ignore-not-found",
                "--wait=false",
                &g,
            ]),
            None,
        );
    }

    fn run_pod(&self) -> u8 {
        let o = self.opts;
        let selector = format!("rustflow.dev/task-key={}", o.task_key);
        let _ = self.output_of(
            &self.kubectl(&[
                "delete",
                "pod",
                "-l",
                &selector,
                "--ignore-not-found",
                "--wait=false",
            ]),
            None,
        );
        if let Err(e) = self.output_of(
            &self.kubectl(&["create", "-f", "-"]),
            Some(&self.pod_json()),
        ) {
            eprintln!("rustflow container runner: {e}");
            return RUNNER_FAILED;
        }
        let code = self.follow_pod();
        match code {
            None => {
                eprintln!("rustflow container runner: deleting pod {}", o.name);
                self.delete_pod(5);
                STOPPED
            }
            Some(c) => {
                self.delete_pod(0);
                exit_byte(c)
            }
        }
    }

    /// Wait for the pod to start, stream its log, wait for it to end.
    /// `None` if a stop signal came.
    fn follow_pod(&self) -> Option<i32> {
        let o = self.opts;
        let started = Instant::now();
        let mut logs: Option<Child> = None;
        let mut last_error = String::new();
        loop {
            if self.stopped() {
                if let Some(mut l) = logs {
                    let _ = l.kill();
                    let _ = l.wait();
                }
                return None;
            }
            let state =
                match self.output_of(&self.kubectl(&["get", "pod", &o.name, "-o", "json"]), None) {
                    Ok(text) => PodState::read(&text),
                    Err(e) => {
                        if e != last_error {
                            eprintln!("rustflow container runner: {e}");
                            last_error = e;
                        }
                        // A pod that cannot be read for a minute is gone.
                        if started.elapsed() > Duration::from_secs(60) && logs.is_none() {
                            return Some(i32::from(RUNNER_FAILED));
                        }
                        std::thread::sleep(POLL);
                        continue;
                    }
                };
            if let Some(reason) = &state.fatal_wait {
                eprintln!("rustflow container runner: the pod cannot start: {reason}");
                return Some(i32::from(RUNNER_FAILED));
            }
            if logs.is_none() && (state.running || state.exit_code.is_some()) {
                let mut cmd = self.cli(
                    &self.kubectl(&["logs", "--follow", &o.name, "-c", "task"]),
                    &BTreeMap::new(),
                );
                cmd.stdin(Stdio::null());
                logs = cmd.spawn().ok();
            }
            if let Some(code) = state.exit_code {
                if let Some(mut l) = logs.take() {
                    // Let the log stream reach its end.
                    let deadline = Instant::now() + Duration::from_secs(10);
                    while Instant::now() < deadline && matches!(l.try_wait(), Ok(None)) {
                        std::thread::sleep(Duration::from_millis(50));
                    }
                    let _ = l.kill();
                    let _ = l.wait();
                }
                if let (Some(host), Some(msg)) = (&self.output, &state.message)
                    && !msg.trim().is_empty()
                {
                    if msg.len() >= K8S_MESSAGE_LIMIT {
                        eprintln!(
                            "rustflow container runner: the output may be cut at {K8S_MESSAGE_LIMIT} bytes by Kubernetes"
                        );
                    }
                    let _ = std::fs::write(host, msg.trim());
                }
                return Some(code);
            }
            std::thread::sleep(POLL);
        }
    }

    fn pod_json(&self) -> String {
        let o = self.opts;
        let mut labels: Vec<(String, String)> = vec![
            ("rustflow.dev/task-key".into(), o.task_key.clone()),
            ("rustflow.dev/attempt".into(), o.attempt.clone()),
        ];
        labels.extend(o.labels.iter().cloned());
        let mut env: Vec<String> = self
            .task_env
            .iter()
            .map(|(k, v)| obj(&[("name", s(k)), ("value", s(v))]))
            .collect();
        if self.output.is_some() {
            env.push(obj(&[
                ("name", s("RUSTFLOW_OUTPUT_FILE")),
                ("value", s("/dev/termination-log")),
            ]));
        }
        let mut limits = Vec::new();
        if let Some(c) = &o.cpu {
            limits.push(("cpu", s(c)));
        }
        if let Some(m) = &o.memory {
            limits.push(("memory", s(m)));
        }
        let resources = obj(&[("limits", obj(&limits)), ("requests", obj(&limits))]);
        let container = obj(&[
            ("name", s("task")),
            ("image", s(&o.image)),
            ("command", arr(o.command.iter().map(|c| s(c)))),
            ("env", arr(env)),
            ("resources", resources),
            ("terminationMessagePolicy", s("File")),
        ]);
        let mut spec = vec![
            ("restartPolicy", s("Never")),
            ("containers", arr([container])),
        ];
        if !o.node_selector.is_empty() {
            spec.push(("nodeSelector", map(&o.node_selector)));
        }
        obj(&[
            ("apiVersion", s("v1")),
            ("kind", s("Pod")),
            (
                "metadata",
                obj(&[
                    ("name", s(&o.name)),
                    ("labels", map(&labels)),
                    ("annotations", map(&o.annotations)),
                ]),
            ),
            ("spec", obj(&spec)),
        ])
    }
}

/// What a pod's status says, as far as the runner cares.
#[derive(Debug, Default, PartialEq, Eq)]
struct PodState {
    running: bool,
    exit_code: Option<i32>,
    message: Option<String>,
    fatal_wait: Option<String>,
}

impl PodState {
    fn read(text: &str) -> Self {
        let mut st = Self::default();
        let Ok(pod) = Json::parse(text) else {
            return st;
        };
        let phase = pod.at_path("status.phase").and_then(json_str);
        let status = pod
            .at_path("status.containerStatuses")
            .and_then(|l| match l {
                Json::Array(items) => items.first(),
                _ => None,
            });
        if let Some(c) = status {
            if c.at_path("state.running").is_some() {
                st.running = true;
            }
            if let Some(t) = c.at_path("state.terminated") {
                st.exit_code = Some(
                    t.get("exitCode")
                        .and_then(Json::as_i64)
                        .map_or(1, |n| i32::try_from(n).unwrap_or(1)),
                );
                st.message = t.get("message").and_then(json_str).map(str::to_owned);
            }
            if let Some(w) = c.at_path("state.waiting") {
                let reason = w.get("reason").and_then(json_str).unwrap_or("");
                if matches!(
                    reason,
                    "ErrImagePull"
                        | "ImagePullBackOff"
                        | "InvalidImageName"
                        | "CreateContainerConfigError"
                        | "CreateContainerError"
                ) {
                    let msg = w.get("message").and_then(json_str).unwrap_or("");
                    st.fatal_wait =
                        Some(format!("{reason}: {msg}").trim_end_matches(": ").to_owned());
                }
            }
        }
        if st.exit_code.is_none() && matches!(phase, Some("Failed")) {
            let reason = pod
                .at_path("status.reason")
                .and_then(json_str)
                .unwrap_or("Failed");
            st.fatal_wait = Some(format!("the pod failed: {reason}"));
        }
        st
    }
}

fn json_str(j: &Json) -> Option<&str> {
    match j {
        Json::String(s) => Some(s),
        _ => None,
    }
}

fn s(v: &str) -> String {
    let mut out = String::new();
    rustflow_core::json::write_str(&mut out, v);
    out
}

fn obj(fields: &[(&str, String)]) -> String {
    let body: Vec<String> = fields
        .iter()
        .map(|(k, v)| format!("{}:{v}", s(k)))
        .collect();
    format!("{{{}}}", body.join(","))
}

fn map(pairs: &[(String, String)]) -> String {
    let body: Vec<String> = pairs
        .iter()
        .map(|(k, v)| format!("{}:{}", s(k), s(v)))
        .collect();
    format!("{{{}}}", body.join(","))
}

fn arr(items: impl IntoIterator<Item = String>) -> String {
    let body: Vec<String> = items.into_iter().collect();
    format!("[{}]", body.join(","))
}

fn exit_byte(code: i32) -> u8 {
    u8::try_from(code).unwrap_or(RUNNER_FAILED)
}

/// A directory next to `host` that a container user of any ID can write.
fn prepare_output_dir(host: &Path) -> Result<PathBuf, String> {
    let dir = PathBuf::from(format!("{}.d", host.display()));
    std::fs::create_dir_all(&dir).map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o777))
        .map_err(|e| format!("cannot open up {}: {e}", dir.display()))?;
    Ok(dir)
}

/// Copy the container's output file to where the runner reads it.
fn hand_back(from: &Path, host: &Path) {
    if let Ok(meta) = std::fs::symlink_metadata(from)
        && meta.is_file()
        && let Ok(bytes) = std::fs::read(from)
    {
        let _ = std::fs::write(host, bytes);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn pod_state_is_read() {
        let pending = r#"{"status":{"phase":"Pending","containerStatuses":[{"state":{"waiting":{"reason":"ContainerCreating"}}}]}}"#;
        assert_eq!(PodState::read(pending), PodState::default());
        let bad = r#"{"status":{"phase":"Pending","containerStatuses":[{"state":{"waiting":{"reason":"ImagePullBackOff","message":"not found"}}}]}}"#;
        assert_eq!(
            PodState::read(bad).fatal_wait.as_deref(),
            Some("ImagePullBackOff: not found")
        );
        let running =
            r#"{"status":{"phase":"Running","containerStatuses":[{"state":{"running":{}}}]}}"#;
        assert!(PodState::read(running).running);
        let done = r#"{"status":{"phase":"Failed","containerStatuses":[{"state":{"terminated":{"exitCode":3,"message":"{\"n\":1}"}}}]}}"#;
        let st = PodState::read(done);
        assert_eq!(st.exit_code, Some(3));
        assert_eq!(st.message.as_deref(), Some("{\"n\":1}"));
        assert_eq!(st.fatal_wait, None);
        let evicted = r#"{"status":{"phase":"Failed","reason":"Evicted"}}"#;
        assert_eq!(
            PodState::read(evicted).fatal_wait.as_deref(),
            Some("the pod failed: Evicted")
        );
    }

    #[test]
    fn options_parse() {
        let args: Vec<String> = [
            "--backend",
            "kubernetes",
            "--cli",
            "kubectl",
            "--name",
            "rf-1",
            "--image",
            "img",
            "--label",
            "a=b",
            "--",
            "prog",
            "x",
        ]
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
        let o = parse(&args).unwrap();
        assert_eq!(o.backend, Some(Backend::Kubernetes));
        assert_eq!(o.labels, [("a".to_owned(), "b".to_owned())]);
        assert_eq!(o.command, ["prog", "x"]);
        assert_eq!(o.namespace, "default");
        assert!(parse(&args[..10]).is_err(), "no command");
    }
}
