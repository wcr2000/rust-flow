//! Secret providers and value resolution for `{secret: "provider:name#field"}`
//! task variables (RF-116 part 2).
//!
//! See `specs/RF-116-secrets-and-variables.md` and
//! `docs/adr/ADR-012-secrets-and-variables.md`. Only the worker resolves a
//! reference, after it claimed the attempt and before the process starts.
//! Nothing in this module stores, logs or returns a value to the scheduler,
//! the API or the store; errors name the provider and secret, never a value.

use std::fs::File;
use std::io::{ErrorKind, Read};
use std::path::{Component, Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::time::{Duration, Instant};

use rustflow_core::Json;
use rustflow_dag::SecretRef;

/// Environment variable naming the directory the `file` provider reads.
pub const SECRETS_DIR_ENV: &str = "RUSTFLOW_SECRETS_DIR";
/// Environment variable naming the executable the `command` provider runs.
pub const SECRET_COMMAND_ENV: &str = "RUSTFLOW_SECRET_COMMAND";
/// Most bytes accepted from a secret file or from a helper's standard output.
pub const MAX_SECRET_BYTES: usize = 64 * 1024;
/// Time limit for one run of the `command` provider's helper.
pub const SECRET_COMMAND_TIMEOUT: Duration = Duration::from_secs(30);
/// The store's address variable; the `env` provider refuses it as `from_env`
/// does (RF-101).
const DATABASE_URL_ENV: &str = "RUSTFLOW_DATABASE_URL";
/// How long a helper's output may stay open once the helper has ended.
const DRAIN_AFTER_EXIT: Duration = Duration::from_secs(2);
/// Poll interval while waiting for the helper to end.
const WAIT_STEP: Duration = Duration::from_millis(10);

/// Secret provider settings of the process that runs tasks (RF-116, ADR-012).
///
/// Read from the environment of `serve`, `worker` and `run`; they never
/// appear in a pipeline. The `env` provider is built in and needs no setting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretConfig {
    /// Directory of the `file` provider; `None` leaves it unconfigured.
    pub dir: Option<PathBuf>,
    /// Executable of the `command` provider; `None` leaves it unconfigured.
    pub command: Option<PathBuf>,
    /// Time limit for one run of the helper.
    pub command_timeout: Duration,
}

impl Default for SecretConfig {
    fn default() -> Self {
        Self {
            dir: None,
            command: None,
            command_timeout: SECRET_COMMAND_TIMEOUT,
        }
    }
}

/// A secret reference resolved by a provider.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedSecret {
    /// The value given to the task variable.
    pub value: String,
    /// Texts added to the attempt's redaction rules (RF-008): the value, and
    /// the whole provider text as well when a `#field` selected part of it.
    pub redact: Vec<String>,
}

impl SecretConfig {
    /// Settings from `RUSTFLOW_SECRETS_DIR` and `RUSTFLOW_SECRET_COMMAND`.
    ///
    /// An empty variable counts as unset. A set variable that is not an
    /// existing directory (or an existing executable file) is an error: the
    /// process refuses to start.
    pub fn from_env() -> Result<Self, String> {
        let dir = env_path(SECRETS_DIR_ENV);
        let command = env_path(SECRET_COMMAND_ENV);
        if let Some(d) = &dir {
            match std::fs::metadata(d) {
                Ok(m) if m.is_dir() => {}
                Ok(_) => {
                    return Err(format!(
                        "{SECRETS_DIR_ENV} ({}) is not a directory",
                        d.display()
                    ));
                }
                Err(e) => {
                    return Err(format!(
                        "{SECRETS_DIR_ENV} ({}) cannot be read: {e}",
                        d.display()
                    ));
                }
            }
        }
        if let Some(c) = &command {
            match std::fs::metadata(c) {
                Ok(m) if m.is_file() && is_executable(&m) => {}
                Ok(m) if !m.is_file() => {
                    return Err(format!(
                        "{SECRET_COMMAND_ENV} ({}) is not a file",
                        c.display()
                    ));
                }
                Ok(_) => {
                    return Err(format!(
                        "{SECRET_COMMAND_ENV} ({}) is not executable",
                        c.display()
                    ));
                }
                Err(e) => {
                    return Err(format!(
                        "{SECRET_COMMAND_ENV} ({}) cannot be read: {e}",
                        c.display()
                    ));
                }
            }
        }
        Ok(Self {
            dir,
            command,
            ..Self::default()
        })
    }

    /// Resolve `reference`, with `env_lookup` as the worker's environment for
    /// the `env` provider. Errors name the provider and secret, never a value.
    pub fn resolve(
        &self,
        reference: &SecretRef,
        env_lookup: fn(&str) -> Option<String>,
    ) -> Result<ResolvedSecret, String> {
        let text = match reference.provider.as_str() {
            "env" => resolve_env(&reference.name, env_lookup)?,
            "file" => resolve_file(self.dir.as_deref(), &reference.name)?,
            "command" => resolve_command(
                self.command.as_deref(),
                &reference.name,
                self.command_timeout,
            )?,
            other => {
                return Err(format!(
                    "unknown secret provider `{other}` (this build has `env`, `file` and `command`)"
                ));
            }
        };
        match &reference.field {
            None => Ok(ResolvedSecret {
                value: text.clone(),
                redact: vec![text],
            }),
            Some(field) => {
                let value = field_value(&text, field)?;
                Ok(ResolvedSecret {
                    value: value.clone(),
                    redact: vec![text, value],
                })
            }
        }
    }
}

/// A non-empty environment variable as a path; an empty value counts as
/// unset.
fn env_path(name: &str) -> Option<PathBuf> {
    std::env::var_os(name)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

#[cfg(unix)]
fn is_executable(meta: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::PermissionsExt as _;
    meta.permissions().mode() & 0o111 != 0
}

#[cfg(not(unix))]
fn is_executable(_: &std::fs::Metadata) -> bool {
    true
}

fn resolve_env(name: &str, env_lookup: fn(&str) -> Option<String>) -> Result<String, String> {
    if name == DATABASE_URL_ENV {
        return Err(format!(
            "{DATABASE_URL_ENV} is the store's address and is never given to tasks"
        ));
    }
    env_lookup(name).ok_or_else(|| {
        format!("environment variable {name} is not set in the worker's environment")
    })
}

fn resolve_file(dir: Option<&Path>, name: &str) -> Result<String, String> {
    let Some(dir) = dir else {
        return Err(format!(
            "the `file` provider is not configured ({SECRETS_DIR_ENV} is not set)"
        ));
    };
    let relative = Path::new(name);
    if relative.is_absolute()
        || relative
            .components()
            .any(|c| matches!(c, Component::ParentDir))
    {
        return Err(format!(
            "secret name `{name}` escapes {SECRETS_DIR_ENV}; only a relative path inside it is allowed"
        ));
    }
    let root = std::fs::canonicalize(dir)
        .map_err(|e| format!("{SECRETS_DIR_ENV} ({}) cannot be read: {e}", dir.display()))?;
    let real = std::fs::canonicalize(root.join(relative))
        .map_err(|e| format!("secret file `{name}` cannot be read: {e}"))?;
    // A symlink inside the directory must not lead outside it.
    if !real.starts_with(&root) {
        return Err(format!(
            "secret name `{name}` escapes {SECRETS_DIR_ENV}; only a relative path inside it is allowed"
        ));
    }
    let file =
        File::open(&real).map_err(|e| format!("secret file `{name}` cannot be read: {e}"))?;
    let meta = file
        .metadata()
        .map_err(|e| format!("secret file `{name}` cannot be read: {e}"))?;
    if !meta.is_file() {
        return Err(format!("secret file `{name}` is not a regular file"));
    }
    if meta.len() > MAX_SECRET_BYTES as u64 {
        return Err(format!(
            "secret file `{name}` is larger than {MAX_SECRET_BYTES} bytes"
        ));
    }
    let (bytes, exceeded) = read_bounded(file, MAX_SECRET_BYTES)
        .map_err(|e| format!("secret file `{name}` cannot be read: {e}"))?;
    if exceeded {
        return Err(format!(
            "secret file `{name}` is larger than {MAX_SECRET_BYTES} bytes"
        ));
    }
    String::from_utf8(bytes).map_err(|_| format!("secret file `{name}` is not UTF-8"))
}

/// Most attempts to start a helper that reports `Text file busy` (the file
/// is open for writing by some process right now: a script another test
/// just wrote, or a package update replacing the helper).
const HELPER_BUSY_ATTEMPTS: u32 = 25;
/// Pause between `Text file busy` start attempts.
const HELPER_BUSY_STEP: Duration = Duration::from_millis(10);

/// Start the secret helper, waiting briefly while the executable file is
/// open for writing (`ETXTBSY`), which clears as soon as the writer closes
/// it. Any other start error, or a file still busy after the bounded wait,
/// is returned unchanged.
fn spawn_helper(command: &Path, name: &str) -> std::io::Result<Child> {
    let spawn = || {
        Command::new(command)
            .arg(name)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
    };
    let mut attempt = 1;
    loop {
        match spawn() {
            Err(e)
                if e.kind() == ErrorKind::ExecutableFileBusy && attempt < HELPER_BUSY_ATTEMPTS =>
            {
                attempt += 1;
                std::thread::sleep(HELPER_BUSY_STEP);
            }
            other => return other,
        }
    }
}

fn resolve_command(
    command: Option<&Path>,
    name: &str,
    timeout: Duration,
) -> Result<String, String> {
    let Some(command) = command else {
        return Err(format!(
            "the `command` provider is not configured ({SECRET_COMMAND_ENV} is not set)"
        ));
    };
    // No shell: the helper gets the secret name as its only argument.
    let mut child = spawn_helper(command, name)
        .map_err(|e| format!("the secret helper could not be started: {e}"))?;
    let Some(mut stdout) = child.stdout.take() else {
        let _ = child.kill();
        let _ = child.wait();
        return Err("the secret helper's output could not be captured".to_owned());
    };
    let (tx, rx) = channel();
    let reader = std::thread::Builder::new()
        .name("rustflow-secret-helper".to_owned())
        .spawn(move || {
            // Reading continues to end of file, so a helper writing more than
            // the cap never blocks on a full pipe; only the cap is kept.
            let _ = tx.send(read_bounded(&mut stdout, MAX_SECRET_BYTES));
        });
    if let Err(e) = reader {
        let _ = child.kill();
        let _ = child.wait();
        return Err(format!(
            "reading the secret helper's output could not start: {e}"
        ));
    }
    let deadline = Instant::now() + timeout;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) => {}
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("waiting for the secret helper failed: {e}"));
            }
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Err(format!(
                "the secret helper did not finish within {}",
                describe_timeout(timeout)
            ));
        }
        std::thread::sleep(WAIT_STEP);
    };
    let outcome = match rx.recv_timeout(DRAIN_AFTER_EXIT) {
        Ok(outcome) => outcome,
        Err(RecvTimeoutError::Disconnected) => {
            return Err("reading the secret helper's output failed".to_owned());
        }
        Err(RecvTimeoutError::Timeout) => {
            return Err("the secret helper's output stayed open after it ended".to_owned());
        }
    };
    let (bytes, exceeded) =
        outcome.map_err(|e| format!("reading the secret helper's output failed: {e}"))?;
    if exceeded {
        return Err(format!(
            "the secret helper wrote more than {MAX_SECRET_BYTES} bytes to standard output"
        ));
    }
    if !status.success() {
        return Err(match status.code() {
            Some(code) => format!("the secret helper exited with status {code}"),
            None => "the secret helper was ended by a signal".to_owned(),
        });
    }
    let text = String::from_utf8(bytes)
        .map_err(|_| "the secret helper's output is not UTF-8".to_owned())?;
    Ok(text.trim_end_matches(['\r', '\n']).to_owned())
}

fn describe_timeout(timeout: Duration) -> String {
    if timeout.as_secs() > 0 && timeout.subsec_millis() == 0 {
        format!("{} s", timeout.as_secs())
    } else {
        format!("{} ms", timeout.as_micros().div_ceil(1000).max(1))
    }
}

/// Read at most `max` bytes, then keep draining the source to end of file
/// so a pipe writer never blocks; the flag says whether more than `max`
/// bytes arrived.
fn read_bounded(mut from: impl Read, max: usize) -> std::io::Result<(Vec<u8>, bool)> {
    let mut kept = Vec::new();
    let mut buf = [0u8; 8192];
    let mut exceeded = false;
    loop {
        match from.read(&mut buf) {
            Ok(0) => return Ok((kept, exceeded)),
            Ok(n) => {
                let room = (max + 1).saturating_sub(kept.len());
                if n > room {
                    exceeded = true;
                }
                kept.extend_from_slice(&buf[..n.min(room)]);
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
}

/// Pick the named member of a JSON object secret; it must be a string.
fn field_value(text: &str, field: &str) -> Result<String, String> {
    let Ok(Json::Object(members)) = Json::parse(text) else {
        return Err(format!("the secret with `#{field}` is not a JSON object"));
    };
    match members.into_iter().rev().find(|(k, _)| k == field) {
        Some((_, Json::String(value))) => Ok(value),
        Some(_) => Err(format!("member `{field}` of the secret is not a string")),
        None => Err(format!("the secret has no member `{field}`")),
    }
}
