//! Running one process: spawn, supervise, capture, stop and clean up.
//!
//! The supervising thread owns the child. It notices the leader's exit by
//! polling, signals the group while the leader is still unreaped (on Linux the
//! zombie keeps the group ID reserved), and only then reaps it. A guard kills
//! and reaps the group if supervision unwinds, for example when the caller's
//! sink panics.

use std::ffi::OsString;
use std::io::{self, Read};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, sync_channel};
use std::thread;
use std::time::{Duration, Instant};

use nix::errno::Errno;
use nix::sys::signal::{SigSet, Signal, kill, killpg};
use nix::unistd::Pid;
use rustflow_core::{Clock, SystemClock};

use crate::memory::MemoryLimit;
use crate::{
    CHUNK_BYTES, CancelToken, ChunkData, INHERITED_ENV, OutputChunk, ProcessEnd, ProcessOutcome,
    ProcessSpec, Stream, StreamStats,
};

/// Longest the supervisor sleeps before checking the child, the deadline and
/// the cancel flag again.
const TICK: Duration = Duration::from_millis(20);

/// Chunks buffered between a reader thread and the supervisor.
const CHANNEL_CHUNKS: usize = 16;

enum Event {
    Data(Stream, Vec<u8>),
    /// The reader stopped; `true` at end-of-file, `false` after a read error.
    Done(Stream, bool),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StopReason {
    Timeout,
    Cancel,
}

/// Owns the child until it is reaped. Dropping it unreaped kills the group
/// and the leader and reaps the leader, so no process or zombie outlives a
/// supervisor that unwinds.
struct Supervised {
    child: Child,
    pid: Option<Pid>,
    reaped: bool,
}

impl Supervised {
    /// Signal the group and the leader. Only called while the leader is
    /// unreaped, so its PID (and group ID) cannot belong to anyone else.
    fn signal(&self, sig: Signal) {
        if let Some(pid) = self.pid {
            // ESRCH (already gone) is expected and harmless.
            let _ = killpg(pid, sig);
            // The leader may have moved itself to another group.
            let _ = kill(pid, sig);
        }
    }

    /// Whether the leader has exited, without reaping it where the platform
    /// allows that.
    fn exited(&mut self) -> std::io::Result<bool> {
        #[cfg(all(target_os = "linux", not(target_env = "uclibc")))]
        if let Some(pid) = self.pid {
            use nix::sys::wait::{Id, WaitPidFlag, WaitStatus, waitid};
            let flags = WaitPidFlag::WEXITED | WaitPidFlag::WNOHANG | WaitPidFlag::WNOWAIT;
            return match waitid(Id::Pid(pid), flags) {
                Ok(WaitStatus::StillAlive) => Ok(false),
                Ok(_) => Ok(true),
                Err(e) => Err(std::io::Error::from(e)),
            };
        }
        // Elsewhere `try_wait` reaps; the caller signals the group right
        // after, so the window is a few microseconds (see ADR-004).
        match self.child.try_wait() {
            Ok(Some(_)) => {
                self.reaped = true;
                Ok(true)
            }
            Ok(None) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Reap the leader and return its status.
    fn reap(&mut self) -> std::io::Result<ExitStatus> {
        let status = self.child.wait();
        self.reaped = true;
        status
    }
}

impl Drop for Supervised {
    fn drop(&mut self) {
        if !self.reaped {
            self.signal(Signal::SIGKILL);
            let _ = self.child.wait();
        }
    }
}

/// Run `spec` to completion, passing output chunks to `sink` in order.
///
/// Blocks the calling thread. Process errors are reported in
/// [`ProcessOutcome::end`]. If `sink` panics, the process group is killed
/// and the leader reaped before the panic continues.
pub fn run(
    spec: &ProcessSpec,
    cancel: &CancelToken,
    sink: &mut dyn FnMut(OutputChunk),
) -> ProcessOutcome {
    run_via(spec, cancel, sink, None)
}

/// [`run`], starting the process through `launcher` when one is given (see
/// [`Executor::with_launcher`](crate::Executor::with_launcher)). The program
/// is looked up first, so a missing or non-executable program is still a
/// spawn failure.
pub(crate) fn run_via(
    spec: &ProcessSpec,
    cancel: &CancelToken,
    sink: &mut dyn FnMut(OutputChunk),
    launcher: Option<&[OsString]>,
) -> ProcessOutcome {
    let Some((program, args)) = spec.argv.split_first() else {
        return ProcessOutcome::not_started(ProcessEnd::SpawnFailed(
            "empty argv: a task needs a program to run".to_owned(),
        ));
    };
    if cancel.is_canceled() {
        return ProcessOutcome::not_started(ProcessEnd::Canceled);
    }
    let (mut cmd, via) = match launcher.and_then(<[OsString]>::split_first) {
        Some((launcher, leading)) => {
            let path = spec
                .env
                .get("PATH")
                .map(OsString::from)
                .or_else(|| std::env::var_os("PATH"));
            if let Err(e) = find_program(program, path.as_deref(), spec.cwd.as_deref()) {
                return ProcessOutcome::not_started(ProcessEnd::SpawnFailed(format!(
                    "{program}: {e}"
                )));
            }
            let mut c = Command::new(launcher);
            c.args(leading).arg(program);
            (c, Some(launcher))
        }
        None => (Command::new(program), None),
    };
    cmd.args(args).env_clear();
    for key in INHERITED_ENV {
        if let Some(value) = std::env::var_os(key) {
            cmd.env(key, value);
        }
    }
    cmd.envs(&spec.env)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    if let Some(dir) = &spec.cwd {
        cmd.current_dir(dir);
    }

    // The cgroup is set up before the process starts: a host that cannot
    // enforce the limit refuses the attempt and the task never runs
    // unlimited (RF-113, ADR-033).
    let who = match &spec.task {
        Some(task) => format!("task {task}"),
        None => program.clone(),
    };
    let limit = match spec.memory_bytes {
        None => None,
        Some(bytes) => match MemoryLimit::create(bytes) {
            Ok(limit) => Some((limit, bytes)),
            Err(why) => {
                return ProcessOutcome::not_started(ProcessEnd::SpawnFailed(format!(
                    "{who}: resources.memory ({bytes} bytes) cannot be enforced: {why}; \
                     the task was not started"
                )));
            }
        },
    };

    let started = Instant::now();
    let child = match cmd.spawn() {
        Ok(child) => child,
        Err(e) => {
            // The program itself was found above, so a failure here is the
            // launcher's: say so, or the message would blame the task.
            let message = match via {
                Some(l) => format!(
                    "{program}: could not start the task launcher {}: {e}",
                    l.to_string_lossy()
                ),
                None => format!("{program}: {e}"),
            };
            return ProcessOutcome::not_started(ProcessEnd::SpawnFailed(message));
        }
    };
    // The child leads its own group, so its PID is the group ID.
    let pid = i32::try_from(child.id()).ok().map(Pid::from_raw);
    let mut proc = Supervised {
        child,
        pid,
        reaped: false,
    };
    // The leader leads the task's process group and every process the task
    // starts is in its cgroup; moving the leader in now puts the group under
    // the limit. The cgroup lives until this function returns.
    if let Some((limit, bytes)) = &limit {
        let placed = match pid {
            Some(p) => limit.place(p.as_raw()),
            None => Err("the child's pid does not fit in an i32".to_owned()),
        };
        if let Err(why) = placed {
            // `proc` drops here: the group is killed and the leader reaped.
            return ProcessOutcome::not_started(ProcessEnd::SpawnFailed(format!(
                "{who}: resources.memory ({bytes} bytes) could not be enforced: {why}; \
                 the process was stopped"
            )));
        }
    }

    let (tx, rx) = sync_channel::<Event>(CHANNEL_CHUNKS);
    let mut readers_ok = true;
    if let Some(out) = proc.child.stdout.take() {
        readers_ok &= spawn_reader("rustflow-stdout", out, Stream::Stdout, tx.clone());
    }
    if let Some(err) = proc.child.stderr.take() {
        readers_ok &= spawn_reader("rustflow-stderr", err, Stream::Stderr, tx);
    }
    if !readers_ok {
        // `proc` is dropped here: the group is killed and the leader reaped.
        return ProcessOutcome::not_started(ProcessEnd::SpawnFailed(
            "could not start output reader threads; the process was killed".to_owned(),
        ));
    }

    supervise(spec, cancel, sink, &rx, started, &mut proc)
}

fn spawn_reader(
    name: &str,
    mut pipe: impl Read + Send + 'static,
    stream: Stream,
    tx: SyncSender<Event>,
) -> bool {
    thread::Builder::new()
        .name(name.to_owned())
        .spawn(move || {
            let mut buf = vec![0u8; CHUNK_BYTES];
            let at_eof = loop {
                match pipe.read(&mut buf) {
                    Ok(0) => break true,
                    Ok(n) => {
                        if tx.send(Event::Data(stream, buf[..n].to_vec())).is_err() {
                            return; // supervisor gone; stop reading
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(_) => break false,
                }
            };
            let _ = tx.send(Event::Done(stream, at_eof));
        })
        .is_ok()
}

struct Capture<'a> {
    sink: &'a mut dyn FnMut(OutputChunk),
    cap: u64,
    seq: u64,
    stdout: StreamStats,
    stderr: StreamStats,
    stdout_done: bool,
    stderr_done: bool,
}

impl Capture<'_> {
    fn stats(&mut self, stream: Stream) -> &mut StreamStats {
        match stream {
            Stream::Stdout => &mut self.stdout,
            Stream::Stderr => &mut self.stderr,
        }
    }

    fn done(&mut self, stream: Stream, at_eof: bool) {
        self.stats(stream).complete = at_eof;
        match stream {
            Stream::Stdout => self.stdout_done = true,
            Stream::Stderr => self.stderr_done = true,
        }
    }

    fn emit(&mut self, stream: Stream, offset: u64, data: ChunkData) {
        let chunk = OutputChunk {
            seq: self.seq,
            stream,
            offset,
            at: SystemClock.now(),
            data,
        };
        self.seq += 1;
        (self.sink)(chunk);
    }

    fn data(&mut self, stream: Stream, bytes: Vec<u8>) {
        let cap = self.cap;
        let st = self.stats(stream);
        let len = bytes.len() as u64;
        st.seen += len;
        let room = cap.saturating_sub(st.kept);
        let keep = room.min(len);
        let offset = st.kept;
        st.kept += keep;
        let newly_truncated = keep < len && !st.truncated;
        if newly_truncated {
            st.truncated = true;
        }
        if keep > 0 {
            let mut bytes = bytes;
            // keep <= len <= CHUNK_BYTES, so it fits in usize.
            bytes.truncate(usize::try_from(keep).unwrap_or(usize::MAX));
            self.emit(stream, offset, ChunkData::Bytes(bytes));
        }
        if newly_truncated {
            self.emit(stream, cap, ChunkData::Truncated);
        }
    }
}

/// `start + d`, or `None` ("never") if that is past what `Instant` can hold.
fn after(start: Instant, d: Duration) -> Option<Instant> {
    start.checked_add(d)
}

fn supervise(
    spec: &ProcessSpec,
    cancel: &CancelToken,
    sink: &mut dyn FnMut(OutputChunk),
    rx: &Receiver<Event>,
    started: Instant,
    proc: &mut Supervised,
) -> ProcessOutcome {
    let mut cap = Capture {
        sink,
        cap: u64::try_from(spec.max_output_bytes).unwrap_or(u64::MAX),
        seq: 0,
        stdout: StreamStats::default(),
        stderr: StreamStats::default(),
        stdout_done: false,
        stderr_done: false,
    };
    let deadline = spec.timeout.and_then(|t| after(started, t));
    let mut exit: Option<std::io::Result<ExitStatus>> = None;
    let mut stop: Option<StopReason> = None;
    let mut kill_at: Option<Instant> = None;
    let mut kill_sent = false;
    let mut drain_until: Option<Instant> = None;
    let mut readers_gone = false;

    loop {
        if !readers_gone {
            match rx.recv_timeout(TICK) {
                Ok(Event::Data(stream, bytes)) => cap.data(stream, bytes),
                Ok(Event::Done(stream, at_eof)) => cap.done(stream, at_eof),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => readers_gone = true,
            }
        } else if exit.is_none() {
            thread::sleep(TICK);
        }

        let now = Instant::now();
        if exit.is_none() {
            // Check for exit first, so a process that finished before its
            // deadline is reported as exited.
            let exited = proc.exited();
            if !matches!(exited, Ok(false)) {
                // Stop anything the task left behind in its group while the
                // unreaped leader still reserves the group ID.
                proc.signal(Signal::SIGKILL);
                exit = Some(match exited {
                    Err(e) => {
                        let _ = proc.reap();
                        Err(e)
                    }
                    Ok(_) if proc.reaped => {
                        // Already reaped by `try_wait`; read it back.
                        proc.child.try_wait().and_then(|s| {
                            s.ok_or_else(|| std::io::Error::other("exit status not available"))
                        })
                    }
                    Ok(_) => proc.reap(),
                });
                drain_until = after(Instant::now(), spec.drain_timeout);
                continue;
            }
            if stop.is_none() {
                if cancel.is_canceled() {
                    stop = Some(StopReason::Cancel);
                } else if deadline.is_some_and(|d| now >= d) {
                    stop = Some(StopReason::Timeout);
                }
                if stop.is_some() {
                    proc.signal(Signal::SIGTERM);
                    kill_at = after(now, spec.grace);
                }
            }
            if !kill_sent && kill_at.is_some_and(|k| now >= k) {
                proc.signal(Signal::SIGKILL);
                kill_sent = true;
            }
        } else if (cap.stdout_done && cap.stderr_done) || readers_gone {
            break;
        } else if drain_until.is_some_and(|d| now >= d) {
            break; // a process outside the group still holds a pipe
        }
    }

    let end = match (stop, exit) {
        (Some(StopReason::Timeout), _) => ProcessEnd::TimedOut,
        (Some(StopReason::Cancel), _) => ProcessEnd::Canceled,
        (None, Some(Ok(status))) => end_from_status(status),
        (None, Some(Err(e))) => ProcessEnd::WaitFailed(e.to_string()),
        (None, None) => ProcessEnd::WaitFailed("process status was never read".to_owned()),
    };
    ProcessOutcome {
        end,
        duration: started.elapsed(),
        stdout: cap.stdout,
        stderr: cap.stderr,
    }
}

fn end_from_status(status: ExitStatus) -> ProcessEnd {
    if let Some(code) = status.code() {
        ProcessEnd::Exited(code)
    } else if let Some(sig) = status.signal() {
        ProcessEnd::Signaled(sig)
    } else {
        ProcessEnd::WaitFailed(format!("unrecognised exit status {status}"))
    }
}

/// Default search path when `PATH` is unset, as glibc's `execvp` uses.
const DEFAULT_PATH: &str = "/bin:/usr/bin";

/// Find `program` the way `execvp` would: as a path if it contains `/`
/// (relative to `cwd`), otherwise in each directory of `path`. The error is
/// the one a direct spawn would report.
fn find_program(
    program: &str,
    path: Option<&std::ffi::OsStr>,
    cwd: Option<&Path>,
) -> io::Result<()> {
    let executable = |p: &Path| -> io::Result<()> {
        let meta = std::fs::metadata(p)?;
        if meta.is_dir() || meta.permissions().mode() & 0o111 == 0 {
            return Err(io::Error::from_raw_os_error(Errno::EACCES as i32));
        }
        Ok(())
    };
    if program.contains('/') {
        let p = Path::new(program);
        return match cwd {
            Some(dir) if p.is_relative() => executable(&dir.join(p)),
            _ => executable(p),
        };
    }
    let dirs = path.map_or_else(|| DEFAULT_PATH.into(), std::ffi::OsStr::to_os_string);
    let mut denied = None;
    for dir in std::env::split_paths(&dirs) {
        // An empty or relative entry is resolved where the task runs, as
        // `execvp` in the launcher resolves it after changing directory.
        let dir = if dir.as_os_str().is_empty() {
            Path::new(".").to_path_buf()
        } else {
            dir
        };
        let dir = match cwd {
            Some(base) if dir.is_relative() => base.join(dir),
            _ => dir,
        };
        match executable(&dir.join(program)) {
            Ok(()) => return Ok(()),
            Err(e) if e.raw_os_error() == Some(Errno::EACCES as i32) => denied = Some(e),
            Err(_) => {}
        }
    }
    Err(denied.unwrap_or_else(|| io::Error::from_raw_os_error(Errno::ENOENT as i32)))
}

/// The launcher side of [`Executor::with_launcher`](crate::Executor::with_launcher):
/// clear the signal mask inherited from the parent (a process that waits for
/// `SIGINT`/`SIGTERM` with `sigwait` blocks them, and a blocked mask survives
/// `exec`), then replace this process with `program`. Returns only on
/// failure. Call it while the process has a single thread.
pub fn exec_task(program: &str, args: &[String]) -> io::Error {
    if let Err(e) = SigSet::empty().thread_set_mask() {
        return io::Error::from(e);
    }
    Command::new(program).args(args).exec()
}
