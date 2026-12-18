//! Running one process: spawn, supervise, capture, stop and clean up.

use std::io::Read;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, sync_channel};
use std::thread;
use std::time::{Duration, Instant};

use nix::sys::signal::{Signal, killpg};
use nix::unistd::Pid;
use rustflow_core::{Clock, SystemClock};

use crate::{
    CHUNK_BYTES, CancelToken, ChunkData, INHERITED_ENV, OutputChunk, ProcessEnd, ProcessOutcome,
    ProcessSpec, Stream, StreamStats,
};

/// How often the supervisor wakes to check the deadline and the cancel flag.
const TICK: Duration = Duration::from_millis(20);

/// Chunks buffered between a reader thread and the supervisor.
const CHANNEL_CHUNKS: usize = 16;

enum Event {
    Data(Stream, Vec<u8>),
    Eof(Stream),
    Exited(std::io::Result<ExitStatus>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StopReason {
    Timeout,
    Cancel,
}

/// Run `spec` to completion, passing output chunks to `sink` in order.
///
/// Blocks the calling thread. Never panics on process errors; they are
/// reported in [`ProcessOutcome::end`].
pub fn run(
    spec: &ProcessSpec,
    cancel: &CancelToken,
    sink: &mut dyn FnMut(OutputChunk),
) -> ProcessOutcome {
    let Some((program, args)) = spec.argv.split_first() else {
        return ProcessOutcome::not_started(ProcessEnd::SpawnFailed(
            "empty argv: a task needs a program to run".to_owned(),
        ));
    };
    let mut cmd = Command::new(program);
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

    let started = Instant::now();
    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(e) => {
            return ProcessOutcome::not_started(ProcessEnd::SpawnFailed(format!("{program}: {e}")));
        }
    };
    // The child leads its own group, so its PID is the group ID.
    let group = i32::try_from(child.id()).ok().map(Pid::from_raw);
    let signal_group = |sig: Signal| {
        if let Some(pg) = group {
            // ESRCH (group already gone) is expected and harmless.
            let _ = killpg(pg, sig);
        }
    };

    let (tx, rx) = sync_channel::<Event>(CHANNEL_CHUNKS);
    let mut threads_ok = true;
    if let Some(out) = child.stdout.take() {
        threads_ok &= spawn_reader("rustflow-stdout", out, Stream::Stdout, tx.clone());
    }
    if let Some(err) = child.stderr.take() {
        threads_ok &= spawn_reader("rustflow-stderr", err, Stream::Stderr, tx.clone());
    }
    let waiter_tx = tx;
    let waiter = thread::Builder::new()
        .name("rustflow-wait".to_owned())
        .spawn(move || {
            let status = child.wait();
            let _ = waiter_tx.send(Event::Exited(status));
        });
    if waiter.is_err() || !threads_ok {
        signal_group(Signal::SIGKILL);
        return ProcessOutcome::not_started(ProcessEnd::SpawnFailed(
            "could not start supervisor threads".to_owned(),
        ));
    }

    supervise(spec, cancel, sink, &rx, started, &signal_group)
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
            loop {
                match pipe.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        if tx.send(Event::Data(stream, buf[..n].to_vec())).is_err() {
                            return; // supervisor gone; stop reading
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(_) => break,
                }
            }
            let _ = tx.send(Event::Eof(stream));
        })
        .is_ok()
}

struct Capture<'a> {
    sink: &'a mut dyn FnMut(OutputChunk),
    cap: u64,
    seq: u64,
    stdout: StreamStats,
    stderr: StreamStats,
}

impl Capture<'_> {
    fn stats(&mut self, stream: Stream) -> &mut StreamStats {
        match stream {
            Stream::Stdout => &mut self.stdout,
            Stream::Stderr => &mut self.stderr,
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

fn supervise(
    spec: &ProcessSpec,
    cancel: &CancelToken,
    sink: &mut dyn FnMut(OutputChunk),
    rx: &Receiver<Event>,
    started: Instant,
    signal_group: &dyn Fn(Signal),
) -> ProcessOutcome {
    let mut cap = Capture {
        sink,
        cap: u64::try_from(spec.max_output_bytes).unwrap_or(u64::MAX),
        seq: 0,
        stdout: StreamStats::default(),
        stderr: StreamStats::default(),
    };
    let deadline = spec.timeout.map(|t| started + t);
    let mut exit: Option<std::io::Result<ExitStatus>> = None;
    let mut stop: Option<StopReason> = None;
    let mut term_sent: Option<Instant> = None;
    let mut kill_sent = false;
    let mut drain_until: Option<Instant> = None;

    loop {
        match rx.recv_timeout(TICK) {
            Ok(Event::Data(stream, bytes)) => cap.data(stream, bytes),
            Ok(Event::Eof(stream)) => cap.stats(stream).complete = true,
            Ok(Event::Exited(status)) => {
                exit = Some(status);
                // Stop anything the task left behind in its group, so it
                // cannot outlive the task or hold the output pipes open.
                signal_group(Signal::SIGKILL);
                drain_until = Some(Instant::now() + spec.drain_timeout);
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }

        let now = Instant::now();
        if exit.is_none() {
            if stop.is_none() {
                if cancel.is_canceled() {
                    stop = Some(StopReason::Cancel);
                } else if deadline.is_some_and(|d| now >= d) {
                    stop = Some(StopReason::Timeout);
                }
                if stop.is_some() {
                    signal_group(Signal::SIGTERM);
                    term_sent = Some(now);
                }
            }
            if let Some(t) = term_sent
                && !kill_sent
                && now >= t + spec.grace
            {
                signal_group(Signal::SIGKILL);
                kill_sent = true;
            }
        } else if cap.stdout.complete && cap.stderr.complete {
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
        (None, None) => ProcessEnd::WaitFailed("process status was never reported".to_owned()),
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
