//! Benchmark payload: the task body that both RustFlow and Apache Airflow run,
//! so differences in results come from orchestration, not from the task.
//!
//! ```text
//! rf-bench-payload --engine E --pipeline P --task T --duration SECONDS --sink DIR
//!                  [--item I] [--mode sleep|cpu] [--seed S] [--flaky | --fail-every N]
//! ```
//!
//! Each successful call appends one JSON line to `DIR/effects.jsonl` with the
//! engine, pipeline, task, item, a deterministic result hash and the wall-clock
//! times (ns since the Unix epoch) at which the payload started and ended. The
//! benchmark collectors use these lines as an engine-neutral clock and the
//! equivalence check uses them to prove both engines did the same work.
//!
//! Exit codes: 0 success, 1 deliberate failure (`--flaky`, `--fail-every`),
//! 2 usage error, 3 I/O error. Standard library only.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn now_ns() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}

/// FNV-1a, 64 bit. Deterministic across engines, runs and platforms; the
/// harness has the same function in `bench_spec.result_hash`.
pub fn fnv1a64(data: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in data {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

/// The task's result: a hash of seed, pipeline, task and item.
pub fn result_hash(pipeline: &str, task: &str, item: Option<&str>, seed: &str) -> String {
    let text = format!("{seed}|{pipeline}|{task}|{}", item.unwrap_or(""));
    format!("{:016x}", fnv1a64(text.as_bytes()))
}

#[derive(Debug, Default)]
struct Args {
    engine: String,
    pipeline: String,
    task: String,
    duration: f64,
    sink: PathBuf,
    item: Option<String>,
    cpu: bool,
    seed: String,
    flaky: bool,
    fail_every: u64,
}

fn parse(argv: &[String]) -> Result<Args, String> {
    let mut a = Args {
        seed: "rf-bench-1".into(),
        ..Args::default()
    };
    let (mut engine, mut pipeline, mut task, mut duration, mut sink) =
        (None, None, None, None, None);
    let mut it = argv.iter();
    while let Some(k) = it.next() {
        let mut val = || {
            it.next()
                .cloned()
                .ok_or_else(|| format!("{k} needs a value"))
        };
        match k.as_str() {
            "--engine" => engine = Some(val()?),
            "--pipeline" => pipeline = Some(val()?),
            "--task" => task = Some(val()?),
            "--duration" => {
                let v = val()?;
                let d: f64 = v.parse().map_err(|_| format!("bad --duration {v}"))?;
                if !d.is_finite() || d < 0.0 {
                    return Err("--duration must be >= 0".into());
                }
                duration = Some(d);
            }
            "--sink" => sink = Some(PathBuf::from(val()?)),
            "--item" => a.item = Some(val()?),
            "--mode" => match val()?.as_str() {
                "sleep" => a.cpu = false,
                "cpu" => a.cpu = true,
                m => return Err(format!("--mode must be sleep or cpu, not {m}")),
            },
            "--seed" => a.seed = val()?,
            "--flaky" => a.flaky = true,
            "--fail-every" => {
                let v = val()?;
                a.fail_every = v.parse().map_err(|_| format!("bad --fail-every {v}"))?;
            }
            other => return Err(format!("unknown argument {other}")),
        }
    }
    a.engine = engine.ok_or("--engine is required")?;
    a.pipeline = pipeline.ok_or("--pipeline is required")?;
    a.task = task.ok_or("--task is required")?;
    a.duration = duration.ok_or("--duration is required")?;
    a.sink = sink.ok_or("--sink is required")?;
    if a.flaky && a.fail_every > 0 {
        return Err("--flaky and --fail-every are exclusive".into());
    }
    Ok(a)
}

/// Count calls per (pipeline, task) under an exclusive file lock and return
/// this call's number, from 0. The engines do not all give a task its run id,
/// so deliberate failures use this counter; it is only correct for serial runs,
/// which the workloads that use it guarantee.
fn call_number(sink: &Path, pipeline: &str, task: &str) -> std::io::Result<u64> {
    let dir = sink.join("counters");
    fs::create_dir_all(&dir)?;
    let mut f = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join(format!("{pipeline}.{task}.count")))?;
    f.lock()?;
    let mut s = String::new();
    f.read_to_string(&mut s)?;
    let n: u64 = s.trim().parse().unwrap_or(0);
    f.set_len(0)?;
    f.seek(SeekFrom::Start(0))?;
    write!(f, "{}", n + 1)?;
    f.sync_all()?;
    f.unlock()?;
    Ok(n)
}

fn burn_cpu(d: Duration) {
    let end = Instant::now() + d;
    let mut x = 0u64;
    while Instant::now() < end {
        for i in 0..10_000u64 {
            x = fnv1a64(&(x ^ i).to_le_bytes());
        }
    }
    std::hint::black_box(x);
}

fn append_effect(path: &Path, line: &str) -> std::io::Result<()> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    let mut f: File = OpenOptions::new().create(true).append(true).open(path)?;
    f.lock()?;
    f.write_all(line.as_bytes())?;
    f.write_all(b"\n")?;
    f.sync_all()?;
    f.unlock()
}

fn json_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn run(a: &Args, start_ns: u128) -> Result<String, (u8, String)> {
    let io = |e: std::io::Error| (3u8, format!("i/o error: {e}"));
    if a.flaky && call_number(&a.sink, &a.pipeline, &a.task).map_err(io)? % 2 == 0 {
        return Err((
            1,
            format!(
                "deliberate first-attempt failure for {}.{}",
                a.pipeline, a.task
            ),
        ));
    }
    if a.fail_every > 0
        && call_number(&a.sink, &a.pipeline, &a.task).map_err(io)? % a.fail_every
            == a.fail_every - 1
    {
        return Err((
            1,
            format!(
                "deliberate failure (every {}th run) for {}.{}",
                a.fail_every, a.pipeline, a.task
            ),
        ));
    }
    let d = Duration::from_secs_f64(a.duration);
    if a.cpu {
        burn_cpu(d);
    } else {
        std::thread::sleep(d);
    }
    let hash = result_hash(&a.pipeline, &a.task, a.item.as_deref(), &a.seed);
    let end_ns = now_ns();
    let item = a
        .item
        .as_deref()
        .map(json_str)
        .unwrap_or_else(|| "null".into());
    let line = format!(
        "{{\"engine\": {}, \"item\": {item}, \"pid\": {}, \"pipeline\": {}, \"result_hash\": {}, \"task_id\": {}, \"user_end_ns\": {end_ns}, \"user_start_ns\": {start_ns}}}",
        json_str(&a.engine),
        std::process::id(),
        json_str(&a.pipeline),
        json_str(&hash),
        json_str(&a.task),
    );
    append_effect(&a.sink.join("effects.jsonl"), &line).map_err(io)?;
    Ok(format!(
        "{{\"result_hash\": {}, \"count\": 1}}",
        json_str(&hash)
    ))
}

fn main() -> ExitCode {
    let start_ns = now_ns();
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let a = match parse(&argv) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("rf-bench-payload: {e}");
            return ExitCode::from(2);
        }
    };
    match run(&a, start_ns) {
        Ok(out) => {
            println!("{out}");
            ExitCode::SUCCESS
        }
        Err((code, msg)) => {
            eprintln!("{msg}");
            ExitCode::from(code)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(extra: &[&str], sink: &Path) -> Args {
        let mut v: Vec<String> = [
            "--engine",
            "e",
            "--pipeline",
            "p",
            "--task",
            "t",
            "--duration",
            "0",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        v.push("--sink".into());
        v.push(sink.display().to_string());
        v.extend(extra.iter().map(|s| s.to_string()));
        parse(&v).unwrap()
    }

    fn tmp(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("rfbp-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn known_hash_vector() {
        // Same vector as benchmarks/tests/test_bench.py.
        assert_eq!(fnv1a64(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv1a64(b"a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(
            result_hash("p", "t", None, "s"),
            format!("{:016x}", fnv1a64(b"s|p|t|"))
        );
    }

    #[test]
    fn effect_line_written() {
        let d = tmp("effect");
        run(&args(&["--item", "007"], &d), now_ns()).unwrap();
        let text = fs::read_to_string(d.join("effects.jsonl")).unwrap();
        assert_eq!(text.lines().count(), 1);
        assert!(text.contains("\"item\": \"007\""));
        assert!(text.contains(&result_hash("p", "t", Some("007"), "rf-bench-1")));
    }

    #[test]
    fn flaky_fails_odd_calls() {
        let d = tmp("flaky");
        let a = args(&["--flaky"], &d);
        assert_eq!(run(&a, 0).unwrap_err().0, 1);
        assert!(run(&a, 0).is_ok());
        assert_eq!(run(&a, 0).unwrap_err().0, 1);
        let text = fs::read_to_string(d.join("effects.jsonl")).unwrap();
        assert_eq!(text.lines().count(), 1);
    }

    #[test]
    fn fail_every_third() {
        let d = tmp("every");
        let a = args(&["--fail-every", "3"], &d);
        let got: Vec<bool> = (0..6).map(|_| run(&a, 0).is_ok()).collect();
        assert_eq!(got, [true, true, false, true, true, false]);
    }

    #[test]
    fn usage_errors() {
        assert!(parse(&["--engine".into()]).is_err());
        assert!(parse(&[]).is_err());
        let d = tmp("usage");
        let mut v: Vec<String> = [
            "--engine",
            "e",
            "--pipeline",
            "p",
            "--task",
            "t",
            "--duration",
            "-1",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        v.extend(["--sink".to_string(), d.display().to_string()]);
        assert!(parse(&v).is_err());
    }

    #[test]
    fn json_escaping() {
        assert_eq!(json_str("a\"b\\c\n"), "\"a\\\"b\\\\c\\u000a\"");
    }
}
