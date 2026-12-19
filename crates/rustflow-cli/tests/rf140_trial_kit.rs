//! RF-140: the trial kit in `deploy/` stays in step with the binary. The
//! example pipelines validate, every command line the manifests and units
//! give `rustflow` parses, the files kustomize lists exist, and the image
//! builds with the pinned toolchain. See specs/RF-140-trial-kit.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc::{Sender, channel};
use std::time::{Duration, Instant};

use rustflow_cli::parse_invocation;

const BIN: &str = env!("CARGO_BIN_EXE_rustflow");

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn read(rel: &str) -> String {
    let path = repo().join(rel);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// The items of the YAML block list under `key:` (one `- item` per line),
/// for the simple lists the kit's manifests use.
fn block_list(text: &str, key: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        if line.trim() != format!("{key}:") {
            continue;
        }
        let indent = line.len() - line.trim_start().len();
        for item in lines.by_ref() {
            let t = item.trim();
            if item.len() - item.trim_start().len() <= indent || !t.starts_with("- ") {
                break;
            }
            let v = t.trim_start_matches("- ");
            let v = v.split(" #").next().unwrap_or(v).trim();
            out.push(v.to_owned());
        }
        break;
    }
    out
}

fn parses(args: &[String], source: &str) {
    if let Err(e) = parse_invocation(args) {
        panic!(
            "{source}: `rustflow {}` does not parse: {e}",
            args.join(" ")
        );
    }
}

#[test]
fn example_pipelines_validate() {
    let dir = repo().join("deploy/kubernetes/pipelines");
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "yaml"))
        .collect();
    files.sort();
    assert!(!files.is_empty());
    let out = Command::new(BIN)
        .arg("validate")
        .args(&files)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

fn new_tag(text: &str) -> String {
    let line = text
        .lines()
        .find(|l| l.trim().starts_with("newTag:"))
        .unwrap();
    let v = line.trim().trim_start_matches("newTag:");
    v.split(" #")
        .next()
        .unwrap()
        .trim()
        .trim_matches('"')
        .to_owned()
}

#[test]
fn kustomizations_list_existing_files() {
    let text = read("deploy/kubernetes/kustomization.yaml");
    let resources = block_list(&text, "resources");
    let files = block_list(&text, "files");
    assert!(resources.len() >= 4, "{resources:?}");
    for rel in resources.iter().chain(&files) {
        let path = repo().join("deploy/kubernetes").join(rel);
        assert!(path.is_file(), "kustomization.yaml lists missing {rel}");
    }
    // Real secrets come from elsewhere; the namespace belongs to its owner;
    // the upgrade Job is applied on its own first.
    for kept_out in ["secret", "namespace", "job"] {
        assert!(
            !resources.iter().any(|r| r.contains(kept_out)),
            "{resources:?}"
        );
    }
    // Every example pipeline is in the ConfigMap.
    for entry in std::fs::read_dir(repo().join("deploy/kubernetes/pipelines")).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        let listed = format!("pipelines/{name}");
        assert!(
            files.contains(&listed),
            "{listed} is not in configMapGenerator"
        );
    }

    let upgrade = read("deploy/kubernetes/upgrade/kustomization.yaml");
    let upgrade_resources = block_list(&upgrade, "resources");
    assert!(!upgrade_resources.is_empty());
    for rel in upgrade_resources {
        let path = repo().join("deploy/kubernetes/upgrade").join(&rel);
        assert!(
            path.is_file(),
            "upgrade/kustomization.yaml lists missing {rel}"
        );
    }
    assert_eq!(
        new_tag(&text),
        new_tag(&upgrade),
        "the two image tags differ"
    );
}

#[test]
fn manifest_command_lines_parse() {
    for (file, first) in [
        ("deploy/kubernetes/serve.yaml", "serve"),
        ("deploy/kubernetes/worker.yaml", "worker"),
        ("deploy/kubernetes/upgrade/db-upgrade-job.yaml", "db"),
    ] {
        let text = read(file);
        let mut args = block_list(&text, "args");
        if args.is_empty() {
            // `args: [db, upgrade, ...]` on one line.
            let line = text
                .lines()
                .find(|l| l.trim().starts_with("args: ["))
                .unwrap();
            let inner = line
                .trim()
                .trim_start_matches("args: [")
                .trim_end_matches(']');
            args = inner.split(',').map(|s| s.trim().to_owned()).collect();
        }
        assert_eq!(args.first().map(String::as_str), Some(first), "{file}");
        parses(&args, file);
    }
}

#[test]
fn systemd_command_lines_parse() {
    for file in [
        "deploy/single-host/rustflow-serve.service",
        "deploy/single-host/rustflow-worker.service",
    ] {
        let text = read(file);
        let mut seen = 0;
        for line in text.lines() {
            let Some(cmd) = line
                .strip_prefix("ExecStart=")
                .or_else(|| line.strip_prefix("ExecStartPre="))
            else {
                continue;
            };
            let mut words = cmd.split_whitespace();
            assert_eq!(words.next(), Some("/usr/local/bin/rustflow"), "{file}");
            let args: Vec<String> = words.map(str::to_owned).collect();
            parses(&args, file);
            seen += 1;
        }
        assert!(seen >= 1, "{file} has no ExecStart");
    }
}

#[test]
fn image_uses_the_pinned_toolchain() {
    let toolchain = read("rust-toolchain.toml");
    let version = toolchain
        .lines()
        .find_map(|l| l.trim().strip_prefix("channel = "))
        .unwrap()
        .trim_matches('"');
    let dockerfile = read("deploy/container/Dockerfile");
    let code: Vec<&str> = dockerfile
        .lines()
        .filter(|l| !l.trim_start().starts_with('#'))
        .collect();
    let build = code
        .iter()
        .find(|l| l.starts_with("FROM") && l.contains("rust:"))
        .unwrap();
    assert!(
        build.contains(&format!("rust:{version}-")),
        "Dockerfile builds with `{build}`, rust-toolchain.toml pins {version}"
    );
    assert!(
        code.iter()
            .any(|l| l.starts_with("RUN cargo build") && l.contains("--locked")),
        "the image must build from Cargo.lock"
    );
    assert!(
        code.contains(&"USER 10001"),
        "the image must not run as root"
    );
}

fn forward(stream: impl Read + Send + 'static, tx: Sender<String>) {
    std::thread::spawn(move || {
        for line in BufReader::new(stream).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
}

/// `serve` loads pipelines that are symbolic links, laid out as Kubernetes
/// mounts a ConfigMap: `NAME.yaml -> ..data/NAME.yaml`, `..data -> ..v1/`.
#[cfg(unix)]
#[test]
fn serve_loads_pipelines_mounted_as_a_config_map() {
    use std::os::unix::fs::symlink;

    let n = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let root = std::env::temp_dir().join(format!("rustflow-rf140-{}-{n}", std::process::id()));
    let mount = root.join("pipelines");
    std::fs::create_dir_all(mount.join("..v1")).unwrap();
    std::fs::write(
        mount.join("..v1/linked.yaml"),
        "version: 1\nname: linked\ntasks:\n  a:\n    command: [sh, -c, 'true']\n",
    )
    .unwrap();
    symlink("..v1", mount.join("..data")).unwrap();
    symlink("..data/linked.yaml", mount.join("linked.yaml")).unwrap();
    // A link to a directory is not a pipeline file.
    symlink("..v1", mount.join("dir.yaml")).unwrap();

    let mut child = Command::new(BIN)
        .args(["serve", "--pipelines"])
        .arg(&mount)
        .args(["--bind", "127.0.0.1:0", "--no-execute", "--state-dir"])
        .arg(root.join("state"))
        .env_remove("RUSTFLOW_HOME")
        .env_remove("RUSTFLOW_LOG_FORMAT")
        .env_remove("RUSTFLOW_API_TOKEN")
        .env_remove("RUSTFLOW_DATABASE_URL")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let (tx, rx) = channel();
    forward(child.stdout.take().unwrap(), tx.clone());
    forward(child.stderr.take().unwrap(), tx);

    let deadline = Instant::now() + Duration::from_secs(20);
    let mut seen = Vec::new();
    while !seen.iter().any(|l: &String| l.starts_with("listening on ")) {
        let left = deadline.saturating_duration_since(Instant::now());
        match rx.recv_timeout(left) {
            Ok(l) => seen.push(l),
            Err(e) => {
                let _ = child.kill();
                panic!("serve did not start ({e}): {seen:?}");
            }
        }
    }
    // Ask the API which pipelines it loaded.
    let listening = seen
        .iter()
        .find(|l| l.starts_with("listening on "))
        .unwrap();
    let addr = listening.trim_start_matches("listening on ").to_owned();
    let token = std::fs::read_to_string(root.join("state/api-token")).unwrap();
    let mut conn = std::net::TcpStream::connect(&addr).unwrap();
    write!(
        conn,
        "GET /api/v1/workflows HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {}\r\nConnection: close\r\n\r\n",
        token.trim()
    )
    .unwrap();
    let mut response = String::new();
    conn.read_to_string(&mut response).unwrap();
    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&root);

    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let body = response.split("\r\n\r\n").nth(1).unwrap_or("");
    assert!(body.contains("\"linked\""), "{body}");
    assert_eq!(body.matches("\"name\"").count(), 1, "{body}");
}
