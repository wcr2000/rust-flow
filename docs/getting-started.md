# Getting started

This walks through building RustFlow, running a pipeline by hand, and
running pipelines on a schedule with the API and dashboard. It takes about
ten minutes on Linux or macOS.

## 1. Build

RustFlow is one binary. With the Rust toolchain installed (the version is
pinned in `rust-toolchain.toml`; `rustup` picks it up):

```sh
git clone https://github.com/wcr2000/rust-flow.git
cd rust-flow
cargo build --release --locked
cp target/release/rustflow ~/.local/bin/    # or anywhere on PATH
rustflow --version
```

## 2. Write a pipeline

A pipeline is a YAML file. Each task runs a command, given as a list of
words (never one shell string). This is a shorter version of
`examples/daily-etl.yaml`:

```yaml
version: 1
name: daily_etl
schedule: "0 2 * * *"
timezone: Asia/Bangkok
params:
  target: { type: string, default: staging, allowed: [staging, production] }
defaults:
  max_attempts: 3
  retry_delay_seconds: 60
tasks:
  extract:
    command: [sh, -c, 'echo extract']
  transform:
    depends_on: [extract]
    command: [sh, -c, 'echo transform']
  load:
    depends_on: [transform]
    command: [sh, -c, 'echo "load into ${params.target}"']
```

Check it:

```sh
rustflow validate examples/daily-etl.yaml
```

Every key is described in [pipeline-reference.md](pipeline-reference.md).
More examples are in [`examples/`](../examples/).

## 3. Run it once

```sh
rustflow run examples/daily-etl.yaml --param target=production
```

The run executes in the foreground and prints each task's state. State is
kept in the state directory: `--state-dir DIR`, else `$RUSTFLOW_HOME`, else
`./.rustflow`. Then:

```sh
rustflow status                 # recent runs
rustflow status RUN_ID          # one run and its tasks
rustflow logs RUN_ID            # what each task printed
```

## 4. Run pipelines on a schedule

Put pipeline files in one directory and start `serve`:

```sh
mkdir -p pipelines
cp examples/hello.yaml examples/daily-etl.yaml examples/dataset-*.yaml pipelines/
rustflow serve --pipelines pipelines
```

`serve` loads every `*.yaml` and `*.yml` file in the directory when it
starts (restart it to pick up changes), runs the schedules and dataset
triggers, runs ready tasks, and serves the HTTP API and the dashboard on
`127.0.0.1:8080`.

On first start it writes an API token to `STATE_DIR/api-token`. Open
`http://127.0.0.1:8080/ui/` and paste the token, or call the API:

```sh
TOKEN=$(cat .rustflow/api-token)
curl -sS -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8080/api/v1/workflows
curl -sS -X POST -H "Authorization: Bearer $TOKEN" \
  http://127.0.0.1:8080/api/v1/workflows/hello/runs
```

Stop `serve` with Ctrl-C (SIGINT) or SIGTERM.

## 5. Separate workers

For more task slots, or tasks on other hosts, run the scheduler without
tasks and start workers next to it:

```sh
rustflow serve --pipelines pipelines --no-execute
rustflow worker --parallel 8
```

Workers on the same host share the state directory. Workers on other hosts
need a shared PostgreSQL store: set `RUSTFLOW_DATABASE_URL` for every
`serve` and `worker`. See [operations.md](operations.md).

## Next

- [pipeline-reference.md](pipeline-reference.md): every pipeline key.
- [operations.md](operations.md): running RustFlow for real.
- [`deploy/`](../deploy/): Kubernetes and single-host files.
- [trial/side-by-side.md](trial/side-by-side.md): trying RustFlow next to
  Airflow.
