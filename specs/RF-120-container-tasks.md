# RF-120 — Container and Kubernetes pod tasks

Status: implemented — including `{k8s_secret: ...}` references for
Kubernetes pods (ADR-019)
Upstream reference: none. Behavior comes from RustFlow's own requirements
(issue #32); no Airflow code was consulted.
Builds on: RF-004 (executor: timeout, cancel, output capture), RF-005
(leases), RF-111 (outputs), RF-113 (workers and pools).

## Why

Most tasks run as processes on standing workers (RF-113). A few need their
own image, a large memory limit, a particular node, or stronger isolation.
Those run as containers on a local engine or as pods on Kubernetes.

## Pipeline fields

| Key | Where | Type | Default | Meaning |
|---|---|---|---|---|
| `runtime` | task | `process` or `container` | `process` | how the task runs |
| `image` | task | image reference | required for `container` | image to run |
| `resources.cpu` | task | `"2"`, `"0.5"`, `"500m"` (10m to 1000 cores) | none | CPU limit (also the Kubernetes request) |
| `resources.memory` | task | `"512Mi"`, `"4Gi"`, `"1G"` (6Mi to 16Ti) | none | memory limit (also the Kubernetes request) |
| `node_selector` | task | mapping of label keys to values | none | Kubernetes node selector |
| `labels` | task | mapping of label keys to values | none | labels on the container or pod |
| `annotations` | task | mapping of keys to strings | none | Kubernetes pod annotations |

`image`, `resources`, `node_selector`, `labels` and `annotations` are only
accepted with `runtime: container`. Keys starting with `rustflow.` are
RustFlow's own and refused. `command` is the container's full
command: it replaces the image's entrypoint. `env`, placeholders (RF-111),
`timeout_seconds`, retries, `pool` and everything else work as for any task.
Placeholders are substituted in `command` and literal `env` values only, as
for any task: `${...}` in `image`, `resources`, `node_selector`, `labels` or
`annotations` stays literal text.

```yaml
tasks:
  train:
    runtime: container
    image: registry.example.com/train:2.3
    resources: { cpu: "4", memory: 16Gi }
    node_selector: { node.kubernetes.io/instance-type: m6i.4xlarge }
    annotations: { karpenter.sh/do-not-disrupt: "true" }
    pool: heavy
    timeout_seconds: 7200
    command: [train, --date, "${params.date}"]
```

## Backends

A runner (`serve`, `worker` or `run`) is given a backend:

```
rustflow worker --pool heavy --container-backend kubernetes --kube-namespace etl
rustflow serve --pipelines dags --container-backend docker
rustflow run p.yaml --container-backend podman --container-cli /usr/bin/podman
```

| Option | Values |
|---|---|
| `--container-backend` | `docker`, `podman`, `kubernetes` |
| `--container-cli` | path of the engine's tool; `docker`, `podman` or `kubectl` by default (found on `PATH`) |
| `--kube-namespace` | Kubernetes namespace, `default` by default (Kubernetes only) |

A runner without a backend fails a container task at once with a message
saying so. `serve --no-execute` takes no container options.

RustFlow drives each engine through its own command-line tool, with the
worker's credentials for it (for example the service account of the worker's
pod, or `KUBECONFIG`). Only these variables of the worker's environment reach
the tool: `PATH`, `HOME`, `USER`, `XDG_RUNTIME_DIR`, `DOCKER_HOST`,
`DOCKER_CONFIG`, `DOCKER_CONTEXT`, `DOCKER_CERT_PATH`, `DOCKER_TLS_VERIFY`,
`CONTAINER_HOST`, `CONTAINERS_CONF`, `KUBECONFIG`,
`KUBERNETES_SERVICE_HOST`, `KUBERNETES_SERVICE_PORT` (in-cluster
credentials), and `HTTPS_PROXY`, `HTTP_PROXY`, `NO_PROXY` in either case.
The task's own variables never reach the tool. kubectl calls other than the
log stream use `--request-timeout=20s`.

Local engines must run on the worker's host: the output directory is
mounted from the worker's file system, so with a remote `DOCKER_HOST` (or a
worker in a container using the host's socket) outputs are lost.

## Lifecycle

The runner starts a container runner process (the hidden
`rustflow __container-run`) in place of the task's command. It:

1. removes any container or pod left by an earlier attempt of the same task
   instance (found by the label `rustflow.task-key` / `rustflow.dev/task-key`,
   a hash of run and task ID), and on Kubernetes waits up to 60 s for it to
   be gone, so two attempts do not run at once;
2. creates the container (`docker run` / `podman run`, named
   `rf-<attempt>-<key>`) or the pod (`kubectl create -f -`, restart policy
   `Never`, container `task`);
3. streams its output to the attempt's log (RF-007 capture, redaction and
   size limits apply);
4. waits for it to end and exits with its exit code, which the runner
   records as for any process (retry policy, `allow_failure`, …);
5. hands back its output (below) and removes the container or pod.

A pod that cannot start (`ErrImagePull`, `ImagePullBackOff`,
`InvalidImageName`, `CreateContainerConfigError`, `CreateContainerError`, or
a failed pod with no container status, such as an eviction) fails the
attempt with exit code 125 and the reason in its log, and so does a pod
deleted while it runs or one that cannot be read for a minute. Runner
failures (the pod cannot be created) also exit with 125; a missing engine
tool exits with 127.

### Cancel, timeout and stop

The runner stops a container task as any process: SIGTERM, then SIGKILL
after the grace period (RF-004). The container runner catches SIGTERM and
removes the container (`rm -f`, with `--time 0` for podman) or deletes the
pod (5 s grace) before it exits with 143. If the container runner itself is killed, the container or
pod is removed by the next attempt of the task (step 1); until then it may
keep running.

Reattaching to a running container after the runner restarts is not done:
a lost attempt follows RF-005 (retry if `idempotent`, else `needs_review`),
and a retry first removes the old container.

## Environment and secrets

Only the task's own `env` and the `RUSTFLOW_*` variables (RF-111, RF-117) go
into the container; the worker's `PATH`, `HOME` and the like do not.

- Local engines get them through `--env-file`, a file only the worker's
  user can read, removed when the container ends; values never appear in a
  process listing or in the tool's own environment. A value with a line
  break cannot be passed this way and fails the attempt.
- On Kubernetes, values are written into the pod spec, sent to `kubectl` on
  standard input. Anyone who can read pods in the namespace can read them;
  use a namespace only RustFlow and its operators can read, or refer to a
  Kubernetes Secret with `{k8s_secret: "name#key"}` (below).

### Kubernetes Secret references (ADR-019)

`env` accepts a fourth reference form, `{k8s_secret: "secret-name#key"}`
(ADR-019): the pod spec names the Secret and the key under
`valueFrom.secretKeyRef`, and the kubelet injects the value. The value never
passes through the worker, the pod spec or `kubectl`.

- `secret-name`: 1–253 characters of `a-z`, `0-9`, `-`, `.`, starting and
  ending with a letter or digit. `key`: 1–253 characters of `A-Z`, `a-z`,
  `0-9`, `_`, `-`, `.`. A malformed reference is a schema diagnostic at
  `tasks.<id>.env.<VAR>.k8s_secret`; whether the Secret and key exist is
  decided by the cluster at pod start.
- Only a `runtime: container` task on the `kubernetes` backend can use it.
  On a process task the attempt fails before start with `task variable
  <VAR> refers to a Kubernetes Secret, which only \`runtime: container\`
  tasks on the Kubernetes backend can use; the task was not started`. On a
  container task whose backend is `docker` or `podman` it fails with `task
  variable <VAR> refers to Kubernetes Secret <name>#<key>, which the
  container backend \`<backend>\` cannot supply; the task was not started`
  and the engine is never called. The container runner itself refuses the
  reference on any other backend with exit code 125.
- The reference reaches the container runner as `--secret-env
  VAR=name#key` (a reference, not a value): the variable is not forwarded
  as a plain value and is not added to the attempt's redaction list.
- A missing Secret or key fails the pod (`CreateContainerConfigError`,
  exit code 125, reason in the log). The Secret must already exist in the
  runner's namespace; RustFlow neither creates nor reads it.

## Output (RF-111)

- Local engines: a directory next to the attempt's output file is mounted
  at `/rustflow-output` (writable by any user ID, inside the runner's
  private directory, with the SELinux `z` option), `RUSTFLOW_OUTPUT_FILE` is
  `/rustflow-output/output.json` inside the container, and the file is
  copied back when the container ends (a regular file only, at most one
  byte over the 64 KiB output limit so an oversized output is still
  reported as such).
- Kubernetes: `RUSTFLOW_OUTPUT_FILE` is `/dev/termination-log`, and the
  container's termination message becomes the output. Kubernetes keeps at
  most 4096 bytes of it, so outputs on Kubernetes are limited to 4 KiB; a
  longer one is cut and then fails JSON parsing.

## Tests

- `crates/rustflow-dag/tests/rf120_schema.rs`
- `crates/rustflow-cli/tests/rf120_cli.rs`

## Not in this change

- Kubernetes Jobs, init containers, volumes, service accounts per task,
  image pull secrets, GPU resources and tolerations.
- Separate requests and limits.
- A cap on how many pods a worker creates beyond its `--parallel` slots.
- Talking to the engines' APIs directly instead of through their tools.
