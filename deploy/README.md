# Deploying RustFlow for a trial

Two ways to run RustFlow next to an existing Airflow during a trial. Both use
the same `rustflow` binary and the same pipeline files. Neither touches
Airflow: RustFlow keeps its own store and runs its own copies of the
pipelines you rewrite.

| | Single host (`single-host/`) | Kubernetes (`kubernetes/`) |
|---|---|---|
| Store | SQLite under the state directory, or PostgreSQL | PostgreSQL (required for more than one pod) |
| Scheduler | one `rustflow serve` | 2 `serve` replicas; one leads, the other stands by (RF-130) |
| Workers | `serve` itself, or one `rustflow worker` | `rustflow worker` Deployment, 2 replicas × 16 slots |
| TLS | reverse proxy on the host (ADR-008) | your ingress controller (ADR-008) |
| Good for | a first look, a handful of pipelines | the real side-by-side trial |

What to ask for at work before you start is in
[`docs/trial/checklist.md`](../docs/trial/checklist.md). How to run and
compare the trial is in
[`docs/trial/side-by-side.md`](../docs/trial/side-by-side.md).

## The image

`container/Dockerfile` builds the binary from this repository with the
toolchain pinned in `rust-toolchain.toml` and puts it in a small Debian
image that runs as a non-root user (uid 10001):

```sh
docker build -f deploy/container/Dockerfile -t registry.example.internal/rustflow:0.1.0 .
docker push registry.example.internal/rustflow:0.1.0
```

Pipelines run their `command` as processes inside the worker container, so
the worker image must also contain the programs your tasks call. Either
build your own image `FROM` this one and add them, or keep heavy steps in
their own images with `runtime: container` (RF-120).

## Single host

Files in `single-host/`:

- `rustflow-serve.service`: systemd unit for the scheduler, API and dashboard.
  It upgrades the store schema before it starts (`rustflow db upgrade`).
- `rustflow-worker.service`: optional separate worker, for when `serve` runs
  with `--no-execute`.
- `rustflow.env.example`: the environment file the units read
  (`RUSTFLOW_DATABASE_URL`, `RUSTFLOW_API_TOKEN`, `RUSTFLOW_LOG_FORMAT`).
- `Caddyfile.example`: TLS in front of RustFlow, which listens on
  `127.0.0.1:8080` only.

Steps are in the comment at the top of `rustflow-serve.service`.

## Kubernetes

Files in `kubernetes/`, applied with kustomize:

- `namespace.yaml`: namespace `rustflow`.
- `secret.example.yaml`: **not applied**. Shows the secret `rustflow` with
  `database-url` and `api-token`. Create the real one from your secret store.
- `db-upgrade-job.yaml`: a Job that runs `rustflow db upgrade`. Run it before
  each new version, and before the first start.
- `serve.yaml`: Deployment (2 replicas, `--no-execute`), Service and
  PodDisruptionBudget. Readiness is `/api/v1/health/ready`, liveness is
  `/api/v1/health/live`.
- `worker.yaml`: Deployment (2 replicas, 16 slots each, pool `default`,
  300 s drain) and PodDisruptionBudget.
- `ingress.yaml`: TLS ingress for the API and dashboard.
- `networkpolicy.yaml`: only the ingress controller and Prometheus reach
  `serve` on port 8080, and nothing connects to the workers. It limits
  incoming traffic only; add egress rules if your cluster needs them (to
  PostgreSQL, DNS and whatever your tasks call). Adjust the namespace labels.
- `container-tasks-rbac.yaml`: optional, not in `kustomization.yaml`. A
  ServiceAccount and Role for workers that start `runtime: container` tasks
  as pods (`--container-backend kubernetes`).
- `pipelines/`: three example pipelines in generic shapes, loaded into the
  ConfigMap `rustflow-pipelines`. Replace them with the pipelines you rewrite.

Every value you have to change is marked `CHANGE`. To apply:

```sh
kubectl create namespace rustflow
kubectl -n rustflow create secret generic rustflow \
  --from-literal=database-url='postgres://rustflow:...@db.example.internal:5432/rustflow?sslmode=disable' \
  --from-literal=api-token="$(openssl rand -hex 32)"
kubectl apply -k deploy/kubernetes
kubectl -n rustflow wait --for=condition=complete job/rustflow-db-upgrade
```

The PostgreSQL client does not speak TLS yet (RF-101). Reach the database
over a private network path, or through a local TLS proxy next to the pods.

## Metrics and logs

- `GET /metrics` (same bearer token as the API) serves Prometheus text
  format; see `specs/RF-131-metrics-and-logs.md` for every series.
- `RUSTFLOW_LOG_FORMAT=json` makes `serve` and `worker` write one JSON object
  per line on standard error, ready for your log collector.

## Upgrading and rolling back

1. Run the upgrade Job (or `rustflow db upgrade`) with the new image.
2. Roll out `serve`, then `worker`.

Every process also upgrades the schema when it opens the store; the Job
makes a failed migration stop the rollout before any pod restarts. An older
binary refuses a store whose schema is newer than it knows
(`rustflow db status` shows the version), so to roll back past a schema
change, restore the database backup taken before step 1.
