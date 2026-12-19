# Deploying RustFlow for a trial

Two ways to run RustFlow next to an existing Airflow during a trial. Both use
the same `rustflow` binary and the same pipeline files. Neither touches
Airflow: RustFlow keeps its own store and runs its own copies of the
pipelines you rewrite.

| | Single host (`single-host/`) | Kubernetes (`kubernetes/`) |
|---|---|---|
| Store | SQLite under the state directory, or PostgreSQL | PostgreSQL (required for more than one pod) |
| Scheduler | one `rustflow serve` | 2 `serve` replicas; one leads, the other stands by (RF-130) |
| Workers | `serve` itself, or one `rustflow worker` | `rustflow worker` Deployment, 2 replicas × 8 slots |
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

Files in `kubernetes/`, applied with kustomize into a namespace that already
exists (the kit uses `rustflow`; it does not create or delete namespaces):

- `secret.example.yaml`: **not applied**. Shows the secret `rustflow` with
  `database-url` and `api-token`. Create the real one from your secret store.
- `upgrade/`: a separate kustomization with a Job that runs
  `rustflow db upgrade`. Apply it on its own before the first start and
  before each new version.
- `serve.yaml`: Deployment (2 replicas, `--no-execute`), Service and
  PodDisruptionBudget. Readiness is `/api/v1/health/ready`, liveness is
  `/api/v1/health/live`; neither needs the token.
- `worker.yaml`: Deployment (2 replicas, 8 slots each, pool `default`,
  300 s drain) and PodDisruptionBudget. Size replicas × `--parallel` to how
  many tasks you want running at once.
- `ingress.yaml`: TLS ingress for the API and dashboard.
- `networkpolicy.yaml`: only the ingress controller and Prometheus reach
  `serve` on port 8080, and nothing connects to the workers. It limits
  incoming traffic only; add egress rules if your cluster needs them (to
  PostgreSQL, DNS and whatever your tasks call). Adjust the namespace labels.
- `container-tasks-rbac.yaml`: optional, not in `kustomization.yaml`. A
  ServiceAccount and Role for workers that start `runtime: container` tasks
  as pods (`--container-backend kubernetes --kube-namespace rustflow`).
- `pipelines/`: three example pipelines in generic shapes, loaded into the
  ConfigMap `rustflow-pipelines`. Replace them with the pipelines you
  rewrite, and list each file under `configMapGenerator` in
  `kustomization.yaml`.

Every value you have to change is marked `CHANGE`. First start:

```sh
kubectl -n rustflow create secret generic rustflow \
  --from-literal=database-url='postgres://rustflow:...@db.example.internal:5432/rustflow?sslmode=disable' \
  --from-literal=api-token="$(openssl rand -hex 32)"
kubectl apply -k deploy/kubernetes/upgrade
kubectl -n rustflow wait --for=condition=complete --timeout=10m job/rustflow-db-upgrade
kubectl apply -k deploy/kubernetes
```

The PostgreSQL client does not speak TLS yet (RF-101). Reach the database
over a private network path, or through a local TLS proxy next to the pods.

## Metrics and logs

- `GET /metrics` on `serve` (same bearer token as the API) serves Prometheus
  text format; see `specs/RF-131-metrics-and-logs.md` for every series. The
  process series cover the `serve` process scraped. Workers have no HTTP
  port, so take their CPU and memory from the cluster's container metrics.
- `RUSTFLOW_LOG_FORMAT=json` makes `serve` and `worker` write one JSON object
  per line, on standard output and standard error, ready for your log
  collector.

## Upgrading and rolling back

1. Take a database backup.
2. Set the new image tag in both `kustomization.yaml` files.
3. Run the upgrade:

   ```sh
   kubectl -n rustflow delete job rustflow-db-upgrade --ignore-not-found
   kubectl apply -k deploy/kubernetes/upgrade
   kubectl -n rustflow wait --for=condition=complete --timeout=10m job/rustflow-db-upgrade
   ```

4. If it completed, `kubectl apply -k deploy/kubernetes` rolls out `serve`
   and `worker`. Workers finish running tasks for up to 300 s before they
   stop.

Every process also upgrades the schema when it opens the store; running the
Job first means a failed migration is seen before any pod is replaced. An
older binary refuses a store whose schema is newer than it knows
(`rustflow db status` shows the version), so to roll back past a schema
change, restore the backup from step 1.

On a single host, `rustflow-serve.service` runs `rustflow db upgrade` before
it starts, so replacing the binary and restarting the units is the upgrade.
