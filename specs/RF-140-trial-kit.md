# RF-140 — Side-by-side trial kit

Status: implemented
Upstream reference: none. Behavior comes from RustFlow's own requirements
(pilot trial); no Airflow code was consulted.
Builds on: RF-101 (PostgreSQL store), RF-113 (workers), RF-130 (scheduler
failover), RF-131 (metrics and logs), RF-132 (schema upgrades), ADR-008 (TLS
at the edge).

## Why

A pilot runs RustFlow next to an existing Airflow on a few rewritten
pipelines. The team running it needs deployment files they can review and
apply, a guide for running and comparing the two systems, and a list of what
to ask for from the teams that own the cluster, database and pipelines.

## What is in the kit

- `deploy/container/Dockerfile`: builds `rustflow` with the toolchain pinned
  in `rust-toolchain.toml` and the dependencies locked in `Cargo.lock`, into
  a non-root Debian image with `tini` as PID 1.
- `deploy/kubernetes/`: kustomize base for an existing namespace with
  `serve` (2 replicas, `--no-execute`, leader election from RF-130), `worker`
  (2 replicas), PodDisruptionBudgets, ingress with TLS, NetworkPolicies, an
  example secret that is never applied, optional RBAC for container tasks,
  and three example pipelines in generic shapes (a chain on a clock, a mapped
  fan-out, a dataset-triggered pipeline). The schema upgrade Job is a
  separate kustomization in `upgrade/`, applied first, because a Job's pod
  template cannot change in place.
- `deploy/single-host/`: systemd units for `serve` and `worker`, an
  environment file example and a reverse-proxy TLS example.
- `deploy/README.md`: how to build, apply, upgrade and roll back.
- `docs/trial/side-by-side.md`, `checklist.md`, `rewriting-airflow-dags.md`.

The kit contains no data from any real deployment: the example pipelines,
sizes and host names are placeholders, marked `CHANGE` where they must be
replaced.

## Acceptance

`crates/rustflow-cli/tests/rf140_trial_kit.rs` checks, on every CI run:

1. the example pipelines pass `rustflow validate`;
2. every file `kustomization.yaml` lists exists, and the secret example is
   not among them;
3. the command lines in the `serve`, `worker` and upgrade manifests and in
   the systemd units parse as `rustflow` invocations;
4. the Dockerfile's build stage names the Rust version in
   `rust-toolchain.toml`, builds with `--locked`, and runs as a non-root
   user (text checks on the Dockerfile, not a build);
5. both kustomizations set the same image tag;
6. `serve` loads pipeline files that are symbolic links laid out as a
   mounted ConfigMap.

`serve` used to skip symbolic links in `--pipelines`, which would have left
a ConfigMap-mounted directory looking empty; it now follows links to files
(this PR).

Not checked in CI: applying the manifests to a cluster (no cluster in CI)
and building the image (no container engine in CI). The YAML was checked
with a YAML parser and the example pipelines were run with `rustflow run`
when the kit was written.

## Known limitations

- The PostgreSQL client has no TLS (RF-101); reach the database over a
  private path or a TLS proxy.
- API access is one shared bearer token (ADR-006).
- Task programs must be in the worker image, or in their own images with
  `runtime: container`.
