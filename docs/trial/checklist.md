# What to ask for at work before the trial

RustFlow cannot provide these itself. Each one is something a platform,
database, security or pipeline team usually owns. Tick them off before the
first deploy.

## Cluster

- [ ] A namespace for RustFlow (the kit uses `rustflow`; it does not create
      one), with permission to create and delete Deployments, Services,
      Jobs, ConfigMaps, Secrets, PodDisruptionBudgets, NetworkPolicies and
      Ingresses in it.
- [ ] Room for the kit's requests: 2 `serve` pods and 2 `worker` pods. The
      worker size depends on what your tasks run; start from the values in
      `deploy/kubernetes/worker.yaml`.
- [ ] If tasks use `runtime: container` with the Kubernetes backend: approval
      for the Role in `deploy/kubernetes/container-tasks-rbac.yaml` (create,
      read and delete pods and read pod logs, in the namespace only).
- [ ] The cluster's NetworkPolicy rules: where the ingress controller and
      Prometheus run, and whether egress must be allowed explicitly.

## Image

- [ ] A registry you can push to and the cluster can pull from.
- [ ] A way to build the image (CI job or approved build host).
- [ ] The programs your rewritten tasks call, in the worker image or in their
      own images, and who maintains them.

## Database

- [ ] A PostgreSQL database and a user that owns it. The project tests on
      PostgreSQL 17; older versions are untested. RustFlow creates its own
      tables.
- [ ] Password authentication by SCRAM-SHA-256 (or MD5). Plain-text password
      authentication over TCP is refused.
- [ ] A private network path from the cluster to the database. RustFlow's
      client does not use TLS yet, so if the database must be reached over
      TLS, plan a TLS proxy (for example a sidecar) next to the pods.
- [ ] Backups of that database during the trial, and who restores them.

## Access and secrets

- [ ] Where secrets live (Kubernetes Secret, external secret store) and who
      creates the `rustflow` secret with `database-url` and `api-token`.
- [ ] A DNS name for the dashboard and API.
- [ ] A TLS certificate for that name, and the ingress class to use. TLS ends
      at the ingress (ADR-008).
- [ ] Who may see the dashboard and API. Access is one shared bearer token in
      this version; put the ingress behind your SSO proxy if more is needed.
- [ ] Credentials for the trial targets, separate from Airflow's, read-only on
      sources where possible.

## Operations

- [ ] Prometheus scraping `/metrics` on `serve` with the bearer token,
      container CPU and memory metrics for all RustFlow pods, and a place
      for a dashboard.
- [ ] Log collection from pod standard output and standard error
      (`RUSTFLOW_LOG_FORMAT=json`).
- [ ] Time sync on the nodes (NTP). Schedules and the scheduler lease use
      wall-clock and monotonic time.
- [ ] Who is called if a trial pipeline fails, and that it does not page the
      Airflow on-call.

## Pipelines

- [ ] Three to five pipelines picked with their owners (see
      `side-by-side.md`, section 1).
- [ ] For each: the trial target it writes to, how to compare outputs, and
      the owner who signs off on the result.
- [ ] Agreement on the criteria that end the trial (section 5).
