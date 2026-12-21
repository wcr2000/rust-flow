# ADR-019 — Kubernetes Secret references for container tasks

Status: accepted (RF-120)
Date: 2026-12-22
Tickets: #32 (RF-120)
Builds on: `specs/RF-120-container-tasks.md`,
`docs/adr/ADR-012-secrets-and-variables.md`

## Context

RF-120 sends a container task's environment values to Kubernetes by writing
them into the pod spec, which reaches `kubectl` on standard input. Anyone
who can read pods in the namespace can then read those values, and the
worker itself must hold them before it builds the pod. The spec said so
plainly and left the fix to a later reference: "or keep secrets in
Kubernetes and have the task read them (RF-116 will add references)".

RF-116 added `{secret: "provider:name#field"}`, resolved by the worker at
task start. That covers docker and podman, but on Kubernetes it still
writes the resolved value into the pod spec as plain text. Kubernetes can
inject a Secret key into a container's environment itself, through
`valueFrom.secretKeyRef`: the worker names the Secret and the key, the
kubelet reads the value, and the value never passes through RustFlow.

The smallest change that gets that property is one new `env` reference form
that is accepted only where Kubernetes can honour it, and one private option
on the container runner that puts the reference into the pod spec.

## Decisions

1. **A fourth `env` reference form, `{k8s_secret: "name#key"}`.** The schema
   decodes it into `EnvValue::K8sSecret(K8sSecretRef { name, key })`.
   - `name`: 1–253 characters of `a-z`, `0-9`, `-` or `.`, starting and
     ending with a letter or digit (a Kubernetes DNS subdomain, so a
     one-character name such as `a` is valid).
   - `key`: 1–253 characters of `A-Z`, `a-z`, `0-9`, `_`, `-` or `.`
     (a Kubernetes Secret data key).
   - The value is one string holding both parts; a missing `#`, an empty
     part, a second `#`, an upper-case or leading-`-` name, a space in the
     key and either part over its limit are `InvalidValue` diagnostics at
     `tasks.<id>.env.<VAR>.k8s_secret`. A non-string is a type diagnostic.
   - A reference mapping holds exactly one of `from_env`, `secret`,
     `variable`, `k8s_secret`; combining two is a diagnostic, as before.
     Placeholders are not substituted inside the reference.
   - The schema checks the grammar only. Whether a Secret or key exists is
     the kubelet's business at pod start, not a pipeline error.
   - Error text names the reference, never a value: the schema never sees
     one.

2. **The backend decides, before the task starts.**
   - A task that is not `runtime: container` fails at task start with
     `task variable <VAR> refers to a Kubernetes Secret, which only
     \`runtime: container\` tasks on the Kubernetes backend can use; the
     task was not started`.
   - A container task whose runner's backend is not `kubernetes` fails when
     the container process is assembled, with `task variable <VAR> refers
     to Kubernetes Secret <name>#<key>, which the container backend
     \`<backend>\` cannot supply; the task was not started`. The store
     records it as a spawn failure, so the retry policy applies as for any
     other pre-start failure.
   - The container runner refuses `--secret-env` unless its backend is
     `kubernetes` and exits `125` (runner failure), as a second line of
     defence.
   - There is no fallback to a provider: a cluster without the Secret fails
     the pod, it never silently swaps in another value.

3. **The pod spec carries a reference, never a value.** The runner passes
   `--secret-env <VAR>=<name>#<key>` on the private
   `rustflow __container-run` command line (the reference is not a secret),
   and the container runner appends to the pod's `env`:
   `{"name": VAR, "valueFrom": {"secretKeyRef": {"name": NAME, "key": KEY}}}`.
   The variable is left out of the container process's own environment
   (nothing is forwarded under that name), out of `spec.env`, and out of
   the redaction list: there is no value in the worker to redact. The
   kubelet injects the value into the container.
   A missing Secret or key surfaces as a pod that cannot start
   (`CreateContainerConfigError`, exit `125` with the reason in the log),
   which RF-120 already handles.

4. **Nothing else changes for this reference.** It is not listed by any
   API or CLI (`rustflow variable list` does not show Secrets), not
   stored, not snapshotted, not exported. It does not make the worker need
   Kubernetes credentials beyond the `kubectl` credentials it already uses.

5. **Out of scope.** Mounting Secrets as volumes, `envFrom`, image pull
   secrets, per-task service accounts, `optional: true` references, Secret
   references for local engines (docker and podman have no equivalent here;
   use RF-116 `{secret: ...}` and accept that the value is in the container
   environment), reading Secrets through an API, and any change to the
   RF-116 providers.

## Consequences

- A Kubernetes container task can take a password without the worker, the
  pod spec on the wire, or `kubectl` output ever holding its value; only
  the kubelet and the container see it.
- The reference is Kubernetes-only: a pipeline that uses it fails on a
  docker or podman runner instead of degrading, and the message says which
  backend could not supply it. Moving such a pipeline between backends
  means switching to `{secret: ...}` for the non-Kubernetes ones.
- The pod must run in a namespace that already holds the Secret; RustFlow
  neither creates nor reads Secrets.
- Tests do not need a cluster: the fake `kubectl` fixture records the pod
  spec (`pod:` line). It skips `env` entries without a plain `value`, which
  is what a `secretKeyRef` entry looks like, and the CLI tests assert the
  reference in the pod spec, that the reference never appears as a value
  elsewhere in the log, and the two failure messages.
