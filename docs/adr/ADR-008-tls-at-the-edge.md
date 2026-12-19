# ADR-008 — TLS at the edge for the pilot

Status: accepted for the pilot; revisit before a wider rollout
Context: pilot hardening (TLS and authentication on the API and
dashboard), RF-101 (PostgreSQL store).

## Context

RustFlow serves its API and dashboard over plain HTTP (RF-007) and talks
to PostgreSQL without TLS (RF-101). Authentication is already in place:
every API call and `/metrics` needs the bearer token (ADR-006); `serve`
binds to loopback unless `--allow-remote` is given. What is missing is
encryption on the wire.

The two ways to add it:

1. **Native TLS in the binary**, with `rustls`. That means new third-party
   dependencies (`rustls`, a crypto provider such as `ring` or `aws-lc-rs`
   with C or assembly code, certificate parsing), a license and
   supply-chain review for each, and certificate loading and reloading in
   RustFlow.
2. **TLS at the edge**: the deployment terminates TLS in front of
   RustFlow, as is usual on Kubernetes (an Ingress or Gateway with a
   certificate from cert-manager or the company's CA), or in a sidecar or
   reverse proxy on a plain host. RustFlow listens on the pod's or host's
   private interface only.

## Decision

For the pilot, TLS is terminated at the edge.

- API and dashboard: an Ingress/Gateway (Kubernetes) or a reverse proxy
  (single host) holds the certificate and forwards to RustFlow on the
  private network. The trial kit (`deploy/`, RF-140) includes both: an
  Ingress with TLS and a Caddy example for a single host.
- PostgreSQL: the database is reached over a private network. Where the
  company requires encryption to the database, a local TLS proxy next to
  RustFlow (for example PgBouncer or stunnel with `sslmode=verify-full`
  towards the server) is the interim; RustFlow connects to it over
  loopback. The address refuses `sslmode=require` and stronger, so nobody
  believes a connection is encrypted when it is not.
- The token stays required everywhere, so a misconfigured proxy never
  exposes the API without authentication.

## Consequences

- No new dependencies; the binary stays free of C crypto code.
- The pilot's "what you must provide" checklist names a certificate and an
  ingress (or proxy) for the API, and a private network path (or TLS
  proxy) to PostgreSQL.
- Traffic between the proxy and RustFlow is unencrypted inside the pod,
  host or cluster network. Acceptable for a pilot on a private network;
  not for untrusted networks.
- Revisit: native TLS with `rustls` behind a cargo feature, after a
  dependency review, if the company's policy requires encryption up to the
  process or if RustFlow must run without an ingress.
