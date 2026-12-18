# ADR-006 — HTTP API, authentication and binding

Status: accepted for P0 (RF-007)

## Context

P0 is one binary for a trusted operator on a private host (PRD scope). The
PRD asks for a CLI (`validate`, `serve`, `run`, `status`, `cancel`, `logs`),
a versioned API with typed errors, loopback binding by default and
authenticated mutations. The architecture document lists Axum and Clap for
the API and CLI crates as a proposal and keeps the decision open for this
ADR. The rest of RustFlow is synchronous threads over SQLite (ADR-002) and
direct process execution (ADR-004); there is no async runtime.

## Decision

- **Own small HTTP/1.1 server on `std::net`.** One thread per connection,
  at most 64 at once (more get 503), one request per connection
  (`Connection: close`), head capped at 16 KiB, body at 1 MiB, 10 s read
  timeout, no chunked requests. The API has a dozen endpoints and no
  streaming, so this is a few hundred lines that are fully covered by tests,
  instead of an async runtime and HTTP stack that the rest of the program
  does not use.
- **Own argument parser.** Six commands with a handful of options each; a
  table-driven parser keeps exit codes and messages under test.
- **Own minimal JSON writer.** Responses only; no endpoint reads a JSON body,
  so there is no JSON parser to harden.
- **Bearer token on every endpoint except liveness and readiness.** Reads
  are protected too, because logs and run state can hold sensitive data.
  The token is at least 32 printable ASCII characters, taken from a file, an
  environment variable, or generated from `/dev/urandom` into a `0600` file
  in the state directory. It is compared in constant time for a given
  length. The server never prints it. Auth is checked before routing, so
  unauthenticated clients learn nothing about which paths exist.
- **Fail closed.** No token, or a weak one, means the server does not start.
  There is no flag to disable authentication.
- **Loopback by default.** The default bind is `127.0.0.1:8080`. A
  non-loopback address needs `--allow-remote`, because P0 has no TLS: the
  token would travel in clear text. Host names are not accepted, so the
  check is on the address that is actually bound.
- **CLI reads the store directly** for `status`, `cancel` and `logs`. It
  works without a running server and needs no token; the state directory
  (created `0700`) is the access boundary, as for the database itself.
- **Typed errors.** A fixed set of error codes mapped one-to-one to HTTP
  statuses, a human message, and a request ID that is echoed if the client
  sent a safe one. Internal errors do not expose database messages.
- **Strict path and query characters.** Segments and values are limited to
  `[A-Za-z0-9._:-]`, which covers run IDs, pipeline names, task IDs and
  idempotency keys. No percent-decoding means no decoding ambiguity.
- **Versioning.** Everything lives under `/api/v1`. A breaking change gets
  `/api/v2`; additive fields do not.

## Alternatives considered

- **Axum + Tokio, Clap.** Mature and well known, permissive licenses. Rejected
  for P0 because they add an async runtime and a large dependency tree for a
  small synchronous API, which costs build time, binary size and supply-chain
  review, while the PRD's goal is a lighter control plane. Revisit when the
  API needs streaming, HTTP/2, TLS termination in-process or many concurrent
  clients (Phase 3/4).
- **tiny_http or similar small servers.** Smaller than Axum, but still a
  dependency whose limits (header size, timeouts) would need the same tests.
- **No auth on loopback.** Rejected: any local user or a browser page making
  requests to localhost could cancel runs. The PRD asks for authenticated
  mutation.
- **Unix domain socket instead of TCP.** Stronger local access control, but
  harder to reach from a browser for the RF-008 dashboard. Possible later.

## Consequences

- HTTP features beyond the subset are refused, not half-supported: keep-alive,
  chunked bodies, `Expect: 100-continue` (the body is just read), HTTP/2.
- Thread-per-connection with a cap of 64 is enough for an operator and a
  dashboard; it is not built for public traffic, which P0 does not allow.
- Rotating the token means replacing the file or variable and restarting.
- Remote use is possible only by explicit choice and should sit behind a TLS
  proxy; the README says so.

## Evidence

Tests listed in `specs/RF-007-cli-and-api.md` (acceptance table).
