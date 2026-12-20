# Security Policy

## Supported versions

| Version | Security fixes |
|---|---|
| 0.1.x (pilot) | on `main`, and in a new 0.1.x release when needed |
| older development builds | no |

0.1.0 is a pilot release: it has not run in production yet.

## Reporting a vulnerability

Please do **not** open a public issue for security problems.

Use GitHub's private vulnerability reporting on this repository
("Security" tab, "Report a vulnerability"). If that is unavailable, contact
the maintainer @wcr2000 on GitHub and ask for a private channel.

Include affected commit or version, reproduction steps, impact and any
suggested fix. We aim to acknowledge reports promptly, keep them confidential,
fix and test before disclosure, and credit reporters who wish to be named.

## Scope notes

The P0 design targets a trusted operator on a private host: loopback binding
by default and authenticated mutations. Remote or multi-tenant use is out of
scope until the controls in the architecture threat model are implemented and
verified.
