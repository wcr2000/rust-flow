# Governance

## Roles

- **Founder / Lead Maintainer:** Watchara Noisriphan (@wcr2000). Owns the
  roadmap, authorizes scope, approves merges and releases, and handles legal
  escalation.
- **Maintainers:** review and merge changes in their areas. Added by the lead
  maintainer after sustained, high-quality contributions.
- **Contributors:** anyone who opens issues, reviews or submits changes.

One person may hold several roles, but an author never approves their own
change, and an AI agent may propose but not certify its own work.

## Decisions

Day-to-day decisions happen in issues and pull requests by lazy consensus.
Architecture changes are recorded as ADRs in `docs/adr/`. When documents or
people disagree, the related work pauses and the lead maintainer decides.

## Releases

Only a human maintainer tags or publishes releases, following
[docs/sop/MASTER_SOP.md](docs/sop/MASTER_SOP.md) (S11). Releases carry release
notes, known limitations, LICENSE/NOTICE checks and an SBOM.

## Licensing

Original contributions are licensed under Apache-2.0 with DCO sign-off. Core
features stay free; no feature is held back for a paid edition.
