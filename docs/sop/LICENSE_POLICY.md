# License, IP & Provenance Policy
Version 1.0.0 | Status: proposed compliance policy, not legal advice

## Objective
RustFlow intends to license original contributions under Apache-2.0 and provide all core features freely. An upstream license grants rights to particular material, not blanket immunity from claims, rights to marks, or ownership of all contributions. This policy applies to source, tests, fixtures, docs, UI assets, AI-generated output, dependencies and binaries.

## License decision matrix
| Category | Default action |
|---|---|
| Apache-2.0, MIT, BSD-2-Clause, BSD-3-Clause, ISC | Allow only after verifying exact material and obligations |
| MPL, LGPL, EPL, other reciprocal, dual licenses | Review compatibility and selected terms before use |
| GPL, AGPL | Do not incorporate into Apache-2.0-only core under default policy; exceptions require reviewed boundary/terms and approval |
| Source-available, enterprise, proprietary, no/unknown license | Block copying/porting until authorization established |
| Public issue/PR/comment/snippet, generated text | Not presumed licensed; verify contributor intent and source rights |
| Separate tools/services | Review distribution, interfaces, dependencies and terms separately; separation is not automatic exemption |

## Apache-2.0 checklist
For distributed derivative material, retain applicable source notices, provide license copy, identify modified files, and carry required NOTICE attribution in a permitted readable location. Track translations/ports as derived when applicable, not automatically independent. Apache's patent grant is limited to covered claims by contributors and includes termination provisions; it is not universal patent clearance. Trademark rights are not granted broadly. Check source exceptions and dependency licenses at pinned SHA. Do not remove other applicable notices. Verify final source and binary/container distribution, not merely repo root.
Official sources consulted 2026-12-18:
- https://www.apache.org/licenses/LICENSE-2.0 (especially §§2–6)
- https://www.apache.org/foundation/marks/
- https://github.com/apache/airflow (repository lists Apache-2.0)
For actual import, retrieve LICENSE/NOTICE and relevant files at exact commit from https://github.com/apache/airflow; current repository-level license is not proof for every artifact. Consult qualified counsel for ambiguous rights, trademark/patent disputes or commercial distribution risk.

## Implementation routes
A. Independent behavior implementation: use public contracts and observed behavior, original implementation and design. Record sources and limits; don't falsely claim clean-room if engineer saw upstream code.
B. Specification-based: researcher produces factual contracts, edge cases and references, avoids copying implementation expression or restricted assets. Implementer receives spec; test reviewer compares behavior. This separation mitigates risk but is not a legal guarantee.
C. Licensed port: permitted source reviewed file-by-file, port directly if valuable, preserve notices and mark changes; record original and destination mapping.
D. Unknown: quarantine and no use pending review. Never ask AI to disguise copying or remove license headers.

## Import procedure
1. Resolve canonical upstream, exact release SHA, path, origin and contributor context. Verify source at that revision, including nested LICENSE/headers and third-party content.
2. Record SPDX expression and evidence URLs, selected license if dual, obligations and reviewers. If code from merged PR, verify incorporation and any exceptions; unmerged PR/issues require separate review. Prefer behavior description for issues.
3. Decide method A/B/C/D, record exposure and mapping. Handle generated code similarly: review for suspicious similarity, source hints and dependency additions; do not invent attribution.
4. Create or update legal/provenance/<feature-id>.yaml and third-party-notices file. Add required headers/modified file notices and applicable NOTICE. Do not use an upstream NOTICE wholesale if irrelevant; retain applicable entries.
5. CI: validate manifest structure; compare changed paths and dependencies; cargo-deny/license scan and manual review. Check source, Cargo.lock, JS/Python lockfiles, images, fonts/icons, bundled artifacts. ScanCode/SBOM aid discovery but cannot certify that AI code is original.
6. Maintainer signs off based on evidence, publishes LICENSE/NOTICE and third-party notices with source and distribution. Unresolved items block release.

## Required record
```yaml
id: RF-example
source:
  repo: https://github.com/apache/airflow
  sha: null
  release: null
  paths: []
  references: []
  license_evidence: []
  spdx: null
  copyright_notices: []
method: specification_based
source_exposure: unknown
derived_code: unknown
destination_paths: []
obligations:
  license_copy: pending
  change_notices: pending
  attribution: pending
  patent_trademark_review: pending
review:
  status: pending
  reviewer: null
  evidence: []
```
Illustrative only; actual SHA and evidence must be verified. Store records with immutable links and timestamps; CI cannot self-certify rights.

## Branding
RustFlow is a provisional independent project name. Check GitHub org, crates.io, domain and relevant trademark registries before public launch. Use own design/logo/UI; factual references to Apache Airflow only as necessary; never imply ASF affiliation or endorsement. Proposed README note: “RustFlow is an independent workflow orchestration project. It is not affiliated with or endorsed by the Apache Software Foundation. Relevant upstream material is attributed under its applicable license.”
## Contributions and incidents
Adopt reviewed contribution policy (e.g., DCO sign-off with contributor's authority), no blanket ownership claims. If questionable material enters repository, suspend release, preserve audit evidence privately, isolate affected code, consult appropriate reviewer, remove/replace or acquire permission, notify affected recipients if warranted. Do not erase evidence. Review licenses each release and dependency change.
