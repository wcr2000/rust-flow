# ADR-020 — Versioned task bundles

Status: accepted (RF-113)
Date: 2026-12-22
Tickets: #25 (RF-113)
Builds on: `specs/RF-113-worker-pool.md`,
`docs/adr/ADR-016-worker-registry.md`

## Context

Standing workers run the task programs found in their deployment directory.
RF-113 left open how a pipeline says which deployment it was written for,
and how a run stays on one deployment while a new one is rolled out. Without
that answer a pipeline edit, or a deploy beside a running worker, can have
two workers run the same task from different program versions, and nothing
in the store says which version a run used.

Issue #25 asks for code delivery through "a configured, versioned bundle
directory (or image)" with "the run snapshot records the bundle hash so a
run never mixes versions".

## Decisions

1. **`bundle` is an optional pipeline-level label.** The schema decodes it
   into `PipelineSpec.bundle: Option<String>`. The label is 1 to 64
   characters of `[A-Za-z0-9._-]` (`is_bundle_label`, same grammar as a pool
   name but with `.` allowed for version strings such as `v1.2.3`). A blank
   value, a non-string or another character is a diagnostic at `bundle`. A
   task cannot name a bundle; the pipeline version is the unit that is
   deployed.

2. **A runner serves at most one label.** `rustflow worker --bundle L` and
   `rustflow serve --bundle L` start a runner whose task programs come from
   the deployment labelled `L`; `--bundle` takes the same label grammar, and
   `serve --no-execute` refuses it like `--pool`. Matching:
   - a pipeline with `bundle: L` is started only by a runner with
     `--bundle L`;
   - a pipeline without `bundle` is started by any runner, labelled or not,
     because it made no version promise;
   - a runner without `--bundle` starts only pipelines without `bundle`.
   A task must match both its pool and its bundle. A task whose bundle no
   runner serves stays `ready`, the same as a pool no worker serves.

3. **`rustflow run` ignores `bundle`.** A one-shot local run (`only_run`)
   runs the pipeline in place in the operator's checkout; no deployment
   directory is involved, so the filter would only block it.

4. **The run snapshot carries the label.** `bundle` is part of the pipeline
   text stored in the immutable `workflow_version` row a run points at.
   Editing the file creates a new version, so runs already created keep the
   label they were created with and are never offered to a runner of another
   bundle, whatever the file says later.

5. **A label, not a content hash.** The store records the label; it does not
   hash the deployment directory. Hashing would need a definition of
   contents (symlinks, permissions, platform differences) that is a separate
   problem, and it cannot help the worker that has to read the directory
   anyway. The operator must give each distinct program version a distinct
   label. What a label names is the operator's deployment contract.

## Consequences

- Rolling out a new program version: deploy it under a new label, start
  workers with `--bundle <new>`, change the pipeline's `bundle`, restart
  `serve` (pipeline files are read at start). Runs already created keep
  their old label; old workers with a long drain finish them (RF-113).
- A misspelled `bundle` in a pipeline, or a worker started without the
  label, leaves tasks `ready` with no warning yet; `rustflow status` shows
  them, as it does for a pool no worker serves.
- Pipelines without `bundle` and runners without `--bundle` behave as
  before.
- Not in this ADR, left for the next part: the worker registry does not
  record the bundle a runner serves, and `rustflow workers` does not print
  it, so an operator cannot yet see from the registry which labels are up.
