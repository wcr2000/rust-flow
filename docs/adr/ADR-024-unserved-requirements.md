# ADR-024 — Report ready tasks no live worker serves

Status: accepted (RF-113 unserved requirements)
Date: 2026-12-22
Tickets: #25 (RF-113)
Builds on: `docs/adr/ADR-016-worker-registry.md`,
`docs/adr/ADR-020-versioned-task-bundles.md`,
`docs/adr/ADR-021-worker-registry-bundle-label.md`,
`specs/RF-113-worker-pool.md`

## Context

ADR-020 gave a pipeline an optional `bundle` label and ADR-021 recorded the
runner's label in the worker registry. The spec's failure table says a task
stays `ready` when no worker serves its pool or its bundle, but answering
*which* ready tasks are stuck, and on what, meant joining `GET
/api/v1/workers` with run and task state by hand. Issue #25 (the P1 pilot
track) asks the operator to see that directly; ADR-021 left the warning out
of scope as the next step.

## Decisions

1. **One matching rule in `rustflow-core`.** `worker_serves(worker, pool,
   bundle)` encodes the routing rules already stated in ADR-020: a worker
   with no pools serves every pool; a worker with a bundle label still
   serves pipelines that name no bundle; a pipeline that names a bundle
   runs only on a worker with that label. `unserved_requirements` takes the
   ready requirements (pool and optional bundle) and the live workers,
   drops the served ones, counts the rest per pool and bundle in a
   `BTreeMap` and returns them ordered by pool and then bundle, with no
   bundle before any label. The CLI and the API both call this helper, so
   they cannot drift.

2. **Live means not stale at the time of the read.** Scheduler
   `unserved_requirements(store, now)` reads `store.workers()`, keeps the
   rows whose `is_stale(now)` is false, walks the ready tasks of open runs,
   looks each task up in its run's pipeline snapshot by `base_task_id` so a
   mapped copy (`task[0]`) needs what its base task needs, and takes the
   bundle the snapshot names. A run whose snapshot does not load is skipped
   (`tick` reports it). No new table, column or query: the answer is
   computed from the registry and the run tables the store already has.

3. **API.** `GET /api/v1/workers/unserved` accepts any valid token (viewer
   included), is GET only and takes no query parameters. It answers
   `{"unserved":[{"pool":"big","bundle":null,"ready_tasks":1}]}` with
   `bundle` a string or `null` and `ready_tasks` the count of ready tasks
   waiting on that pool and bundle, in the order of decision 1.

4. **CLI.** `rustflow workers` prints one `warning:` line per unserved
   requirement after the worker lines, or after `no workers registered` when
   the registry is empty:

   ```
   warning: 1 ready task needs pool big, no live worker serves it
   warning: 2 ready tasks need pool default bundle v1, no live worker serves it
   ```

   The exit code stays 0: the warning describes waiting work, not a failed
   command.

5. **Out of scope.** Pruning stale rows, any change to claim selection or
   routing, a per-run or per-task list (only counts per pool and bundle),
   and how long a requirement has been unserved.

## Consequences

- An operator can see from the API or `rustflow workers` that a task is
  waiting for a worker that is not up, instead of guessing from an empty
  registry or a stuck run.
- The answer is a read of the moment, like the registry itself. `rustflow
  run` executes in place and never registers, so tasks it is running can
  appear as unserved while no standing worker exists; the warning is a
  hint, not a verdict.
- Existing output is unchanged when every ready requirement is served:
  `GET /api/v1/workers/unserved` returns `{"unserved":[]}` and `rustflow
  workers` prints no warning lines.
- No schema change and no new dependency; the matching rule is a pure
  function with unit tests in `rustflow-core`, and the store read is tested
  in `rustflow-scheduler`.
