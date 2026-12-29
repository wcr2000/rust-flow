# RF-002 — DAG validation and deterministic planning

Status: implemented
Upstream reference: none. Behavior comes from the RustFlow PRD; Airflow code
was not consulted.

## Behavior

`rustflow_dag::plan(&PipelineSpec)` validates the dependency graph and returns
an `ExecutionPlan`, or diagnostics.

- **Self-loop:** a task listing itself in `depends_on` is rejected with
  `self-dependency`.
- **Cycle:** any other cycle is rejected with `cycle`; the message lists one
  cycle, starting from its smallest task ID, in run order
  (`a -> b -> c -> a`).
- **Dangling reference:** reported as `dangling-dependency` (defensive; `decode`
  already rejects these).
- **Stages:** stage 0 holds tasks with no dependencies; a task's stage is one
  more than the highest stage of its dependencies. Tasks in the same stage
  never depend on each other, so independent branches are eligible to run
  concurrently.
- **Order:** the topological order is the stages concatenated, each stage
  sorted by task ID. The result depends only on the set of tasks and edges,
  never on the order tasks were written in the file or on hash seeds.
- **Readiness:** `ready(is_succeeded)` returns tasks that have not succeeded
  and whose dependencies have **all** succeeded (all-success rule). A
  downstream task waits for every prerequisite.

## Tests

- `crates/rustflow-dag/tests/rf002_plan.rs`

## Acceptance (from the PRD)

- Deterministic topological plan.
- Cycles rejected, including self-loops.
- Independent branches eligible concurrently.
- Downstream waits for all prerequisites.

## Not in this ticket

Trigger rules other than all-success, failure propagation (`upstream_failed`,
RF-005), persistence of plans (RF-003).
