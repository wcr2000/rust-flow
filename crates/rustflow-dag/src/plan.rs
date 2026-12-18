//! RF-002: DAG validation and deterministic topological planning.

use std::collections::BTreeMap;

use crate::diagnostic::{Diagnostic, DiagnosticKind as K, Diagnostics};
use crate::schema::{PipelineSpec, TaskId};

/// A validated, deterministic execution plan for a pipeline.
///
/// Tasks are grouped into stages: stage 0 holds tasks without dependencies,
/// and each other task sits one stage after its deepest dependency. Tasks in
/// the same stage never depend on each other.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionPlan {
    /// Task IDs sorted ascending; indexes below refer to this list.
    ids: Vec<TaskId>,
    /// Dependencies of each task, sorted ascending by index.
    deps: Vec<Vec<usize>>,
    /// Dependents of each task, sorted ascending by index.
    dependents: Vec<Vec<usize>>,
    /// Stage of each task.
    stage_of: Vec<usize>,
    /// Tasks per stage, each sorted ascending by index.
    stages: Vec<Vec<usize>>,
}

/// Validate the dependency graph of `spec` and build its [`ExecutionPlan`].
///
/// Rejects self-dependencies, cycles and (defensively) dependencies on
/// unknown tasks. The result depends only on the tasks and edges, never on
/// the order the tasks were written in.
pub fn plan(spec: &PipelineSpec) -> Result<ExecutionPlan, Diagnostics> {
    let ids: Vec<TaskId> = spec.tasks.keys().cloned().collect();
    let pos: BTreeMap<&str, usize> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| (id.as_str(), i))
        .collect();

    let mut diags = Vec::new();
    let mut deps: Vec<Vec<usize>> = vec![Vec::new(); ids.len()];

    for (i, task) in spec.tasks.values().enumerate() {
        for (k, dep) in task.depends_on.iter().enumerate() {
            match pos.get(dep.as_str()) {
                Some(&j) if j == i => {
                    diags.push(Diagnostic::new(
                        K::SelfDependency,
                        format!("tasks.{}.depends_on", ids[i]),
                        format!("task `{}` depends on itself", ids[i]),
                    ));
                }
                Some(&j) => deps[i].push(j),
                None => diags.push(Diagnostic::new(
                    K::DanglingDependency,
                    format!("tasks.{}.depends_on[{k}]", ids[i]),
                    format!("depends on `{dep}`, which is not a task in this pipeline"),
                )),
            }
        }
        deps[i].sort_unstable();
        deps[i].dedup();
    }

    let mut dependents: Vec<Vec<usize>> = vec![Vec::new(); ids.len()];
    for (i, ds) in deps.iter().enumerate() {
        for &j in ds {
            dependents[j].push(i);
        }
    }
    // Pushed in ascending `i`, so each list is already sorted.

    // Kahn's algorithm, one level at a time. Self-loops are excluded from the
    // in-degree so they are reported once, as self-dependencies, not as cycles.
    let mut remaining: Vec<usize> = deps.iter().map(Vec::len).collect();
    let mut stage_of = vec![usize::MAX; ids.len()];
    let mut stages: Vec<Vec<usize>> = Vec::new();
    let mut current: Vec<usize> = (0..ids.len()).filter(|&i| remaining[i] == 0).collect();
    let mut placed = 0;
    while !current.is_empty() {
        let level = stages.len();
        let mut next = Vec::new();
        for &i in &current {
            stage_of[i] = level;
            for &d in &dependents[i] {
                remaining[d] -= 1;
                if remaining[d] == 0 {
                    next.push(d);
                }
            }
        }
        placed += current.len();
        next.sort_unstable();
        stages.push(current);
        current = next;
    }

    if placed < ids.len() {
        let cycle = find_cycle(&deps, &stage_of);
        let first = cycle[0];
        let text: Vec<&str> = cycle
            .iter()
            .chain(std::iter::once(&first))
            .map(|&i| ids[i].as_str())
            .collect();
        diags.push(Diagnostic::new(
            K::Cycle,
            format!("tasks.{}.depends_on", ids[first]),
            format!(
                "dependency cycle: {} ({} task(s) cannot be scheduled)",
                text.join(" -> "),
                ids.len() - placed
            ),
        ));
    }

    if !diags.is_empty() {
        return Err(Diagnostics::from_vec(diags));
    }

    Ok(ExecutionPlan {
        ids,
        deps,
        dependents,
        stage_of,
        stages,
    })
}

/// Find one cycle among tasks Kahn's algorithm could not place.
///
/// Every unplaced task has at least one unplaced dependency, so walking
/// "depends on" edges from any unplaced task must reach a cycle. The walk
/// starts at the smallest unplaced index and always follows the smallest
/// unplaced dependency, so the result is deterministic. The cycle is
/// returned in run order (dependency first), rotated to start at its
/// smallest index.
fn find_cycle(deps: &[Vec<usize>], stage_of: &[usize]) -> Vec<usize> {
    let unplaced = |i: usize| stage_of[i] == usize::MAX;
    let Some(start) = (0..deps.len()).find(|&i| unplaced(i)) else {
        return Vec::new();
    };
    let mut seen_at: BTreeMap<usize, usize> = BTreeMap::new();
    let mut walk = Vec::new();
    let mut node = start;
    loop {
        if let Some(&at) = seen_at.get(&node) {
            // walk[at..] is a cycle in "depends on" direction; reverse it to get
            // run order, then rotate to start at the smallest index.
            let mut cycle: Vec<usize> = walk[at..].to_vec();
            cycle.reverse();
            let min_pos = cycle
                .iter()
                .enumerate()
                .min_by_key(|&(_, &v)| v)
                .map_or(0, |(p, _)| p);
            cycle.rotate_left(min_pos);
            return cycle;
        }
        seen_at.insert(node, walk.len());
        walk.push(node);
        match deps[node].iter().copied().find(|&d| unplaced(d)) {
            Some(next) => node = next,
            None => return walk, // unreachable for a valid unplaced set
        }
    }
}

impl ExecutionPlan {
    /// Number of tasks.
    pub fn len(&self) -> usize {
        self.ids.len()
    }

    /// Whether the plan has no tasks.
    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    /// All tasks in deterministic topological order: stages in order, each
    /// stage sorted by task ID.
    pub fn order(&self) -> Vec<&TaskId> {
        self.stages
            .iter()
            .flatten()
            .map(|&i| &self.ids[i])
            .collect()
    }

    /// Tasks grouped by stage. Tasks in one stage are independent of each
    /// other and may run concurrently.
    pub fn stages(&self) -> Vec<Vec<&TaskId>> {
        self.stages
            .iter()
            .map(|s| s.iter().map(|&i| &self.ids[i]).collect())
            .collect()
    }

    /// Stage of a task, or `None` if the task is unknown.
    pub fn stage_of(&self, id: &str) -> Option<usize> {
        self.index(id).map(|i| self.stage_of[i])
    }

    /// Direct dependencies of a task, sorted by ID.
    pub fn dependencies(&self, id: &str) -> Option<Vec<&TaskId>> {
        self.index(id)
            .map(|i| self.deps[i].iter().map(|&j| &self.ids[j]).collect())
    }

    /// Direct dependents of a task, sorted by ID.
    pub fn dependents(&self, id: &str) -> Option<Vec<&TaskId>> {
        self.index(id)
            .map(|i| self.dependents[i].iter().map(|&j| &self.ids[j]).collect())
    }

    /// Tasks eligible to run under the all-success rule: not yet succeeded,
    /// and every dependency has succeeded. Returned in topological order.
    ///
    /// The caller is responsible for excluding tasks that are already
    /// running or otherwise claimed.
    pub fn ready<F>(&self, is_succeeded: F) -> Vec<&TaskId>
    where
        F: Fn(&TaskId) -> bool,
    {
        self.stages
            .iter()
            .flatten()
            .copied()
            .filter(|&i| {
                !is_succeeded(&self.ids[i])
                    && self.deps[i].iter().all(|&j| is_succeeded(&self.ids[j]))
            })
            .map(|i| &self.ids[i])
            .collect()
    }

    fn index(&self, id: &str) -> Option<usize> {
        self.ids.binary_search_by(|t| t.as_str().cmp(id)).ok()
    }
}
