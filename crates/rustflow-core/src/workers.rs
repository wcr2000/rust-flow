//! Which ready tasks no live worker can run (RF-113, ADR-024).
//!
//! A task stays `ready` while no worker serves both its pool and its bundle
//! (ADR-020). These helpers match the requirements of ready tasks against
//! the workers a caller reports as live; the CLI and the API share them so
//! both report the same groups in the same order.

use std::collections::BTreeMap;

/// A live worker's serving scope: the pools it serves (empty for every
/// pool) and the bundle label it was started with, if any.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LiveWorker<'a> {
    /// Pools the worker serves; empty means every pool.
    pub pools: &'a [String],
    /// Bundle label the worker serves; `None` when it has none.
    pub bundle: Option<&'a str>,
}

/// Ready tasks that wait on one pool and bundle, and no live worker serves
/// both.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnservedRequirement {
    /// The pool the tasks need.
    pub pool: String,
    /// The bundle label their pipeline names, or `None`.
    pub bundle: Option<String>,
    /// How many ready tasks wait on it.
    pub ready_tasks: usize,
}

/// Whether `worker` serves a task that needs `pool` and a pipeline `bundle`.
///
/// A worker with no pools serves every pool. A worker with a bundle label
/// still serves pipelines that name no bundle; a pipeline that names one
/// runs only on a worker with that label (ADR-020).
pub fn worker_serves(worker: &LiveWorker<'_>, pool: &str, bundle: Option<&str>) -> bool {
    let pool_ok = worker.pools.is_empty() || worker.pools.iter().any(|p| p == pool);
    let bundle_ok = bundle.is_none_or(|b| worker.bundle == Some(b));
    pool_ok && bundle_ok
}

/// The requirements in `ready` (one entry per ready task: its pool and its
/// pipeline's bundle) that no worker in `workers` serves, counted per pool
/// and bundle and ordered by pool, then bundle with no bundle first.
pub fn unserved_requirements<'a, I>(
    ready: I,
    workers: &[LiveWorker<'_>],
) -> Vec<UnservedRequirement>
where
    I: IntoIterator<Item = (&'a str, Option<&'a str>)>,
{
    let mut counts: BTreeMap<(&str, Option<&str>), usize> = BTreeMap::new();
    for (pool, bundle) in ready {
        if workers.iter().any(|w| worker_serves(w, pool, bundle)) {
            continue;
        }
        *counts.entry((pool, bundle)).or_insert(0) += 1;
    }
    counts
        .into_iter()
        .map(|((pool, bundle), ready_tasks)| UnservedRequirement {
            pool: pool.to_owned(),
            bundle: bundle.map(str::to_owned),
            ready_tasks,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn worker_scope<'a>(pools: &'a [String], bundle: Option<&'a str>) -> LiveWorker<'a> {
        LiveWorker { pools, bundle }
    }

    #[test]
    fn a_worker_with_no_pools_serves_every_pool_and_a_label_serves_unlabelled_pipelines() {
        let none: Vec<String> = Vec::new();
        let any = worker_scope(&none, None);
        assert!(worker_serves(&any, "default", None));
        assert!(worker_serves(&any, "big", None));
        assert!(!worker_serves(&any, "big", Some("v1")));

        let big = vec!["big".to_owned()];
        let labelled = worker_scope(&big, Some("v1"));
        assert!(worker_serves(&labelled, "big", Some("v1")));
        assert!(worker_serves(&labelled, "big", None));
        assert!(!worker_serves(&labelled, "default", Some("v1")));
        assert!(!worker_serves(&labelled, "big", Some("v2")));

        let both = vec!["big".to_owned(), "small".to_owned()];
        let several = worker_scope(&both, None);
        assert!(worker_serves(&several, "small", None));
        assert!(!worker_serves(&several, "default", None));
    }

    #[test]
    fn served_requirements_are_left_out_and_the_rest_are_counted_and_ordered() {
        let big = vec!["big".to_owned()];
        let workers = [worker_scope(&big, Some("v1"))];
        let ready = [
            ("big", Some("v1")),
            ("default", None),
            ("default", None),
            ("big", Some("v2")),
            ("big", Some("v1")),
        ];
        let unserved = unserved_requirements(ready, &workers);
        assert_eq!(
            unserved,
            vec![
                UnservedRequirement {
                    pool: "big".to_owned(),
                    bundle: Some("v2".to_owned()),
                    ready_tasks: 1,
                },
                UnservedRequirement {
                    pool: "default".to_owned(),
                    bundle: None,
                    ready_tasks: 2,
                },
            ]
        );
    }

    #[test]
    fn no_workers_leaves_every_requirement_unserved_and_orders_no_bundle_first() {
        let ready = [
            ("big", Some("v1")),
            ("big", None),
            ("alpha", Some("v1")),
            ("alpha", None),
            ("alpha", None),
        ];
        let unserved = unserved_requirements(ready, &[]);
        let keys: Vec<(&str, Option<&str>, usize)> = unserved
            .iter()
            .map(|u| (u.pool.as_str(), u.bundle.as_deref(), u.ready_tasks))
            .collect();
        assert_eq!(
            keys,
            vec![
                ("alpha", None, 2),
                ("alpha", Some("v1"), 1),
                ("big", None, 1),
                ("big", Some("v1"), 1),
            ]
        );
    }

    #[test]
    fn every_requirement_served_is_an_empty_list() {
        let none: Vec<String> = Vec::new();
        let workers = [worker_scope(&none, None)];
        assert!(unserved_requirements([("default", None), ("big", None)], &workers).is_empty());
        assert!(unserved_requirements([], &workers).is_empty());
    }
}
