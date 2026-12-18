//! RF-002: DAG validation and deterministic planning.
//! See specs/RF-002-dag-planning.md.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::collections::BTreeSet;

use common::*;
use rustflow_dag::{DiagnosticKind as K, ExecutionPlan, PipelineSpec, Value, decode, plan};

fn spec(tasks: Vec<(&str, Value)>) -> PipelineSpec {
    decode(&pipeline(tasks)).expect("schema-valid pipeline")
}

fn ids(v: Vec<&rustflow_dag::TaskId>) -> Vec<&str> {
    v.into_iter().map(|t| t.as_str()).collect()
}

fn stages(p: &ExecutionPlan) -> Vec<Vec<&str>> {
    p.stages().into_iter().map(ids).collect()
}

#[test]
fn linear_chain_plans_in_dependency_order() {
    let p = plan(&decode(&daily_etl()).unwrap()).unwrap();
    assert_eq!(ids(p.order()), ["extract", "transform", "load"]);
    assert_eq!(stages(&p), [["extract"], ["transform"], ["load"]]);
    assert_eq!(p.len(), 3);
}

#[test]
fn self_loop_rejected() {
    let s = spec(vec![("a", task(&["true"], &["a"]))]);
    let d = plan(&s).unwrap_err();
    assert!(
        d.iter()
            .any(|x| x.kind == K::SelfDependency && x.path == "tasks.a.depends_on"),
        "{d}"
    );
}

#[test]
fn two_node_cycle_rejected_with_path() {
    let s = spec(vec![
        ("b", task(&["true"], &["a"])),
        ("a", task(&["true"], &["b"])),
        ("c", task(&["true"], &[])),
    ]);
    let d = plan(&s).unwrap_err();
    let c = d
        .iter()
        .find(|x| x.kind == K::Cycle)
        .expect("cycle diagnostic");
    assert!(c.message.contains("a -> b -> a"), "{}", c.message);
}

#[test]
fn longer_cycle_reported_from_smallest_id_in_run_order() {
    // x runs before y, y before z, z before x.
    let s = spec(vec![
        ("y", task(&["true"], &["x"])),
        ("z", task(&["true"], &["y"])),
        ("x", task(&["true"], &["z"])),
        ("after", task(&["true"], &["z"])),
    ]);
    let d = plan(&s).unwrap_err();
    let c = d
        .iter()
        .find(|x| x.kind == K::Cycle)
        .expect("cycle diagnostic");
    assert!(c.message.contains("x -> y -> z -> x"), "{}", c.message);
    assert_eq!(d.iter().filter(|x| x.kind == K::Cycle).count(), 1);
}

#[test]
fn self_loop_and_cycle_both_reported() {
    let s = spec(vec![
        ("s", task(&["true"], &["s"])),
        ("a", task(&["true"], &["b"])),
        ("b", task(&["true"], &["a"])),
    ]);
    let d = plan(&s).unwrap_err();
    assert!(d.iter().any(|x| x.kind == K::SelfDependency), "{d}");
    assert!(d.iter().any(|x| x.kind == K::Cycle), "{d}");
}

#[test]
fn independent_branches_share_a_stage() {
    //      a
    //    /   \
    //   b     c     e (independent)
    //    \   /
    //      d
    let s = spec(vec![
        ("d", task(&["true"], &["b", "c"])),
        ("c", task(&["true"], &["a"])),
        ("b", task(&["true"], &["a"])),
        ("a", task(&["true"], &[])),
        ("e", task(&["true"], &[])),
    ]);
    let p = plan(&s).unwrap();
    assert_eq!(stages(&p), vec![vec!["a", "e"], vec!["b", "c"], vec!["d"]]);
    assert_eq!(ids(p.order()), ["a", "e", "b", "c", "d"]);
    assert_eq!(p.stage_of("d"), Some(2));
    assert_eq!(p.stage_of("nope"), None);
    assert_eq!(ids(p.dependencies("d").unwrap()), ["b", "c"]);
    assert_eq!(ids(p.dependents("a").unwrap()), ["b", "c"]);
}

#[test]
fn stage_is_longest_path_depth() {
    // d depends on a (stage 0) and c (stage 2), so d is stage 3.
    let s = spec(vec![
        ("a", task(&["true"], &[])),
        ("b", task(&["true"], &["a"])),
        ("c", task(&["true"], &["b"])),
        ("d", task(&["true"], &["a", "c"])),
    ]);
    assert_eq!(plan(&s).unwrap().stage_of("d"), Some(3));
}

#[test]
fn downstream_waits_for_all_prerequisites() {
    let s = spec(vec![
        ("a", task(&["true"], &[])),
        ("b", task(&["true"], &["a"])),
        ("c", task(&["true"], &["a"])),
        ("d", task(&["true"], &["b", "c"])),
    ]);
    let p = plan(&s).unwrap();
    let ready = |done: &[&str]| {
        let done: BTreeSet<&str> = done.iter().copied().collect();
        ids(p.ready(|t| done.contains(t.as_str())))
    };
    assert_eq!(ready(&[]), ["a"]);
    assert_eq!(ready(&["a"]), ["b", "c"]);
    assert_eq!(ready(&["a", "b"]), ["c"]); // d still waits for c
    assert_eq!(ready(&["a", "b", "c"]), ["d"]);
    assert!(ready(&["a", "b", "c", "d"]).is_empty());
}

#[test]
fn plan_ignores_source_order() {
    let one = spec(vec![
        ("a", task(&["true"], &[])),
        ("b", task(&["true"], &["a"])),
        ("c", task(&["true"], &["a"])),
    ]);
    let two = spec(vec![
        ("c", task(&["true"], &["a"])),
        ("b", task(&["true"], &["a"])),
        ("a", task(&["true"], &[])),
    ]);
    assert_eq!(plan(&one).unwrap(), plan(&two).unwrap());
}

/// Small deterministic generator so the property tests need no extra crates.
struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Random acyclic pipeline: task i may only depend on tasks with a smaller index.
fn random_dag(rng: &mut Lcg, n: usize) -> Vec<(String, Vec<String>)> {
    (0..n)
        .map(|i| {
            let mut deps = BTreeSet::new();
            if i > 0 {
                for _ in 0..rng.below(4) {
                    deps.insert(format!("t{:03}", rng.below(i as u64)));
                }
            }
            (format!("t{i:03}"), deps.into_iter().collect())
        })
        .collect()
}

fn build(tasks: &[(String, Vec<String>)]) -> PipelineSpec {
    let entries = tasks
        .iter()
        .map(|(id, deps)| {
            let deps: Vec<&str> = deps.iter().map(String::as_str).collect();
            (id.as_str(), task(&["true"], &deps))
        })
        .collect();
    spec(entries)
}

#[test]
fn property_random_dags_plan_correctly() {
    let mut rng = Lcg(0x5eed_2026);
    for round in 0..200 {
        let n = 1 + rng.below(40) as usize;
        let tasks = random_dag(&mut rng, n);
        let p = plan(&build(&tasks)).unwrap_or_else(|d| panic!("round {round}: {d}"));

        // Every task appears exactly once in the order.
        let order = ids(p.order());
        assert_eq!(order.len(), n);
        assert_eq!(order.iter().collect::<BTreeSet<_>>().len(), n);

        // Every dependency is in a strictly earlier stage and earlier in order.
        let pos = |id: &str| order.iter().position(|x| *x == id).unwrap();
        for (id, deps) in &tasks {
            for dep in deps {
                assert!(p.stage_of(dep).unwrap() < p.stage_of(id).unwrap());
                assert!(pos(dep) < pos(id));
            }
        }

        // Same graph written in reverse order gives the same plan.
        let mut reversed = tasks.clone();
        reversed.reverse();
        assert_eq!(p, plan(&build(&reversed)).unwrap(), "round {round}");
    }
}

#[test]
fn property_adding_a_back_edge_is_rejected() {
    let mut rng = Lcg(0xc1c1e);
    for _ in 0..100 {
        let n = 2 + rng.below(30) as usize;
        let mut tasks = random_dag(&mut rng, n);
        // Make t000 depend on the last task: t000 reaches it only if a path exists,
        // so force a path by making the last task depend on t000 too.
        let last = n - 1;
        if !tasks[last].1.iter().any(|d| d == "t000") {
            tasks[last].1.push("t000".into());
        }
        tasks[0].1.push(format!("t{last:03}"));
        let d = plan(&build(&tasks)).unwrap_err();
        assert!(d.iter().any(|x| x.kind == K::Cycle), "{d}");
    }
}
