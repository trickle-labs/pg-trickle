//! Consistency group scaling across fan-in width and pipeline depth.

use criterion::{BenchmarkId, Criterion, black_box};
use pg_trickle::dag::{NodeId, StDag};

fn graph(shape: &str, size: i64) -> StDag {
    let mut dag = StDag::new();
    let source = NodeId::BaseTable(1);
    for id in 1..=size {
        let node = NodeId::StreamTable(id);
        match shape {
            "chain" => dag.add_edge(
                if id == 1 {
                    source
                } else {
                    NodeId::StreamTable(id - 1)
                },
                node,
            ),
            "flat" => dag.add_edge(source, node),
            "wide" | "overlap" => {
                dag.add_edge(source, node);
                dag.add_edge(node, NodeId::StreamTable(size + 1));
                if shape == "overlap" {
                    dag.add_edge(node, NodeId::StreamTable(size + 2));
                }
            }
            _ => unreachable!(),
        }
    }
    dag.topological_order().expect("benchmark graph is acyclic");
    dag
}

pub fn consistency_groups(c: &mut Criterion) {
    let mut group = c.benchmark_group("consistency_groups");
    for shape in ["chain", "flat", "wide", "overlap"] {
        for size in [32, 64, 128, 256] {
            let dag = graph(shape, size);
            group.bench_with_input(BenchmarkId::new(shape, size), &dag, |b, dag| {
                b.iter(|| black_box(dag.compute_consistency_groups()));
            });
        }
    }
    group.finish();
}
