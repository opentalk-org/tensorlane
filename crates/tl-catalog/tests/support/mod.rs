//! Construct catalog seals independently of the planner. Tests with nontrivial
//! output cardinalities supply their own coverage records and roots.
use tl_catalog::{Completion, NodePlanState, ProbeResult, ProbeSpec, ResolvedNode, TableRoot};
use tl_core::Map;
use tl_graph::NodeId;
use tl_work::Coverage;

pub fn sealed(spec: &ProbeSpec, nodes: &Map<NodeId, ResolvedNode>, epoch: u64) -> ProbeResult {
    let mut result = ProbeResult { binding: spec.binding.clone(), epoch, ..Default::default() };
    let source = nodes.values().find_map(|node| node.tables.get("")?.root.as_ref());
    let rows = source.map_or(1, |r| r.rows);
    for (id, node) in nodes {
        if !spec.nodes.contains(id) || matches!(node.state, NodePlanState::Partial(_)) {
            continue;
        }
        let ports = node
            .tables
            .iter()
            .map(|(port, table)| {
                let root = table.root.clone().unwrap_or_else(|| TableRoot {
                    shape: Default::default(),
                    content: node.snapshot_hash.clone(),
                    row_ids: None,
                    domain: source.map_or_else(|| node.snapshot_hash.clone(), |r| r.domain.clone()),
                    columns: vec![],
                    rows,
                    blocks: 1,
                });
                (port.clone(), root)
            })
            .collect::<Map<_, _>>();
        let proof = Completion {
            execution: node.execution.clone().unwrap_or_else(|| format!("execution-{id}")),
            dependencies: node.snapshot_hash.clone(),
            generation: 1,
            checked_epoch: epoch,
            coverage: Coverage {
                root: format!("coverage-{id}"),
                order: "input".into(),
                scopes: rows,
                completed: rows,
                ready: None,
                routes: None,
            },
            available: ports.keys().cloned().collect(),
            overrides: node.overrides,
            ports,
        };
        result.certificates.insert(id.clone(), proof);
    }
    result
}
