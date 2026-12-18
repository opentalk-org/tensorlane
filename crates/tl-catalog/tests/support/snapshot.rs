//! An independently sealed two-row input and its map, with or without a failed parent.
use crate::numbers;
pub use crate::numbers::{MAP, SOURCE};
use tl_catalog::{NodePlanState, Reason, ResolvedNode, ResolvedTable};
use tl_core::Map;
use tl_graph::{ComputeShape, DesiredGraph, LineageId, NodeId};
use tl_work::ChunkVersion;

pub const INPUT: &str = "ba747f24b7640b704aa681856cfb7aa91819a5055fb64581612dfd75485334a3";
pub const OUTPUT: &str = "dd616dedefa1adf199bc765e5a4c26814d1e66421b51a4e628958709baa6d3d6";

pub const ROWS: &str = "de4313e87342b810b2d8679967987cdb774be66ea2cd06fdf6b369dcb265cf7a";
const ARGUMENTS: &str = "4fb67f3fc9329d24592579eff14e16689b91948ef03b4724e21e362ecb410e16";

pub fn graph() -> DesiredGraph {
    let mut graph = DesiredGraph::default();
    assert_eq!(graph.insert(numbers::input()).unwrap().0, INPUT);
    assert_eq!(graph.insert(numbers::compute(ComputeShape::Map1To1)).unwrap().0, OUTPUT);
    graph
}

pub fn chunk() -> ChunkVersion {
    ChunkVersion { hash: INPUT.into(), rows: 2, ..Default::default() }
}

pub fn nodes(partial: bool) -> Map<NodeId, ResolvedNode> {
    let graph = graph();
    let input = chunk();
    let table = ResolvedTable {
        root: Some(tl_catalog::TableRoot {
            content: ROWS.into(),
            domain: ROWS.into(),
            rows: input.rows,
            blocks: 1,
            columns: vec![],
        }),
        schema: graph.nodes[&LineageId(INPUT.into())].outputs[""].clone(),
    };
    let mut nodes = Map::new();
    for (id, op, dependencies) in [(INPUT, SOURCE, ROWS), (OUTPUT, MAP, ARGUMENTS)] {
        let mut node = ResolvedNode {
            canonical_op_hash: op.into(),
            lineage_hash: id.into(),
            snapshot_hash: dependencies.into(),
            tables: Map::from([(String::new(), table.clone())]),
            state: NodePlanState::Cached,
            ..Default::default()
        };
        if partial && id == OUTPUT {
            node.state = NodePlanState::Partial(vec![Reason::PriorFailures]);
        } else {
            node.execution = Some(format!("stored-{id}"));
            if id == OUTPUT {
                node.tables.get_mut("").unwrap().root.as_mut().unwrap().content = "result".into();
            }
        }
        nodes.insert(LineageId(id.into()), node);
    }
    nodes
}
