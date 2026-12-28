//! An independently sealed two-row input and its map, with or without a failed parent.
use crate::numbers;
pub use crate::numbers::{MAP, SOURCE};
use tl_catalog::{NodePlanState, Reason, ResolvedNode, ResolvedTable};
use tl_core::Map;
use tl_graph::{ComputeShape, DesiredGraph, LineageId, NodeId};
use tl_work::ChunkVersion;

pub const INPUT: &str = "ba747f24b7640b704aa681856cfb7aa91819a5055fb64581612dfd75485334a3";
pub const OUTPUT: &str = "8e393fab5c92a26516367250a28db002220b9d41487d27ab11c0a8d2e9afe64f";

pub const ROWS: &str = "de4313e87342b810b2d8679967987cdb774be66ea2cd06fdf6b369dcb265cf7a";
/// The literal value column's digest (`TableRoot::literal`), pinned independently.
pub const COLUMN: &str = "55c23506925616c091cafafe0a7f1079f57b7170423d29dc91eab06112739f7a";
/// The literal's namespace-free shape (`TableRoot::literal`), pinned independently.
pub const SHAPE: &str = "8ed95b7510aef51c069f5f4723a602bdd700cf502e9876f9a237ac0fdc1259df";
const ARGUMENTS: &str = "63aa9121ffb6ab1f95e61b3eca6683ec7940fea8b82ad492b0a463fede2c25c1";

pub fn graph() -> DesiredGraph {
    let mut graph = DesiredGraph::default();
    assert_eq!(graph.insert(numbers::input()).unwrap().0, INPUT);
    assert_eq!(graph.insert(numbers::compute(ComputeShape::Map1To1)).unwrap().0, OUTPUT);
    let literal = tl_catalog::TableRoot::literal(&graph.nodes[&LineageId(INPUT.into())]).unwrap();
    assert_eq!(literal.columns, [COLUMN], "literal column digest moved");
    assert_eq!(literal.shape, SHAPE, "literal shape digest moved");
    graph
}

pub fn chunk() -> ChunkVersion {
    ChunkVersion { hash: INPUT.into(), rows: 2, ..Default::default() }
}

pub fn nodes(partial: bool) -> Map<NodeId, ResolvedNode> {
    let graph = graph();
    let input = chunk();
    let table = ResolvedTable {
        ready: None,
        root: Some(tl_catalog::TableRoot {
            shape: SHAPE.into(),
            content: ROWS.into(),
            row_ids: None,
            domain: ROWS.into(),
            rows: input.rows,
            blocks: 1,
            columns: vec![COLUMN.into()],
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
