//! An independently sealed two-row input and its map, with or without a failed parent.
use crate::numbers;
pub use crate::numbers::{MAP, SOURCE};
use tl_core::Map;
use tl_graph::{ComputeShape, DesiredGraph, LineageId, NodeId};
use tl_plan::{NodePlanState, Reason, ResolvedNode, ResolvedTable};

pub const INPUT: &str = "ba747f24b7640b704aa681856cfb7aa91819a5055fb64581612dfd75485334a3";
pub const OUTPUT: &str = "8e393fab5c92a26516367250a28db002220b9d41487d27ab11c0a8d2e9afe64f";

pub const ROWS: &str = "9bde153fd6513dba3d5e956d8a4d3e50d702cca511348f2155a93d3fad0aa856";
/// The literal value column's digest.
pub const COLUMN: &str = "05802e4e8a46ced88d836c40cdf6c7d8aa30c4a0c2bcdce28501c757f486d7d2";
/// The literal's namespace-free shape.
pub const SHAPE: &str = "8ed95b7510aef51c069f5f4723a602bdd700cf502e9876f9a237ac0fdc1259df";
const ARGUMENTS: &str = "318a91e27171ba22c6d6638909507ff53e4396764fb61b1279aa7efed9b902a8";

pub fn graph() -> DesiredGraph {
    let mut graph = DesiredGraph::default();
    assert_eq!(graph.insert(numbers::input()).unwrap().0, INPUT);
    assert_eq!(graph.insert(numbers::compute(ComputeShape::Map1To1)).unwrap().0, OUTPUT);
    graph
}

pub fn nodes(partial: bool) -> Map<NodeId, ResolvedNode> {
    let graph = graph();
    let table = ResolvedTable {
        ready: None,
        root: Some(tl_types::TableHandle {
            shape: SHAPE.into(),
            content: ROWS.into(),
            row_ids: None,
            domain: ROWS.into(),
            rows: 2,
            blocks: 1,
            columns: vec![COLUMN.into()],
        }),
        schema: graph.nodes[&LineageId(INPUT.into())].outputs[""].clone(),
    };
    let mut nodes = Map::new();
    for (id, op, dependencies) in [(INPUT, SOURCE, ROWS), (OUTPUT, MAP, ARGUMENTS)] {
        let mut node = ResolvedNode {
            canonical_op_hash: op.into(),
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
