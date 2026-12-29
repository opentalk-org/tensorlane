//! Independent assignments for the two branches of a single input.
#[path = "../../../../base/tl-graph/tests/support/numbers.rs"]
pub mod numbers;

use tl_graph::{ComputeShape, OpNode};
use tl_types::{StageWork, ValueMode, ValuePolicy, WorkKind, WorkVolume};

pub fn task(shape: ComputeShape) -> (OpNode, StageWork) {
    let op = numbers::compute(shape);
    let work = match shape {
        ComputeShape::Expand1ToN => WorkKind::Chunk { key: op.inputs["row"].node.0.clone(), rows: 2 },
        ComputeShape::Reduce => WorkKind::Bucketed,
        _ => panic!("unexpected branch"),
    };
    // A pure row expansion reuses equal values automatically (docs/storage.md).
    let auto = ValuePolicy { probe: ValueMode::Auto, fill: ValueMode::Auto };
    let reuse = matches!(shape, ComputeShape::Expand1ToN).then_some(auto);
    let stage = StageWork {
        value_policy: reuse,
        answers: Vec::new(),
        sql_partitions: false,
        node_id: op.id.clone(),
        canonical_op_hash: op.op_hash.clone(),
        work,
        volume: WorkVolume::Exact { chunks: 1, rows_upper_bound: 2 },
        mask: Default::default(),
        row_filter: Default::default(),
    };
    (op, stage)
}
