//! Independent assignments for the two branches of a single input.
#[path = "../../../tl-graph/tests/support/numbers.rs"]
pub mod numbers;

use tl_core::Set;
use tl_graph::{ComputeShape, OpNode};
use tl_work::{ChunkVersion, StageWork, UnitKey, ValueMode, ValuePolicy, WorkKind, WorkVolume};

pub fn task(shape: ComputeShape) -> (OpNode, StageWork, Set<UnitKey>) {
    let op = numbers::compute(shape);
    let (work, unit) = match shape {
        ComputeShape::Expand1ToN => {
            let hash = op.inputs["row"].node.0.clone();
            let chunk = ChunkVersion { hash: hash.clone(), rows: 2, ..Default::default() };
            (WorkKind::Chunked(vec![chunk]), UnitKey::Chunk(hash))
        }
        ComputeShape::Reduce => (WorkKind::Bucketed, UnitKey::Global),
        _ => panic!("unexpected branch"),
    };
    // A pure row expansion reuses equal values automatically (docs/storage.md).
    let auto = ValuePolicy { probe: ValueMode::Auto, fill: ValueMode::Auto };
    let reuse = matches!(shape, ComputeShape::Expand1ToN).then_some(auto);
    let stage = StageWork {
        value_policy: reuse,
        answers: Vec::new(),
        provenance: Default::default(),
        sql_partitions: false,
        node_id: op.id.clone(),
        lineage_hash: op.id.0.clone(),
        canonical_op_hash: op.op_hash.clone(),
        work,
        volume: WorkVolume::Exact { chunks: 1, rows_upper_bound: 2 },
        mask: Default::default(),
        row_filter: Default::default(),
        checkpoints: Default::default(),
    };
    (op, stage, Set::from([unit]))
}
