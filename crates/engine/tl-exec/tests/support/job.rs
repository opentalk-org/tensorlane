//! One owned task: an operation, its stage and its concrete units.
use tl_exec::{AssignedUnit, BucketKey, CheckpointRef, Task};
use tl_graph::OpNode;
use tl_types::{StageWork, WorkKind, WorkVolume};

pub struct Job {
    pub op: OpNode,
    pub stage: StageWork,
    pub units: Vec<AssignedUnit>,
    pub checkpoints: tl_core::Map<BucketKey, CheckpointRef>,
}

impl Job {
    pub fn new(op: OpNode, work: WorkKind, units: Vec<AssignedUnit>) -> Self {
        let rows = units.iter().filter_map(|assigned| assigned.rows).sum();
        let stage = StageWork {
            node_id: op.id.clone(),
            canonical_op_hash: op.op_hash.clone(),
            work,
            volume: WorkVolume::Exact { chunks: units.len() as u64, rows_upper_bound: rows },
            mask: Default::default(),
            row_filter: Default::default(),
            value_policy: None,
            answers: Vec::new(),
            sql_partitions: false,
        };
        Self { op, stage, units, checkpoints: Default::default() }
    }

    pub fn task(&self) -> Task<'_> {
        Task {
            execution: "run",
            dependencies: "deps",
            attempt: 1,
            operation: &self.op,
            stage: &self.stage,
            units: &self.units,
            checkpoints: &self.checkpoints,
        }
    }
}
