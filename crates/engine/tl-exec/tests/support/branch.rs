//! Independent tasks for the two branches of a single input.
#[path = "job.rs"]
mod job;
#[path = "../../../../base/tl-graph/tests/support/numbers.rs"]
pub mod numbers;

pub use job::Job;
use tl_exec::{AssignedUnit, UnitRef};
use tl_graph::ComputeShape;
use tl_types::{ValueMode, ValuePolicy, WorkKind};

pub fn chunk(key: &str, rows: u64) -> AssignedUnit {
    AssignedUnit { unit: UnitRef::Chunk(key.into()), rows: Some(rows) }
}

pub fn branch(shape: ComputeShape) -> Job {
    let op = numbers::compute(shape);
    match shape {
        ComputeShape::Expand1ToN => {
            let key = op.inputs["row"].node.0.clone();
            let units = vec![chunk(&key, 2)];
            let mut job = Job::new(op, WorkKind::Chunk { key, rows: 2 }, units);
            // A pure row expansion reuses equal values automatically.
            job.stage.value_policy = Some(ValuePolicy { probe: ValueMode::Auto, fill: ValueMode::Auto });
            job
        }
        ComputeShape::Reduce => {
            let units = vec![AssignedUnit { unit: UnitRef::Global, rows: Some(2) }];
            Job::new(op, WorkKind::Bucketed, units)
        }
        _ => panic!("unexpected branch"),
    }
}
