#[path = "../../../tl-work/tests/support/branch.rs"]
pub mod branch;

use tl_graph::ComputeShape;
use tl_job::{Capacity, Execution, JobAssignment, JobId, JobInput, JobTask, Lease, WorkerId};
use tl_run::{ArtifactId, GitRevision, StoreId};

pub const REVISION: &str = "1234567890abcdef1234567890abcdef12345678";

pub fn assignment(shape: ComputeShape) -> JobAssignment {
    let (operation, stage, units) = branch::task(shape);
    let name = match shape {
        ComputeShape::Expand1ToN => "expand",
        ComputeShape::Reduce => "reduce",
        _ => panic!("unexpected assignment"),
    };
    let inputs = operation
        .inputs
        .keys()
        .map(|slot| (slot.clone(), JobInput::Stored(vec![ArtifactId("numbers".into())])))
        .collect();
    JobAssignment {
        lease: Lease {
            owner_term: 2,
            authorization: "user".into(),
            store: StoreId("demo".into()),
            run: "run-19".into(),
            job: JobId(name.into()),
            worker: WorkerId("node-a".into()),
            generation: 1,
            eviction_epoch: 3,
        },
        git_sha: GitRevision::parse(REVISION).unwrap(),
        resources: Capacity { cpu_millis: 1000, ram_bytes: 16 << 20, ..Default::default() },
        task: JobTask::Execute(Box::new(Execution {
            binaries: Default::default(),
            operation,
            execution: format!("{name}-result"),
            dependencies: "selection".into(),
            stage,
            inputs,
            units,
            auto_pricing: None,
        })),
    }
}
