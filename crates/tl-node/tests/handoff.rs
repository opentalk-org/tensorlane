use tl_core::{Result, Set};
use tl_graph::{ComputeShape, Runtime};
use tl_job::JobTask;
use tl_node::WorkerProfile;
use tl_work::{UnitKey, WorkKind};

#[test]
fn keep_alias_never_selects_the_old_worker_code() -> Result<()> {
    let mut assignment = assignment(ComputeShape::Reduce);
    let JobTask::Execute(work) = &mut assignment.task else { panic!() };
    assert!(matches!(work.stage.work, WorkKind::Bucketed));
    assert_eq!(work.units, Set::from([UnitKey::Global]));
    work.operation.op_hash = "replacement".into();
    let (profile, execution) = WorkerProfile::from_compute(&assignment, "linux-x64".into())?;
    assert_eq!(execution.operation.op_hash, profile.op_hash);
    assert_eq!(profile.op_hash, "replacement");
    assert_eq!(profile.runtime, Runtime::Python);
    assert_eq!(profile.resources, assignment.resources);
    let JobTask::Execute(work) = &mut assignment.task else { panic!() };
    work.inputs.clear();
    assert!(WorkerProfile::from_compute(&assignment, "linux-x64".into()).is_err());
    Ok(())
}

#[path = "../../tl-job/tests/assignment/mod.rs"]
mod assignment;
use assignment::assignment;
