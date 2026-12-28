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

#[test]
fn reject_incomplete_worker_scope_before_admission() {
    let job = assignment(ComputeShape::Expand1ToN);
    for field in ["authorization", "worker", "store", "run", "job", "abi"] {
        let mut j = job.clone();
        let mut abi = String::from("linux");
        match field {
            "authorization" => j.lease.authorization.clear(),
            "worker" => j.lease.worker.0.clear(),
            "store" => j.lease.store.0.clear(),
            "run" => j.lease.run.clear(),
            "job" => j.lease.job.0.clear(),
            _ => abi.clear(),
        }
        assert!(WorkerProfile::from_compute(&j, abi).is_err(), "accepted empty {field}");
    }
}
