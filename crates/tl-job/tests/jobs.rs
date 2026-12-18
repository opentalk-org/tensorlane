mod assignment;
use assignment::assignment;
use tl_graph::{ComputeShape, LineageId, PersistMode};
use tl_job::{JobAssignment, JobEvent, JobInput, JobTask, JobUpdate, WorkerId};
use tl_run::{ArtifactId, GitRun};
use tl_work::UnitKey;

fn job() -> JobAssignment {
    assignment(ComputeShape::Expand1ToN)
}

#[test]
fn committed_units_require_the_active_lease_and_exact_sequence() {
    let mut job = job();
    let event: JobEvent = serde_json::from_str(receipt::EVENT).unwrap();
    assert!(job.accepts(&event, 3, 1));
    assert!(!event.matches(None, 3, 1));
    assert!(!job.accepts(&event, 3, 2));
    assert!(!job.accepts(&event, 4, 1));
    job.lease.generation += 1;
    assert!(!job.accepts(&event, 3, 1));
    job.lease.generation -= 1;
    job.lease.worker = WorkerId("other".into());
    assert!(!job.accepts(&event, 3, 1));
}

#[test]
fn reject_extra_input_slots_mismatched_stages_and_wrong_units() {
    let JobTask::Execute(work) = job().task else { panic!() };
    work.validate().unwrap();
    let mut extra = work.clone();
    extra.inputs.insert("hidden".into(), JobInput::Stored(vec![]));
    assert!(extra.validate().is_err());
    let mut wrong = work.clone();
    wrong.stage.node_id = LineageId("unrelated".into());
    assert!(wrong.validate().is_err());
    let mut excess = work;
    excess.units.insert(UnitKey::Global);
    assert!(excess.validate().is_err());
}

#[test]
fn reject_uncontracted_job_payloads_at_decode() {
    let original = serde_json::to_value(job()).unwrap();
    for path in ["", "/lease", "/task/Execute", "/task/Execute/stage", "/task/Execute/operation"] {
        let mut changed = original.clone();
        changed.pointer_mut(path).unwrap()["storage_path"] = serde_json::json!("hidden");
        assert!(serde_json::from_value::<JobAssignment>(changed).is_err(), "{path}");
    }
}

#[test]
fn receipt_must_match_task_and_canonical_port() {
    let mut job = job();
    let mut event: JobEvent = serde_json::from_str(receipt::EVENT).unwrap();
    let JobUpdate::Committed(receipt) = &mut event.update else { panic!() };
    let prior = receipt.ports.remove("").unwrap();
    receipt.ports.insert("unexpected".into(), prior);
    assert!(!job.accepts(&event, 3, 1));
    job.task = JobTask::Build { build_key: "build".into(), abi: "linux".into() };
    event.update = JobUpdate::Persistence(PersistMode::Stored);
    assert!(!job.accepts(&event, 3, 1));
    event.update = JobUpdate::Built { build_key: "other".into(), binary: ArtifactId("binary".into()) };
    assert!(!job.accepts(&event, 3, 1));
}

#[test]
fn reject_cross_run_lease_and_non_revision_git_identifiers() {
    let job = job();
    let mut data = serde_json::to_value(&job).unwrap();
    data["git_sha"] = serde_json::json!("main");
    assert!(serde_json::from_value::<JobAssignment>(data).is_err());
    let source =
        GitRun { run_id: "another-run".into(), git_sha: job.git_sha.as_str().into(), ..Default::default() };
    assert!(JobAssignment::for_run(&source, job.lease, job.resources, job.task).is_err());
}

#[test]
fn logical_blocks_need_a_concrete_assignment_and_matching_masks() {
    use tl_work::{ChangedUnit, MaskSpec, WorkKind};
    let JobTask::Execute(mut work) = job().task else { panic!() };
    let unit = work.units.first().unwrap().clone();
    let changes = vec![ChangedUnit { unit, positions: "selected".into(), rows: 1 }];
    work.stage.mask = MaskSpec::Changes(changes.clone());
    work.validate().unwrap();
    let mut wrong = work.clone();
    wrong.stage.mask = MaskSpec::Changes(vec![ChangedUnit { unit: UnitKey::Global, ..changes[0].clone() }]);
    assert!(wrong.validate().is_err());
    work.stage.work = WorkKind::Blocks(vec!["summary".into()]);
    assert!(work.validate().is_err());
}

#[path = "../../tl-work/tests/support/receipt.rs"]
mod receipt;

#[test]
fn reordered_incomplete_and_foreign_receipts_are_rejected() {
    let job = job();
    let event: JobEvent = serde_json::from_str(receipt::EVENT).unwrap();
    let JobUpdate::Committed(original) = &event.update else { panic!() };
    let changes: [fn(&mut tl_work::UnitReceipt); 6] = [
        |r| r.execution = "another-execution".into(),
        |r| r.dependencies = "other".into(),
        |r| r.attempt += 1,
        |r| r.coverage.completed -= 1,
        |r| r.coverage.order.clear(),
        |r| {
            r.coverage.scopes += 1;
            r.coverage.completed += 1;
        },
    ];
    for change in changes {
        let mut r = original.clone();
        change(&mut r);
        let invalid = JobEvent { update: JobUpdate::Committed(r), ..event.clone() };
        assert!(!job.accepts(&invalid, 3, 1));
    }
}
