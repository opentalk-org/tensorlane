use serde_json::{from_str, json};
use tl_coord::{PlanSummary, RunScope};
use tl_core::{Map, Result};
use tl_store::{CommitManifest, Head};
#[path = "../../tl-plan/tests/support/cases.rs"]
mod cases;
use tl_catalog::Pricing;
use tl_graph::ComputeShape;
use tl_job::{JobEvent, JobUpdate};
use tl_plan::{derive_keys, finalize_plan};
use tl_run::{ArtifactId, GitRevision, GitRun, StoreId};

fn run_scope() -> RunScope {
    RunScope {
        store: StoreId("demo".into()),
        source: GitRun {
            run_id: "run-19".into(),
            git_sha: assignment::REVISION.to_uppercase(),
            ..Default::default()
        },
        created_at_s: 0,
        head: Head {
            branch: "main".into(),
            expected: Some("base-1".into()),
            owner_term: 2,
            authorization: "user".into(),
            generation: 0,
            eviction_epoch: cases::EPOCH,
        },
    }
}

#[test]
fn same_run_scope_issues_both_assignments() -> Result<()> {
    let scope = run_scope();
    for shape in [ComputeShape::Expand1ToN, ComputeShape::Reduce] {
        let job = assignment(shape);
        let expected = json!(job);
        let assigned = scope.assign(job.lease.job, job.lease.worker, 1, job.resources, job.task)?;
        assert_eq!(json!(assigned), expected);
    }
    Ok(())
}

#[test]
fn client_gets_states_and_work_volumes_without_execution_inputs() -> Result<()> {
    for case in cases::cases() {
        let base = CommitManifest { id: case.id.into(), nodes: case.nodes, ..Default::default() };
        let snapshot = tl_catalog::BaseSnapshot {
            authorization: "test",
            id: &base.id,
            destination: (!base.id.is_empty()).then_some(&base.id),
            generation: 0,
            owner_term: 0,
            nodes: &base.nodes,
            ops: &base.ops,
            keep_map: &base.keep_map,
            answers: &base.answers,
            imports: None,
        };
        let (keys, spec) = derive_keys(&cases::request(), &snapshot)?;
        let probe = catalog::sealed(&spec, &base.nodes, cases::EPOCH);
        let plan = finalize_plan(keys, &probe, &Map::new(), &Pricing::default())?;
        let PlanSummary { plan_hash, report, states, volumes } = plan.into();
        assert_eq!(plan_hash, case.hash);
        assert_eq!(report.cached, 2 - case.stages.len());
        assert_eq!(states, case.states);
        assert_eq!(volumes.len(), case.stages.len());
        for stage in case.stages {
            assert_eq!(json!(volumes[&stage.node_id]), json!(stage.volume));
        }
    }
    Ok(())
}

#[test]
fn only_active_ordered_events_reach_the_journal() -> Result<()> {
    let scope = run_scope();
    let mut job = assignment(ComputeShape::Expand1ToN);
    let event: JobEvent = from_str(receipt::EVENT).unwrap();
    let mut active = scope.track(job.clone())?;
    let epoch = scope.head.eviction_epoch;
    assert!(active.accept(epoch, event.clone()).is_err());
    let mut first = event.clone();
    first.sequence = 0;
    first.update = JobUpdate::Skipped(ArtifactId("prior".into()));
    assert!(active.accept(epoch + 1, first.clone()).is_err());
    let mut old = first.clone();
    old.lease.generation -= 1;
    assert!(active.accept(epoch, old).is_err());
    active.accept(epoch, first.clone())?;
    assert!(active.accept(epoch, first.clone()).is_err());
    let accepted = active.accept(epoch, event.clone())?;
    assert_eq!(json!(accepted.event()), json!(&event));
    assert!(active.accept(epoch, event.clone()).is_err());

    let mut next = event;
    next.sequence = 2;
    assert!(active.accept(epoch, next.clone()).is_err());
    next.update = JobUpdate::Skipped(ArtifactId("prior".into()));
    active.revoke();
    assert!(active.accept(epoch, next).is_err());
    let mut stale = job.clone();
    stale.lease.owner_term += 1;
    assert!(scope.track(stale).is_err());
    let mut wrong = job.clone();
    wrong.lease.authorization = "other-principal".into();
    assert!(scope.track(wrong).is_err());
    job.git_sha = GitRevision::parse(&"a".repeat(40))?;
    assert!(scope.track(job).is_err());
    Ok(())
}

#[test]
fn terminal_event_closes_the_lease_before_journal_acknowledgment() -> Result<()> {
    let scope = run_scope();
    let job = assignment(ComputeShape::Expand1ToN);
    let mut event = JobEvent { lease: job.lease.clone(), sequence: 0, update: JobUpdate::LeaseLost };
    let mut active = scope.track(job)?;
    active.accept(scope.head.eviction_epoch, event.clone())?;
    event.sequence += 1;
    assert!(active.accept(scope.head.eviction_epoch, event).is_err());
    Ok(())
}

#[path = "../../tl-catalog/tests/support/mod.rs"]
mod catalog;

#[path = "../../tl-work/tests/support/receipt.rs"]
mod receipt;

#[path = "../../tl-job/tests/assignment/mod.rs"]
mod assignment;
use assignment::{assignment, branch::numbers};

#[path = "handoff/provenance.rs"]
mod provenance;

#[test]
fn build_requires_one_matching_binary_before_success() -> Result<()> {
    let scope = run_scope();
    let mut job = assignment(ComputeShape::Expand1ToN);
    job.task = tl_job::JobTask::Build { build_key: "build".into(), abi: "linux".into() };
    let event = |sequence, update| JobEvent { lease: job.lease.clone(), sequence, update };
    let finish = || JobUpdate::Finished { metrics: Default::default(), failed_rows: 0, segments_root: None };
    let built = |id: &str| JobUpdate::Built { build_key: "build".into(), binary: ArtifactId(id.into()) };
    let mut active = scope.track(job.clone())?;
    let epoch = job.lease.eviction_epoch;
    assert!(active.accept(epoch, event(0, finish())).is_err(), "missing binary accepted");
    assert!(active.accept(epoch, event(0, built(""))).is_err(), "empty binary accepted");
    active.accept(epoch, event(0, built("bin-1")))?;
    assert!(active.accept(epoch, event(1, built("bin-2"))).is_err(), "duplicate binary accepted");
    active.accept(epoch, event(1, finish()))?;
    assert!(active.accept(epoch, event(2, finish())).is_err());
    Ok(())
}

#[test]
fn assigned_and_received_jobs_require_the_same_identity() {
    let scope = run_scope();
    for field in ["worker", "job", "key", "abi"] {
        let mut job = assignment(ComputeShape::Reduce);
        let mut build_key = String::from("build");
        let mut abi = String::from("linux");
        match field {
            "worker" => job.lease.worker.0.clear(),
            "job" => job.lease.job.0.clear(),
            "key" => build_key.clear(),
            _ => abi.clear(),
        }
        job.task = tl_job::JobTask::Build { build_key, abi };
        assert!(scope.track(job.clone()).is_err(), "tracked a job without a {field}");
        let result = scope.assign(job.lease.job, job.lease.worker, 0, job.resources, job.task);
        assert!(result.is_err(), "assigned a job without a {field}");
    }
}
