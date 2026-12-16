use serde_json::{Value, from_str, from_value, json};
use tl_catalog::{CommitManifest, Head};
use tl_coord::{PlanSummary, RunScope};
use tl_core::{Map, Result};
use tl_graph::NodeId;
use tl_job::{JobAssignment, JobEvent, JobUpdate};
use tl_plan::{PlanRequest, derive_keys, finalize_plan};
use tl_run::{ArtifactId, GitRevision, StoreId};
use tl_work::{Pricing, ProbeResult};

fn run_scope() -> RunScope {
    let fixture: Value = from_str(include_str!("../../../contracts/planning/cached.json")).unwrap();
    let base: CommitManifest = from_value(fixture["base"].clone()).unwrap();
    RunScope {
        store: StoreId("demo".into()),
        source: base.git,
        created_at_s: 0,
        head: Head {
            branch: base.branch,
            expected: Some(base.id),
            eviction_epoch: fixture["epoch"].as_u64().unwrap(),
        },
    }
}

#[test]
fn same_run_scope_issues_both_assignments() -> Result<()> {
    let scope = run_scope();
    for data in [
        include_str!("../../../contracts/execution/expand.json"),
        include_str!("../../../contracts/execution/reduce.json"),
    ] {
        let job: JobAssignment = from_str(data).unwrap();
        let assigned = scope.assign(job.lease.job, job.lease.worker, 1, job.resources, job.task)?;
        assert_eq!(json!(assigned), from_str::<Value>(data).unwrap());
    }
    Ok(())
}

#[test]
fn client_gets_states_and_work_volumes_without_execution_inputs() -> Result<()> {
    for data in [
        include_str!("../../../contracts/planning/partial.json"),
        include_str!("../../../contracts/planning/cached.json"),
    ] {
        let fixture: Value = from_str(data).unwrap();
        let base: CommitManifest = from_value(fixture["base"].clone()).unwrap();
        let request = PlanRequest {
            graph: from_str(include_str!("../../../contracts/graph/simple.json")).unwrap(),
            targets: from_value(fixture["targets"].clone()).unwrap(),
            ..Default::default()
        };
        let (keys, _) = derive_keys(&request, &(&base).into())?;
        let probe = ProbeResult { epoch: fixture["epoch"].as_u64().unwrap(), ..Default::default() };
        let plan = finalize_plan(keys, &probe, &Map::new(), &Pricing::default())?;
        let PlanSummary { plan_hash, report, states, volumes } = plan.into();
        assert_eq!(plan_hash, fixture["plan_hash"]);
        assert_eq!(json!(report.cached), fixture["cached"]);
        assert_eq!(json!(states), fixture["states"]);
        let stages = fixture["stages"].as_array().unwrap();
        assert_eq!(volumes.len(), stages.len());
        for stage in stages {
            let id: NodeId = from_value(stage["node_id"].clone()).unwrap();
            assert_eq!(json!(volumes[&id]), stage["volume"]);
        }
    }
    Ok(())
}

#[test]
fn only_active_ordered_events_reach_the_journal() -> Result<()> {
    let scope = run_scope();
    let mut job: JobAssignment = from_str(include_str!("../../../contracts/execution/expand.json")).unwrap();
    let event: JobEvent = from_str(include_str!("../../../contracts/execution/committed.json")).unwrap();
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
    active.revoke();
    assert!(active.accept(epoch, next).is_err());
    job.git_sha = GitRevision::parse(&"a".repeat(40))?;
    assert!(scope.track(job).is_err());
    Ok(())
}

#[test]
fn terminal_event_closes_the_lease_before_journal_acknowledgment() -> Result<()> {
    let scope = run_scope();
    let job: JobAssignment = from_str(include_str!("../../../contracts/execution/expand.json")).unwrap();
    let mut event = JobEvent { lease: job.lease.clone(), sequence: 0, update: JobUpdate::LeaseLost };
    let mut active = scope.track(job)?;
    active.accept(scope.head.eviction_epoch, event.clone())?;
    event.sequence += 1;
    assert!(active.accept(scope.head.eviction_epoch, event).is_err());
    Ok(())
}
