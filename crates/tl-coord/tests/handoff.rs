use serde_json::{Value, from_str, from_value, json};
use tl_coord::{PlanSummary, RunScope};
use tl_core::{Map, Result};
use tl_graph::NodeId;
use tl_job::JobAssignment;
use tl_plan::ProbeResult;
use tl_plan::{PlanRequest, Pricing, derive_keys, finalize_plan};
use tl_run::StoreId;
use tl_store::{CommitManifest, Head};

#[test]
fn same_run_scope_issues_both_assignments() -> Result<()> {
    let fixture: Value = from_str(include_str!("../../../contracts/planning/cached.json")).unwrap();
    let base: CommitManifest = from_value(fixture["base"].clone()).unwrap();
    let scope = RunScope {
        store: StoreId("demo".into()),
        source: base.git,
        created_at_s: 0,
        head: Head {
            branch: base.branch,
            expected: Some(base.id),
            eviction_epoch: fixture["epoch"].as_u64().unwrap(),
        },
    };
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
