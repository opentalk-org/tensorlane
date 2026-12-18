//! Exercise the real compiled slot, stage, lease and receipt contracts together.
#[path = "../../../../tl-plan/tests/support/mod.rs"]
mod support;
use super::*;
use tl_catalog::{Pricing, ProbeResult};
use tl_graph::{InvocationScope, OutputDelivery};
use tl_job::{JobAssignment, JobEvent, JobUpdate};
use tl_plan::{PlanRequest, derive_keys, finalize_plan};
use tl_run::{GitRun, StoreId};
use tl_source::InMemoryVfs;
use tl_work::{Coverage, PortReceipt, UnitReceipt};

fn plan(body: &str, expression: &str) -> Result<ExecutionPlan> {
    let mut repo = InMemoryVfs::default();
    repo.add("ops.py", format!("from typing import Iterator\n{body}"));
    repo.add(
        "main.tlane",
        format!(
            r#"from "ops.py" import f
        let a = [{{x:4,k:7}},{{x:3,k:9}},{{x:2,k:7}}]
        let b = [{{y:8,c:5}},{{y:9,c:7}}]
        let {expression}"#
        ),
    );
    let graph = tl_lang::Frontend::new(tl_sql::validate_view).compile(&repo)?;
    let request = PlanRequest::bind(graph, &["main.tlane:out".into()], "main".into(), None, None)?;
    let base = support::Base::default();
    let (keys, spec) = derive_keys(&request, &(&base).into())?;
    let probe = ProbeResult { binding: spec.binding, epoch: 3, ..Default::default() };
    finalize_plan(keys, &probe, &Map::new(), &Pricing::default())
}

fn issue(plan: &ExecutionPlan) -> Result<JobAssignment> {
    let scope = RunScope {
        store: StoreId("test".into()),
        source: GitRun { run_id: "run".into(), git_sha: "a".repeat(40), ..Default::default() },
        created_at_s: 0,
        head: tl_store::Head {
            authorization: "owner".into(),
            branch: "main".into(),
            expected: None,
            owner_term: 1,
            generation: 0,
            eviction_epoch: 3,
        },
    };
    let stage = plan.assignment_stage(plan.stages.len() - 1)?;
    let active = assign(plan, &scope, stage, WorkerId("node".into()), Capacity::default(), Map::new(), None)?;
    Ok((*active.assignment).clone())
}

fn execution(job: &JobAssignment) -> &Execution {
    let JobTask::Execute(work) = &job.task else { panic!() };
    work
}

fn receipt(job: &JobAssignment, scopes: u64, rows: &[u64]) -> JobEvent {
    let work = execution(job);
    let ports = work
        .operation
        .outputs
        .keys()
        .zip(rows)
        .map(|(key, &rows)| {
            (
                key.clone(),
                PortReceipt {
                    rows,
                    artifact: ArtifactId(format!("root-{key}")),
                    offsets: "ranges".into(),
                    blobs: None,
                },
            )
        })
        .collect();
    JobEvent {
        lease: job.lease.clone(),
        sequence: 0,
        update: JobUpdate::Committed(UnitReceipt {
            node: work.operation.id.clone(),
            execution: work.execution.clone(),
            dependencies: work.dependencies.clone(),
            unit: work.units.first().unwrap().clone(),
            attempt: job.lease.generation,
            ports,
            coverage: Coverage {
                root: "full".into(),
                scopes,
                completed: scopes,
                order: "order".into(),
                routes: None,
            },
        }),
    }
}

#[test]
fn live_map_must_cover_the_closed_parent_exactly() -> Result<()> {
    let p = plan("def f(x:int)->int: return x", "out=f(a.x)")?;
    let mut job = issue(&p)?;
    let JobTask::Execute(work) = &mut job.task else { panic!() };
    work.stage.work = WorkKind::Dynamic;
    work.stage.volume = WorkVolume::Dynamic { blocked_by: vec![work.operation.inputs["row"].node.clone()] };
    assert!(!job.accepts(&receipt(&job, 3, &[3]), 3, 0), "open parent accepted");
    let JobTask::Execute(work) = &mut job.task else { panic!() };
    work.stage.volume = WorkVolume::Exact { chunks: 1, rows_upper_bound: 3 };
    assert!(job.accepts(&receipt(&job, 3, &[3]), 3, 0));
    for n in [0, 2, 4] {
        assert!(!job.accepts(&receipt(&job, n, &[n]), 3, 0), "wrong live map count accepted");
    }
    Ok(())
}

#[test]
fn expansion_uses_ordered_driver_and_requires_each_tuple_port() -> Result<()> {
    for (body, expression, delivery, rows) in [
        ("def f(x:int)->Iterator[int]: yield x", "out=f(a.x)", OutputDelivery::Iterator, &[4][..]),
        (
            "def f(x:int)->tuple[int,int]: return (x,-x)",
            "(out,other)=f(a.x)",
            OutputDelivery::Single,
            &[3, 3],
        ),
        (
            "def f(x:int)->Iterator[tuple[int,int]]: yield (x,x)",
            "(out,other)=f(a.x)",
            OutputDelivery::Iterator,
            &[4, 4],
        ),
        (
            "def f(x:int)->tuple[list[int],list[int]]: return ([x],[])",
            "(out,other)=f(a.x)",
            OutputDelivery::Independent,
            &[4, 0],
        ),
    ] {
        let p = plan(body, expression)?;
        let job = issue(&p)?;
        let w = execution(&job);
        let OpKind::Compute { call, .. } = &w.operation.kind else { panic!() };
        assert_eq!(call.output, delivery);
        let root = p.resolved.nodes[&w.operation.inputs["row"].node].tables[""].root.as_ref().unwrap();
        assert_eq!(
            w.units,
            Set::from([UnitKey::Chunk(digest("assigned-block", [root.domain.as_str(), "0"]))])
        );
        assert_eq!(w.operation.outputs.len(), rows.len());
        assert!(job.accepts(&receipt(&job, 3, rows), 3, 0));
        assert!(!job.accepts(&receipt(&job, 2, rows), 3, 0));
        assert!(!job.accepts(&receipt(&job, 3, &rows[..rows.len() - 1]), 3, 0));
    }
    Ok(())
}

#[test]
fn dense_collections_count_each_driver_once_and_exclude_side_inputs() -> Result<()> {
    for (body, expression, rows, scopes, global) in [
        ("def f(xs:list[int])->int: return sum(xs)", "out=f(a.x group all)", 3, 1, true),
        (
            "def f(xs:list[int],ys:Iterator[int])->list[int]: return xs",
            "out=f(a.x,b.y cogroup all)",
            5,
            1,
            true,
        ),
        (
            "def f(xs:list[int],ys:Iterator[int])->tuple[int,int]: return (len(xs),sum(ys))",
            "(out,other)=f(a.x,b.y cogroup by a.k==b.c)",
            5,
            3,
            false,
        ),
        (
            "def f(xs:list[int],ys:Iterator[int],bs:list[int])->list[int]: return xs",
            "out=f(a.x,a.k,broadcast(b.y) group by a.k)",
            3,
            2,
            false,
        ),
        ("def f(xs:Iterator[int])->int: return sum(xs)", "out=f(a.x,@batch=2)", 3, 2, false),
        ("def f(xs:Iterator[int])->int: return sum(xs)", "out=f(a.x,@ranks=5)", 3, 5, false),
    ] {
        let p = plan(body, expression)?;
        let job = issue(&p)?;
        let w = execution(&job);
        assert!(
            matches!(w.stage.volume, WorkVolume::Exact {chunks:1, rows_upper_bound} if rows_upper_bound == rows)
        );
        assert!(matches!(w.stage.work, WorkKind::Bucketed));
        assert_eq!(w.inputs.len(), w.operation.inputs.len());
        let unit = if global {
            UnitKey::Global
        } else {
            UnitKey::Bucket(digest("assigned-groups", [&w.operation.id.0, &w.dependencies]))
        };
        assert_eq!(w.units, Set::from([unit]));
        let output = |n| receipt(&job, n, &vec![n; w.operation.outputs.len()]);
        assert!(job.accepts(&output(scopes), 3, 0));
        assert!(!job.accepts(&output(0), 3, 0));
        assert!(!job.accepts(&output(rows + 1), 3, 0));
        let OpKind::Compute { call, .. } = &w.operation.kind else { panic!() };
        if !matches!(call.scope, InvocationScope::Keyed { .. }) {
            assert!(!job.accepts(&output(scopes - 1), 3, 0));
        }
    }
    Ok(())
}

#[test]
fn latest_side_input_requires_a_bound_sample() -> Result<()> {
    let p = plan("def f(x:int,y:int)->int: return x+y", "out=f(a.x,latest(b.y))")?;
    assert!(p.report.pending.contains(&p.stages.last().unwrap().node_id));
    assert!(issue(&p).is_err());
    Ok(())
}

#[test]
fn closing_the_domain_keeps_the_lease_check_and_recovers_the_stored_unit() -> Result<()> {
    let plan = plan("def f(x:int)->int: return x", "out=f(a.x)")?;
    let stored = issue(&plan)?;
    let mut live = stored.clone();
    let JobTask::Execute(work) = &mut live.task else { panic!() };
    let driver = &work.operation.inputs["row"].node;
    let domain = &plan.resolved.nodes[driver].tables[""].root.as_ref().unwrap().domain;
    work.dependencies = "pending".into();
    work.stage.volume = WorkVolume::Dynamic { blocked_by: vec![driver.clone()] };
    work.stage.work = WorkKind::Dynamic;
    let (unit, provisional) = identity(&work.operation, &mut work.stage, &work.dependencies, true)?;
    work.execution = provisional;
    work.units = Set::from([unit]);

    let dependencies = &plan.resolved.nodes[&work.operation.id].snapshot_hash;
    let mut stage = plan.assignment_stage(plan.stages.len() - 1)?;
    let (closed, expected) = identity(&work.operation, &mut stage, dependencies, false)?;
    assert_eq!(closed, UnitKey::Chunk(digest("assigned-block", [domain.as_str(), "0"])));
    assert_eq!(execution(&stored).units, Set::from([closed.clone()]));
    assert_eq!(execution(&stored).execution, expected);
    work.stage.volume = stage.volume;
    let event = receipt(&live, 3, &[3]);
    assert!(live.accepts(&event, 3, 0));
    for field in 0..3 {
        let mut spoof = event.clone();
        let JobUpdate::Committed(ref mut bundle) = spoof.update else { panic!() };
        match field {
            0 => bundle.unit = closed.clone(),
            1 => bundle.execution = expected.clone(),
            _ => bundle.dependencies = dependencies.clone(),
        }
        assert!(!live.accepts(&spoof, 3, 0), "worker supplied a premature closed identity");
    }
    Ok(())
}
