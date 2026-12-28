//! Exercise the real compiled slot, stage, lease and receipt contracts together.
#[path = "../../../../../tl-plan/tests/support/mod.rs"]
pub(super) mod support;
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
    let worker = WorkerId("node".into());
    let active = assign(plan, &scope, stage, (worker, 1), Capacity::default(), Map::new(), None)?;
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
                ready: None,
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

#[test]
fn live_driver_keeps_only_the_closed_lookup_on_storage() -> Result<()> {
    let plan = plan("def f(x:int,ys:list[int])->int: return x+sum(ys)", "out=f(a.x,broadcast(b.y))")?;
    let stored = issue(&plan)?;
    let mut work = execution(&stored).clone();
    let driver = work.operation.inputs["row"].node.clone();
    work.stage.volume = WorkVolume::Dynamic { blocked_by: vec![driver.clone()] };
    work.stage.work = WorkKind::Dynamic;
    let peer = |slot: &str| JobInput::Peer { worker: WorkerId("node".into()), stream: slot.to_owned() };
    for (name, input) in &mut work.inputs {
        if work.operation.inputs[name].node == driver {
            *input = peer(name);
        }
    }
    work.validate()?;
    for (name, input) in &work.inputs {
        let mut wrong = work.clone();
        let other = match input {
            JobInput::Stored(_) => peer(name),
            JobInput::Peer { .. } => execution(&stored).inputs[name].clone(),
            _ => panic!(),
        };
        wrong.inputs.insert(name.clone(), other);
        assert!(wrong.validate().is_err(), "accepted an unassigned input source for {name}");
    }
    let mut duplicate = work.clone();
    duplicate.inputs.insert("pos:0".into(), peer("row"));
    assert!(duplicate.validate().is_err());
    let mut missing = work;
    missing.inputs.insert("pos:1".into(), JobInput::Stored(Vec::new()));
    assert!(missing.validate().is_err());
    Ok(())
}

#[test]
fn subscriptions_follow_direct_edges_and_claim_all_readers() -> Result<()> {
    for declaration in ["let", "temp let"] {
        let mut repo = InMemoryVfs::default();
        repo.add(
            "ops.py",
            r#"from typing import Iterator
def source() -> Iterator[tuple[int,int]]:
    yield (1, 2)
def side() -> Iterator[int]:
    yield 3
def total(items: Iterator[int]) -> int:
    return sum(items)
def merge(xs: Iterator[int], ys: Iterator[int]) -> int:
    return sum(xs) + sum(ys)
"#,
        );
        repo.add(
            "main.tlane",
            format!(
                r#"from "ops.py" import source, side, total, merge
{declaration} (left, right) = source()
{declaration} extra = side()
let x = total(left.value group all)
let y = merge(right.value, extra.value cogroup all)
"#
            ),
        );
        let graph = tl_lang::Frontend::new(tl_sql::validate_view).compile(&repo)?;
        let paths = ["main.tlane:x".into(), "main.tlane:y".into()];
        let request = PlanRequest::bind(graph, &paths, "main".into(), None, None)?;
        let base = support::Base::default();
        let (keys, spec) = derive_keys(&request, &(&base).into())?;
        let probe = ProbeResult { binding: spec.binding, epoch: 3, ..Default::default() };
        let plan = finalize_plan(keys, &probe, &Map::new(), &Pricing::default())?;
        assert_eq!(plan.stages.len(), 4);
        if declaration == "let" {
            // The single-output producer is running in a separate admission.
            // Attach the still-open tuple now and leave just the stored wait.
            let mut schedule = Schedule::new(&plan);
            let extra = *schedule
                .ready
                .iter()
                .find(|&&i| plan.graph.nodes[&plan.stages[i].node_id].outputs.len() == 1)
                .unwrap();
            schedule.ready.remove(&extra);
            let mut deferred = Map::<usize, ()>::new();
            let Some(Ready::Execute(chain)) = schedule.next(&plan, 4, &mut deferred, |_| Ok(None))? else {
                panic!("an independent tuple reader was blocked");
            };
            let stream = &chain.streams[0];
            assert_eq!(stream.parents, [chain.stage]);
            assert_eq!(stream.delayed.len(), 1);
            let delayed = *stream.delayed.keys().next().unwrap();
            assert_eq!(stream.eager.len(), 1);
            assert!(schedule.can_claim(stream));
            schedule.claim(&plan, stream);
            assert!(!schedule.children.contains_key(&plan.stages[chain.stage].node_id));
            assert!(!schedule.can_claim(stream), "accepted duplicate activation");
            assert_eq!(schedule.waiting[&delayed], 1);
            schedule.finished(&plan.stages[extra].node_id)?;
            assert_eq!(schedule.ready, Set::from([delayed]));
        }
        for slots in [1, 4] {
            let mut schedule = Schedule::new(&plan);
            let mut deferred = Map::<usize, ()>::new();
            let Some(Ready::Execute(chain)) = schedule.next(&plan, slots, &mut deferred, |_| Ok(None))?
            else {
                panic!("expected producer admission")
            };
            if slots == 1 && declaration == "let" {
                assert!(chain.streams.is_empty());
                continue;
            }
            assert_eq!(chain.streams.len(), 1);
            let stream = &chain.streams[0];
            assert_eq!(stream.parents, [chain.stage]);
            assert_eq!(stream.siblings.len(), 1);
            assert_eq!(stream.consumers.len(), 2);
            assert_eq!(stream.temporary, declaration == "temp let");
            let mut edges = 0;
            for child in stream.consumers.values() {
                let WorkVolume::Dynamic { blocked_by } = &child.volume else { panic!("expected open input") };
                let expected =
                    plan.graph.nodes[&child.node_id].inputs.values().map(|r| &r.node).collect::<Set<_>>();
                assert!(blocked_by.iter().eq(expected));
                edges += blocked_by.len();
            }
            assert_eq!(edges, 3);
            if slots == 4 {
                schedule.claim(&plan, stream);
                assert!(schedule.closed());
                assert!(schedule.children.is_empty());
            }
        }
    }
    Ok(())
}
