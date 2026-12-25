use super::*;
use futures::stream;
use tl_core::Map;
use tl_graph::{OpKind, OpNode, PersistMode};
use tl_pack::{ArtifactWriter, AssignedStreams};
use tl_work::Destination;

pub(super) fn job() -> OpNode {
    OpNode {
        id: LineageId("result".into()),
        kind: OpKind::Union,
        inputs: Map::new(),
        actors: vec![],
        outputs: Map::from([("".into(), schema())]),
        op_hash: "union".into(),
        persist: PersistMode::Stored,
        hints: Map::new(),
    }
}

pub(super) fn dest(op: &OpNode) -> Destination {
    Destination { output: TargetPort { node: op.id.clone(), port: None }, unit: UnitKey::Chunk("a".into()) }
}

#[tokio::test]
async fn superseding_a_live_assignment_rejects_late_frames() -> Result<()> {
    let (_root, s) = store();
    let head = s.head("main")?;
    s.begin_run(&head, &git("assigned"), None, Some(("plan", 0)))?;
    let op = job();
    let issue = || s.grant_job(&head, "assigned", &op, &dest(&op).unit, |_| None, None);
    let (_old, first) = issue()?;
    let (current, second) = issue()?;
    let rows = || stream::iter([Ok(batch(vec![1], vec![7]))]);
    assert!(
        matches!(first.persist(dest(&op), rows()).await, Err(Error::PlanStale)),
        "superseded writer accepted a late batch"
    );
    let receipt = second.persist(dest(&op), rows()).await?;
    assert_eq!(finish(&s, &op, current, claim(&op, receipt, second.coverage(1)?))?.rows, 1);
    assert!(issue().is_err(), "issued a new grant for an already committed unit");
    Ok(())
}

#[tokio::test]
async fn outstanding_assignment_prevents_publication() -> Result<()> {
    let (_root, s) = store();
    let id = source(&s).await?;
    let head = s.head("main")?;
    let proposal = proposal(&s, &id, "outstanding")?;
    let op = job();
    let (_grant, _access) = s.grant_job(&head, "outstanding", &op, &dest(&op).unit, |_| None, None)?;
    assert!(s.publish(head.clone(), proposal).await.is_err(), "published with outstanding job");
    assert_eq!(s.head("main")?, head);
    Ok(())
}

#[tokio::test]
async fn supersession_fences_an_already_open_read() -> Result<()> {
    let (_root, s) = store();
    let head = s.head("main")?;
    let node = LineageId("parent".into());
    let root = s.tables().ingest(&node, &schema(), &batch(vec![1], vec![7])).await?;
    let table = tl_catalog::ResolvedTable { ready: None, root: Some(root), schema: schema() };
    s.begin_run(&head, &git("read"), None, None)?;
    let mut op = job();
    op.inputs.insert("0.0".into(), tl_graph::InputRef { node, port: None, column: Some(1) });
    let issue = || s.grant_job(&head, "read", &op, &dest(&op).unit, |_| Some(&table), None);
    let (_old, first) = issue()?;
    let mut read = first.input("0.0", &dest(&op).unit)?;
    let (_live, second) = issue()?;
    assert!(
        matches!(read.try_next().await, Err(Error::PlanStale)),
        "delivered data through an already superseded grant"
    );
    assert_eq!(second.input("0.0", &dest(&op).unit)?.try_next().await?.unwrap().num_rows(), 1);
    Ok(())
}

#[tokio::test]
async fn interrupted_prefix_cannot_be_accepted_as_an_empty_result() -> Result<()> {
    let (_root, s) = store();
    let head = s.head("main")?;
    s.begin_run(&head, &git("empty"), None, Some(("plan", 0)))?;
    let op = job();
    let issue = || s.grant_job(&head, "empty", &op, &dest(&op).unit, |_| None, None);
    let (_grant, first) = issue()?;
    assert!(first.persist(dest(&op), stream::empty()).await.is_err());
    let (_grant, next) = issue()?;
    let frames = stream::iter([Ok(batch(vec![1], vec![2])), Err(Error::PlanStale)]);
    assert!(matches!(next.persist(dest(&op), frames).await, Err(Error::PlanStale)));
    let (grant, last) = issue()?;
    let receipt = last.persist(dest(&op), stream::iter([Ok(batch(vec![], vec![]))])).await?;
    assert_eq!(finish(&s, &op, grant, claim(&op, receipt, last.coverage(0)?))?.rows, 0);
    Ok(())
}

pub(super) fn finish(
    store: &Store<Local>,
    op: &OpNode,
    grant: tl_assign::JobGrant,
    receipt: tl_work::UnitReceipt,
) -> Result<tl_catalog::TableRoot> {
    let tl_store::JobResult::Complete(mut proof, changes) =
        store.seal_job(op, grant, None, |_| Ok(receipt))?
    else {
        panic!("expected complete coverage")
    };
    assert!(changes.is_empty());
    Ok(proof.ports.remove("").unwrap())
}

fn claim(op: &OpNode, port: tl_work::PortReceipt, coverage: tl_work::Coverage) -> tl_work::UnitReceipt {
    tl_work::UnitReceipt {
        node: op.id.clone(),
        unit: dest(op).unit,
        execution: "assigned".into(),
        dependencies: "parents".into(),
        attempt: 1,
        coverage,
        ports: Map::from([(String::new(), port)]),
    }
}

#[tokio::test]
async fn sealed_progress_survives_owner_loss_and_never_promotes_a_prefix() -> Result<()> {
    let (dir, s) = store();
    let head = s.head("main")?;
    let op = job();
    s.begin_run(&head, &git("pinned"), None, Some(("requested-plan", 7)))?;
    let (grant, writer) = s.grant_job(&head, "pinned", &op, &dest(&op).unit, |_| None, None)?;
    let port = writer.persist(dest(&op), stream::iter([Ok(batch(vec![1, 2], vec![8, 9]))])).await?;
    assert!(writer.coverage(1).is_err(), "accepted a shortened coverage count");
    let coverage = writer.coverage(2)?;
    drop(writer);
    let writes = s.stats().writes;
    let tl_store::JobResult::Complete(proof, changes) = s.seal_job(&op, grant, None, |epoch| {
        assert_eq!(epoch, head.eviction_epoch);
        Ok(claim(&op, port, coverage.clone()))
    })?
    else {
        panic!("whole job left unfinished")
    };
    assert!(changes.is_empty());
    assert_eq!(proof.coverage, coverage);
    assert_eq!(s.stats().writes, writes + 1);
    let mut held = job();
    held.id = LineageId("blocked".into());
    let outstanding = s.grant_job(&head, "pinned", &held, &dest(&held).unit, |_| None, None)?;
    drop(outstanding);
    drop(s);
    let (local, _) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
    let reopened = Store::open(dir.path().join("catalog"), local)?;
    assert_eq!(reopened.recover_local_runs()?, 1);
    assert_eq!(reopened.recover_local_runs()?, 0);
    let (outcome, manifest) = reopened.run_outcome("pinned")?;
    assert!(matches!(outcome, Publication::FailedRef { .. }));
    let stats = manifest.stats.unwrap();
    assert_eq!(stats.plan_hash, "requested-plan");
    assert_eq!(stats.sequence, 4, "two assignments, one completion and terminal");
    assert_eq!((stats.leases, stats.cached, stats.completed_rows), (2, 7, 2));
    assert!(stats.error.unwrap().to_string().contains("interrupted"));
    assert_eq!(reopened.head("main")?.expected, None);
    assert_eq!(reopened.traffic().requests, 0);
    Ok(())
}

#[tokio::test]
async fn successful_close_rejects_an_unrelated_coverage_root_or_order() -> Result<()> {
    let (_dir, s) = store();
    let head = s.head("main")?;
    let op = job();
    for change in ["root", "order", "offsets", "rows", "routes"] {
        s.begin_run(&head, &git(change), None, Some(("plan", 0)))?;
        let (grant, writer) = s.grant_job(&head, change, &op, &dest(&op).unit, |_| None, None)?;
        let mut port = writer.persist(dest(&op), stream::iter([Ok(batch(vec![1], vec![9]))])).await?;
        let mut coverage = writer.coverage(1)?;
        match change {
            "root" => coverage.root = "unrelated".into(),
            "order" => coverage.order = "unrelated".into(),
            "offsets" => port.offsets = "unrelated".into(),
            "rows" => port.rows += 1,
            "routes" => coverage.routes = Some("unrelated".into()),
            _ => unreachable!(),
        }
        let result = s.seal_job(&op, grant, None, |_| Ok(claim(&op, port, coverage)));
        assert!(
            matches!(result,Err(Error::Definition(ref e)) if e.contains("live output grant")),
            "accepted changed {change}"
        );
    }
    assert_eq!(s.head("main")?, head);
    Ok(())
}

#[tokio::test]
async fn seal_is_bound_to_the_issuing_owner_and_destination() -> Result<()> {
    let (_dir, s) = store();
    let (_other_dir, other) = store();
    let head = s.head("main")?;
    let op = job();
    for change in ["node", "unit", "owner"] {
        s.begin_run(&head, &git(change), None, Some(("plan", 0)))?;
        other.begin_run(&other.head("main")?, &git(change), None, Some(("plan", 0)))?;
        let (grant, writer) = s.grant_job(&head, change, &op, &dest(&op).unit, |_| None, None)?;
        let port = writer.persist(dest(&op), stream::iter([Ok(batch(vec![1], vec![8]))])).await?;
        let mut receipt = claim(&op, port, writer.coverage(1)?);
        let mut target = job();
        let db = match change {
            "node" => {
                target.id = LineageId("changed".into());
                receipt.node = target.id.clone();
                &s
            }
            "unit" => {
                receipt.unit = UnitKey::Chunk("changed".into());
                &s
            }
            _ => &other,
        };
        let result = db.seal_job(&target, grant, None, |_| Ok(receipt));
        assert!(
            matches!(result, Err(Error::PlanStale)),
            "accepted substituted {change} or detected it only after reading an unrelated table: {result:?}"
        );
    }
    Ok(())
}

#[path = "append.rs"]
mod append;

#[test]
fn live_projection_cannot_cross_unassigned_ports_or_routed_domains() -> Result<()> {
    use tl_graph::{CallSpec, ComputeShape, InputRef, InvocationScope, OutputDelivery, Runtime};
    use tl_store::JobAccess;

    let (_root, s) = store();
    let head = s.head("main")?;
    s.begin_run(&head, &git("routes"), None, None)?;
    let parent = OpNode {
        id: LineageId("upstream".into()),
        kind: OpKind::Compute {
            runtime: Runtime::Python,
            shape: ComputeShape::Source,
            call: Box::new(CallSpec {
                scope: InvocationScope::Once,
                output: OutputDelivery::Iterator,
                ..Default::default()
            }),
        },
        outputs: Map::from([("A".into(), schema()[..1].to_owned()), ("B".into(), schema())]),
        ..job()
    };
    let consumer = |rows: &str, column: &str, index: usize| {
        let source = |port: &str| InputRef { node: parent.id.clone(), port: Some(port.into()), column: None };
        OpNode {
            kind: OpKind::Compute {
                runtime: Runtime::Python,
                shape: ComputeShape::Map1To1,
                call: Box::new(CallSpec { scope: InvocationScope::Row, ..Default::default() }),
            },
            inputs: Map::from([("row".into(), source(rows)), ("pos:0".into(), source(column).at(index))]),
            ..job()
        }
    };
    let subscribe = |child: &OpNode| {
        let (grant, mut writer) = s.grant_job(&head, "routes", &parent, &UnitKey::Global, |_| None, None)?;
        JobAccess::subscribe(&mut [(&mut writer, &grant)], &[child], false)
    };
    for (row, column, index) in [("A", "A", 1), ("B", "C", 0), ("C", "C", 0), ("A", "B", 0)] {
        assert!(
            matches!(subscribe(&consumer(row, column, index)), Err(Error::PlanStale)),
            "unauthorized live projection {row} {column} {index}"
        );
    }
    let valid = consumer("B", "B", 1);
    let base = subscribe(&valid)?.pop().unwrap();
    let other = consumer("A", "A", 0);
    let rebound = s.grant_job(&head, "routes", &other, &dest(&other).unit, |_| None, Some(base));
    assert!(matches!(rebound, Err(Error::PlanStale)), "changed port after subscription");
    Ok(())
}

#[test]
fn live_grants_bind_only_the_consumers_own_producers() -> Result<()> {
    use tl_graph::InputRef;
    use tl_store::JobAccess;

    let (_root, s) = store();
    let head = s.head("main")?;
    s.begin_run(&head, &git("readers"), None, None)?;
    let parent = |name: &str| OpNode { id: LineageId(name.into()), ..job() };
    let a = parent("a");
    let b = parent("b");
    let consumer = |name: &str, nodes: &[&OpNode]| {
        let mut op = parent(name);
        for (i, node) in nodes.iter().enumerate() {
            let input = InputRef { node: node.id.clone(), port: None, column: None };
            op.inputs.insert(i.to_string(), input.clone());
            op.inputs.insert(format!("{i}.0"), input.at(0));
        }
        op
    };
    let x = consumer("x", &[&a]);
    let y = consumer("y", &[&a, &b]);
    let issue = |node: &OpNode, base| s.grant_job(&head, "readers", node, &dest(node).unit, |_| None, base);
    let (a_grant, mut a_writer) = issue(&a, None)?;
    let (b_grant, mut b_writer) = issue(&b, None)?;
    let sources = &mut [(&mut b_writer, &b_grant), (&mut a_writer, &a_grant)];
    assert!(
        matches!(JobAccess::subscribe(sources, &[&x], false), Err(Error::PlanStale)),
        "accepted an unassigned producer"
    );
    let mut readers = JobAccess::subscribe(sources, &[&x, &y], false)?;
    let (mut second, _) = issue(&y, readers.pop())?;
    let (mut first, _) = issue(&x, readers.pop())?;
    let unit = &dest(&x).unit;
    let narrow = std::slice::from_ref(&a.id);
    let wide = &[a.id.clone(), b.id.clone()];
    assert!(
        matches!(first.bind_parents(wide, "deps", unit, unit), Err(Error::PlanStale)),
        "accepted an unrelated seal"
    );
    assert!(
        matches!(second.bind_parents(narrow, "deps", unit, unit), Err(Error::PlanStale)),
        "omitted a required seal"
    );
    first.bind_parents(narrow, "deps", unit, unit)?;
    second.bind_parents(wide, "deps", unit, unit)?;

    let subscribe = |db: &Store<Local>, run: &str, node: &OpNode, child: &OpNode| -> Result<_> {
        let (grant, mut writer) =
            db.grant_job(&db.head("main")?, run, node, &dest(node).unit, |_| None, None)?;
        let base = JobAccess::subscribe(&mut [(&mut writer, &grant)], &[child], true)?.pop().unwrap();
        Ok((base, grant, writer))
    };
    let join = |db: &Store<Local>, run: &str, node: &OpNode, child: &OpNode| -> Result<_> {
        let left = subscribe(&s, "readers", &a, &y)?;
        let right = subscribe(db, run, node, child)?;
        left.0.merge_peers(right.0)
    };
    let (_other_root, other) = store();
    other.begin_run(&other.head("main")?, &git("readers"), None, None)?;
    s.begin_run(&head, &git("elsewhere"), None, None)?;
    let reprojected = consumer("y", &[&b, &a]);
    let changed = consumer("other", &[&a, &b]);
    let mut renamed = y.clone();
    renamed.op_hash.push('2');
    for (db, run, node, child, reason) in [
        (&other, "readers", &b, &y, "owner"),
        (&s, "elsewhere", &b, &y, "run"),
        (&s, "readers", &a, &y, "duplicate producer"),
        (&s, "readers", &b, &changed, "child"),
        (&s, "readers", &b, &renamed, "operation"),
        (&s, "readers", &b, &reprojected, "projection"),
    ] {
        assert!(matches!(join(db, run, node, child), Err(Error::PlanStale)), "merged incompatible {reason}");
    }
    let base = join(&s, "readers", &b, &y)?;
    let (mut joined, _) = issue(&y, Some(base))?;
    assert!(matches!(joined.bind_parents(narrow, "deps", unit, unit), Err(Error::PlanStale)));
    joined.bind_parents(wide, "deps", unit, unit)?;
    Ok(())
}

#[tokio::test]
async fn dense_upload_requires_remote_storage_and_a_live_grant() -> Result<()> {
    let (_root, s) = store();
    let head = s.head("main")?;
    s.begin_run(&head, &git("remote"), None, Some(("plan", 0)))?;
    let fields = schema()[1..].to_vec();
    let mut op = job();
    op.outputs.insert(String::new(), fields.clone());
    let issue = || s.grant_job(&head, "remote", &op, &dest(&op).unit, |_| None, None);
    let (_old, first) = issue()?;
    let input = batch(vec![0], vec![7]).project(&[1]).unwrap();
    use futures::TryStreamExt;
    let (info, _) =
        tl_stream::BlockInfo::encode(&fields, None, stream::iter([Ok(input)])).try_next().await?.unwrap();
    assert!(matches!(first.blocks()?.reserve(info.into()),Err(Error::Definition(e)) if e.contains("R2")));
    let (_stale, oldest) = issue()?;
    let stale = oldest.blocks()?;
    let (grant, current) = issue()?;
    assert!(matches!(stale.finish().await, Err(Error::PlanStale)));
    let port = current.blocks()?.finish().await?;
    assert_eq!(finish(&s, &op, grant, claim(&op, port, current.coverage(0)?))?.rows, 0);
    assert_eq!(s.traffic().requests, 0);
    Ok(())
}
