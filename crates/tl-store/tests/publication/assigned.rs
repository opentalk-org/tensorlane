use super::*;
use futures::stream;
use tl_core::Map;
use tl_graph::{OpKind, OpNode, PersistMode};
use tl_store::{ArtifactWriter, AssignedStreams};
use tl_work::Destination;

fn job() -> OpNode {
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

fn dest(op: &OpNode) -> Destination {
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
    let root = s.ingest(&node, &schema(), &batch(vec![1], vec![7])).await?;
    let table = tl_catalog::ResolvedTable { root: Some(root), schema: schema() };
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
    grant: tl_store::JobGrant,
    receipt: tl_work::UnitReceipt,
) -> Result<tl_catalog::TableRoot> {
    let tl_store::JobResult::Complete(mut proof, changes) = store.seal_job(op, grant, |_| Ok(receipt))?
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
    let tl_store::JobResult::Complete(proof, changes) = s.seal_job(&op, grant, |epoch| {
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
        let result = s.seal_job(&op, grant, |_| Ok(claim(&op, port, coverage)));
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
        let result = db.seal_job(&target, grant, |_| Ok(receipt));
        assert!(
            matches!(result, Err(Error::PlanStale)),
            "accepted substituted {change} or detected it only after reading an unrelated table: {result:?}"
        );
    }
    Ok(())
}

#[path = "append.rs"]
mod append;
