use super::*;
use tl_catalog::{NodePlanState, ProbeResult, Projection, ResolvedNode, ResolvedTable, TableRoot};
use tl_core::Map;
use tl_graph::{ComputeShape, InputRef, OpKind, OpNode, PersistMode, Runtime, lineage};
use tl_store::{Edit, Editable};

fn operation(id: &LineageId, field: usize) -> OpNode {
    let row = InputRef { node: id.clone(), ..Default::default() };
    let inputs = Map::from([("pos:0".into(), row.at(field)), ("row".into(), row)]);
    let op_hash = "twice".to_owned();
    let mut call = tl_graph::CallSpec::default();
    call.args.insert(
        "pos:0".into(),
        tl_graph::Arg::Input {
            domain: "row".into(),
            value: tl_graph::Projection::Slot("pos:0".into()),
            delivery: tl_graph::Delivery::Row,
        },
    );
    OpNode {
        id: lineage(&op_hash, &inputs),
        kind: OpKind::Compute {
            shape: ComputeShape::Map1To1,
            runtime: Runtime::Python,
            call: Box::new(call),
        },
        inputs,
        actors: vec![],
        outputs: Map::from([("".into(), schema())]),
        op_hash,
        persist: PersistMode::Stored,
        hints: Map::new(),
    }
}

async fn observe(s: &Store<Local>) -> Result<(TargetPort, TableRoot)> {
    let id = source(s).await?;
    let head = s.head("main")?;
    let mut m = proposal(s, &id, "observe")?;
    let root = m.nodes[&id].tables[""].root.clone().unwrap();
    for field in 0..=1 {
        let op = operation(&id, field);
        let deps = Projection::fingerprint(
            &op.id,
            Projection::ordered_domains(&op),
            Projection::slots(&op),
            |_, _, _| Some(Projection { ready: None, snapshot: &root.content, root: Some(&root) }),
            None,
        )?;
        let data = if field == 1 { batch(vec![3, 4], vec![6, 8]) } else { batch(vec![1, 2], vec![2, 4]) };
        let result = s.tables().aligned(&root, &schema(), &data).await?;
        let seal = s.seal(&op, &deps, Map::from([(String::new(), result.clone())]), 2)?;
        m.ops.insert(op.id.clone(), op.op_hash.clone());
        m.nodes.insert(
            op.id.clone(),
            ResolvedNode {
                lineage_hash: op.id.0,
                canonical_op_hash: op.op_hash,
                execution: Some(seal.execution),
                snapshot_hash: deps,
                state: NodePlanState::Completed,
                tables: Map::from([(
                    String::new(),
                    ResolvedTable { ready: None, root: Some(result), schema: schema() },
                )]),
                ..Default::default()
            },
        );
    }
    assert!(matches!(s.publish(head, m).await?, Publication::Advanced(_)));
    Ok((TargetPort { node: id, port: None }, root))
}

async fn facts(s: &Store<Local>, target: &TargetPort) -> Result<ProbeResult> {
    let start = s.traffic().requests;
    let who = Caller::unlimited("owner", s.store().clone());
    let id = &target.node;
    let nodes = Set::from([id.clone(), operation(id, 0).id, operation(id, 1).id]);
    let base = s.base(&who, "main", None, None, &nodes).await?;
    let spec = ProbeSpec { nodes, binding: "observed".into(), ..Default::default() };
    let probe = s.probe(&base, &spec).await?.0;
    assert_eq!(s.traffic().requests, start, "probe fetched payload");
    Ok(probe)
}

fn assert_positions(
    s: &Store<Local>,
    p: &ProbeResult,
    target: &TargetPort,
    prior: &TableRoot,
    field: usize,
    expected: &[(u64, &[u64])],
) -> Result<()> {
    let id = &target.node;
    let (observed, old, mask) = p.accumulated.get(&operation(id, field).id).expect("missing growth index");
    assert_eq!(observed, id);
    assert_eq!(old, prior);
    assert_eq!(mask.generation, p.epoch);
    assert_eq!(mask.units as usize, expected.len(), "incorrect selected units");
    assert_eq!(mask.rows, expected.iter().map(|(_, rows)| rows.len() as u64).sum::<u64>());
    let units = s.changes(mask, 0, expected.len())?;
    for (i, (block, rows)) in expected.iter().enumerate() {
        assert_eq!(units[i].unit, UnitKey::Chunk(format!("{block:016x}")));
        assert_eq!(s.positions(mask, i as u64, 0)?, *rows);
    }
    Ok(())
}

#[tokio::test]
async fn mixed_upsert_selects_the_tail_and_only_changed_projected_cells() -> Result<()> {
    let (dir, s) = store();
    let (target, root) = observe(&s).await?;
    let change = || Edit::Upsert(batch(vec![2, 3], vec![40, 50]));
    s.edit(s.head("main")?, target.clone(), change()).await?;
    s.edit(s.head("main")?, target.clone(), change()).await?;
    drop(s);
    let (objects, _) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
    let s = Store::open(dir.path().join("catalog"), objects)?;
    let p = facts(&s, &target).await?;
    assert!(p.appends.is_empty() && p.changes.is_empty(), "mixed edit advertised as simple");
    assert_positions(&s, &p, &target, &root, 1, &[(0, &[1]), (1, &[0])])?;
    assert_positions(&s, &p, &target, &root, 0, &[(1, &[0])])
}

#[tokio::test]
async fn growth_masks_survive_failure_and_further_source_edits() -> Result<()> {
    let (_dir, s) = store();
    let (target, root) = observe(&s).await?;
    s.edit(s.head("main")?, target.clone(), Edit::Append(batch(vec![3], vec![30]))).await?;
    let before = s.head("main")?;
    let mut failed = proposal(&s, &target.node, "failed-map")?;
    failed.status = "failed".into();
    assert!(matches!(s.publish(before.clone(), failed).await?, Publication::FailedRef { .. }));
    assert_eq!(s.head("main")?, before);
    s.edit(s.head("main")?, target.clone(), Edit::Upsert(batch(vec![3], vec![32]))).await?;
    let p = facts(&s, &target).await?;
    assert_positions(&s, &p, &target, &root, 1, &[(1, &[0])])?;
    s.edit(s.head("main")?, target.clone(), Edit::Append(batch(vec![4, 5], vec![40, 50]))).await?;
    s.edit(s.head("main")?, target.clone(), Edit::Append(batch(vec![6], vec![60]))).await?;
    let p = facts(&s, &target).await?;
    for field in [0, 1] {
        assert_positions(&s, &p, &target, &root, field, &[(1, &[0]), (2, &[0, 1]), (3, &[0])])?;
    }
    s.edit(s.head("main")?, target.clone(), Edit::DeleteKeys(batch(vec![2], vec![0]).project(&[0]).unwrap()))
        .await?;
    assert!(facts(&s, &target).await?.accumulated.is_empty(), "deletion retained pending growth");
    Ok(())
}

#[tokio::test]
async fn oversized_history_drops_cumulative_positions_but_keeps_latest_tail() -> Result<()> {
    let (_dir, s) = store();
    let (target, _) = observe(&s).await?;
    // `selections::union` keeps at most 65,536 cumulative rows (raised from
    // 4,096). One more row than the cap makes the history oversized.
    let rows = 65_536;
    s.edit(
        s.head("main")?,
        target.clone(),
        Edit::Append(batch((3..3 + rows).collect(), vec![7; rows as usize])),
    )
    .await?;
    let last = s.history().snapshot("main")?.nodes[&target.node].snapshot_hash.clone();
    s.edit(s.head("main")?, target.clone(), Edit::Append(batch(vec![100_000], vec![7]))).await?;
    let p = facts(&s, &target).await?;
    assert_eq!(p.appends[&target.node].previous, last);
    assert_eq!(p.appends[&target.node].selection.rows, 1);
    assert!(p.accumulated.is_empty(), "unbounded growth history retained");
    Ok(())
}

// An eviction epoch can advance for an unrelated loss. A pending growth mask
// whose baseline table is still live then keeps accumulating, restamped with
// the current epoch, instead of restarting from the latest edit.
#[tokio::test]
async fn growth_masks_survive_an_unrelated_eviction_epoch() -> Result<()> {
    use futures::TryStreamExt;
    use tl_storage::{ObjectDeleter, ObjectReader};
    let (dir, s) = store();
    let (fs, mut owner) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
    let (target, root) = observe(&s).await?;
    s.edit(s.head("main")?, target.clone(), Edit::Append(batch(vec![3], vec![30]))).await?;
    // Lose every object of a table no node references.
    let names = |items: Vec<tl_storage::ObjectMeta>| items.into_iter().map(|o| o.key).collect::<Set<_>>();
    let before = names(fs.list("", None, 1024).await?);
    let other =
        s.tables().ingest(&LineageId("unrelated".into()), &schema(), &batch(vec![9], vec![9])).await?;
    let lost =
        fs.list("", None, 1024).await?.into_iter().filter(|o| !before.contains(&o.key)).collect::<Vec<_>>();
    assert!(!lost.is_empty());
    owner.delete(&lost).await?;
    let epoch = s.head("main")?.eviction_epoch;
    let scan = s.scan(tl_work::Scan { root: &other.content, projection: &[0], schema: &schema() });
    assert!(scan.try_collect::<Vec<_>>().await.is_err(), "lost table still readable");
    assert!(s.head("main")?.eviction_epoch > epoch, "loss did not advance the eviction epoch");
    s.edit(s.head("main")?, target.clone(), Edit::Append(batch(vec![4], vec![40]))).await?;
    let p = facts(&s, &target).await?;
    // Both appends, against the original baseline: block 1 and block 2.
    assert_positions(&s, &p, &target, &root, 1, &[(1, &[0]), (2, &[0])])
}
