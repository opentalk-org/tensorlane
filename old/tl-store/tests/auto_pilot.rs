//! Security boundary and atomic retry-selection tests for cold-start `Auto` pilot dropping.
mod common;
use futures::{TryStreamExt, stream};
use tl_catalog::{ResolvedTable, TableRoot};
use tl_core::{Map, Result};
use tl_graph::{
    ComputeShape, InputRef, LineageId, NodeId, OpKind, OpNode, PersistMode, Runtime, TargetPort, lineage,
};
use tl_pack::ArtifactWriter;
use tl_run::{CostPricing, CostSample, GitRun};
use tl_store::{JobAccess, RunSelection, RunStats};
use tl_stream::BlockInfo;
use tl_work::{Destination, UnitKey, UnitReceipt};

fn map_op(name: &str, parent: &NodeId, persist: PersistMode) -> OpNode {
    let inputs = Map::from([("row".into(), InputRef { node: parent.clone(), port: None, column: None })]);
    OpNode {
        id: lineage(name, &inputs),
        op_hash: name.into(),
        kind: OpKind::Compute {
            shape: ComputeShape::Map1To1,
            runtime: Runtime::Python,
            call: Default::default(),
        },
        inputs,
        outputs: Map::from([(String::new(), common::schema())]),
        actors: vec![],
        persist,
        hints: Map::new(),
    }
}

fn cheap_pricing() -> CostPricing {
    CostPricing {
        storage_usd_per_gb_day: 500.0,
        worker_usd_per_s: 0.0001,
        expected_reuses: 0.0,
        retention_days: 1.0,
        min_break_even_days: 1.0,
        ..Default::default()
    }
}

fn valid_sample() -> CostSample {
    CostSample { rows: 32, rows_cached: 0, worker_s: 0.01, bytes: 64 << 20, ..Default::default() }
}

fn deps_for(op: &OpNode, src_root: &TableRoot) -> Result<String> {
    tl_catalog::Projection::fingerprint(
        &op.id,
        tl_catalog::Projection::ordered_domains(op),
        tl_catalog::Projection::slots(op),
        |_, _, _| {
            Some(tl_catalog::Projection { ready: None, snapshot: &src_root.content, root: Some(src_root) })
        },
        None,
    )
}

#[tokio::test]
async fn block_writer_drop_auto_enforces_security_boundaries() -> Result<()> {
    let (_dir, store) = common::store();
    let src_id = LineageId("src".into());
    let schema = common::schema();
    let src_root = store.tables().ingest(&src_id, &schema, &common::batch(vec![1, 2], vec![10, 20])).await?;
    store.history().put_source(&store.head("main")?, &src_id, &src_root)?;
    let src_tbl = ResolvedTable { ready: None, root: Some(src_root.clone()), schema: schema.clone() };
    let unit = UnitKey::Chunk(src_root.content.clone());

    let head = store.head("main")?;
    let git = GitRun { run_id: "sec-1".into(), git_sha: "1".repeat(40), ..Default::default() };
    store.begin_run(&head, &git, head.expected.clone(), Some(("p1", 1)))?;

    // 1. Unauthorized stage (`auto_pricing == None`): `drop_auto` MUST fail.
    let op_unauth = map_op("unauth", &src_id, PersistMode::Auto);
    let (_g1, a1) =
        store.grant_job(&head, &git.run_id, &op_unauth, &unit, |s| (s == "row").then_some(&src_tbl), None)?;
    let mut w1 = a1.blocks()?;
    assert!(w1.drop_auto([valid_sample(), valid_sample()], false).is_err());
    drop(w1);
    drop(a1);

    // 2. Authorized stage: rejects blob upload, invalid samples, duplicate drop, and drop after Block 0.
    let op_auth = map_op("auth", &src_id, PersistMode::Auto);
    let (mut g2, mut a2) =
        store.grant_job(&head, &git.run_id, &op_auth, &unit, |s| (s == "row").then_some(&src_tbl), None)?;
    a2.enable_auto_drop(&mut g2, cheap_pricing());
    let mut w2 = a2.blocks()?;
    // Rejects after a blob upload.
    assert!(w2.drop_auto([valid_sample(), valid_sample()], true).is_err());
    // Rejects invalid samples (small bytes, zero rows, NaN, or second window expensive).
    let small = CostSample { bytes: 1024, ..valid_sample() };
    let zero_rows = CostSample { rows: 0, ..valid_sample() };
    let nan_time = CostSample { worker_s: f64::NAN, ..valid_sample() };
    let expensive = CostSample { worker_s: 1e9, ..valid_sample() };
    assert!(w2.drop_auto([small, valid_sample()], false).is_err());
    assert!(w2.drop_auto([valid_sample(), small], false).is_err());
    assert!(w2.drop_auto([zero_rows, valid_sample()], false).is_err());
    assert!(w2.drop_auto([nan_time, valid_sample()], false).is_err());
    assert!(w2.drop_auto([valid_sample(), expensive], false).is_err());
    // Valid before Block 0 succeeds once, then rejects duplicate drop.
    w2.drop_auto([valid_sample(), valid_sample()], false)?;
    assert!(w2.temporary());
    assert!(w2.drop_auto([valid_sample(), valid_sample()], false).is_err());
    // Accepting Block 0 as transient succeeds.
    let mut encoded =
        BlockInfo::encode(&schema, None, stream::iter([Ok(common::batch(vec![1, 2], vec![3, 4]))]));
    let (info, _) = encoded.try_next().await?.unwrap();
    let w2 = w2.retain(info.into())?;
    // After Block 0, `drop_auto` cannot run again.
    let mut w2 = w2;
    assert!(w2.drop_auto([valid_sample(), valid_sample()], false).is_err());
    w2.finish().await?;
    Ok(())
}

#[tokio::test]
async fn seal_job_persisted_checks_agreement_and_updates_retry_selection() -> Result<()> {
    let (_dir, store) = common::store();
    let src_id = LineageId("src".into());
    let schema = common::schema();
    let src_root = store.tables().ingest(&src_id, &schema, &common::batch(vec![1, 2], vec![10, 20])).await?;
    store.history().put_source(&store.head("main")?, &src_id, &src_root)?;
    let src_tbl = ResolvedTable { ready: None, root: Some(src_root.clone()), schema: schema.clone() };
    let unit = UnitKey::Chunk(src_root.content.clone());

    let op = map_op("producer", &src_id, PersistMode::Auto);
    let consumer = map_op("consumer", &op.id, PersistMode::Stored);
    let head = store.head("main")?;
    let git = GitRun { run_id: "retry-sel-1".into(), git_sha: "2".repeat(40), ..Default::default() };
    let initial_selection = RunSelection::default();
    store.admit_run(
        &head,
        &git,
        head.expected.clone(),
        RunStats { plan_hash: "ph".into(), ..Default::default() },
        &initial_selection,
        std::iter::empty(),
        None,
    )?;

    // Case A: durable output disagrees with `Persistence(Ephemeral)` -> rejected.
    let (g_bad, a_bad) =
        store.grant_job(&head, &git.run_id, &op, &unit, |s| (s == "row").then_some(&src_tbl), None)?;
    let dest = Destination { output: TargetPort { node: op.id.clone(), port: None }, unit: unit.clone() };
    let port = a_bad.persist(dest, stream::iter([Ok(common::batch(vec![1, 2], vec![5, 6]))])).await?;
    let cov = a_bad.coverage(2)?;
    drop(a_bad);
    let receipt = UnitReceipt {
        node: op.id.clone(),
        unit: unit.clone(),
        execution: "e1".into(),
        dependencies: deps_for(&op, &src_root)?,
        attempt: 1,
        coverage: cov,
        ports: Map::from([(String::new(), port)]),
    };
    assert!(
        store
            .seal_job_persisted(&op, g_bad, None, |_| Ok((receipt.clone(), Some(PersistMode::Ephemeral))))
            .is_err()
    );

    // Case B: authorized auto drop seals with empty `available` and atomically records `auto_drops` in selection.
    let head2 = store.head("main")?;
    let git2 = GitRun { run_id: "retry-sel-2".into(), git_sha: "3".repeat(40), ..Default::default() };
    store.admit_run(
        &head2,
        &git2,
        head2.expected.clone(),
        RunStats { plan_hash: "ph2".into(), ..Default::default() },
        &initial_selection,
        std::iter::empty(),
        None,
    )?;
    let (mut g_ok, mut a_ok) =
        store.grant_job(&head2, &git2.run_id, &op, &unit, |s| (s == "row").then_some(&src_tbl), None)?;
    let _bases = JobAccess::subscribe(&mut [(&mut a_ok, &g_ok)], &[&consumer], false)?;
    a_ok.enable_auto_drop(&mut g_ok, cheap_pricing());
    let mut w = a_ok.blocks()?;
    w.drop_auto([valid_sample(), valid_sample()], false)?;
    let mut encoded =
        BlockInfo::encode(&schema, None, stream::iter([Ok(common::batch(vec![1, 2], vec![5, 6]))]));
    let (info, _) = encoded.try_next().await?.unwrap();
    let port2 = w.retain(info.into())?.finish().await?;
    let cov2 = a_ok.coverage(2)?;
    drop(a_ok);
    let receipt2 = UnitReceipt {
        node: op.id.clone(),
        unit,
        execution: "e2".into(),
        dependencies: deps_for(&op, &src_root)?,
        attempt: 1,
        coverage: cov2,
        ports: Map::from([(String::new(), port2)]),
    };
    let tl_store::JobResult::Complete(proof, _) =
        store.seal_job_persisted(&op, g_ok, None, |_| Ok((receipt2, Some(PersistMode::Ephemeral))))?
    else {
        panic!("expected Complete");
    };
    assert!(proof.available.is_empty(), "dynamically dropped Auto proof must have empty available ports");

    // Verify atomic `RunSelection::auto_drops` update survives via failed-ref retry lookup.
    let manifest = tl_owner::CommitManifest {
        nodes: store.history().snapshot("main")?.nodes,
        targets: vec![TargetPort { node: consumer.id.clone(), port: None }],
        git: git2.clone(),
        parent: head2.expected.clone(),
        eviction_epoch: head2.eviction_epoch,
        branch: "main".into(),
        status: "failed".into(),
        ..Default::default()
    };
    use tl_store::PublicationStore;
    assert!(matches!(store.publish(head2, manifest).await?, tl_owner::Publication::FailedRef { .. }));
    let failed = store.failed_run("main", Some(&git2.run_id))?;
    assert_eq!(failed.selection.auto_drops.get(&op.id), Some(&op.op_hash));
    Ok(())
}
