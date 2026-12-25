//! Verify store-level CostPricing flows into PlanningBase and GC break-even,
//! and Disk/transient sealing behavior across QueryAccess.
mod common;
use futures::stream;
use std::sync::Arc;
use tl_catalog::{NodePlanState, ResolvedNode, ResolvedTable};
use tl_core::{Map, Result, Set};
use tl_graph::{
    ComputeShape, InputRef, LineageId, NodeId, OpKind, OpNode, PersistMode, Runtime, TargetPort, lineage,
};
use tl_pack::{ArtifactWriter, Scoped};
use tl_run::{Caller, CostPricing, Eviction, GcPolicy, GitRun};
use tl_store::{Catalog, CommitManifest, Publication, PublicationStore};
use tl_work::{Destination, TelemetrySnapshot, UnitKey, UnitReceipt};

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

#[tokio::test]
async fn store_gc_pricing_flows_into_planning_base_and_drives_gc_break_even() -> Result<()> {
    let (_dir, store) = common::store();
    let src_id = LineageId("src".into());
    let schema = common::schema();
    let src_root = store.tables().ingest(&src_id, &schema, &common::batch(vec![1, 2], vec![10, 20])).await?;
    let head = store.head("main")?;
    store.history().put_source(&head, &src_id, &src_root)?;

    let op = map_op("double", &src_id, PersistMode::Auto);
    let head = store.head("main")?;
    let git = GitRun { run_id: "r1".into(), git_sha: "1".repeat(40), ..Default::default() };
    store.begin_run(&head, &git, head.expected.clone(), Some(("plan-1", 1)))?;
    let src_tbl = ResolvedTable { ready: None, root: Some(src_root.clone()), schema: schema.clone() };
    let unit = UnitKey::Chunk(src_root.content.clone());
    let (grant, access) =
        store.grant_job(&head, &git.run_id, &op, &unit, |s| (s == "row").then_some(&src_tbl), None)?;
    let dest = Destination { output: TargetPort { node: op.id.clone(), port: None }, unit: unit.clone() };
    let port = access.persist(dest, stream::iter([Ok(common::batch(vec![1, 2], vec![20, 40]))])).await?;
    let coverage = access.coverage(2)?;
    drop(access);
    let deps = tl_catalog::Projection::fingerprint(
        &op.id,
        tl_catalog::Projection::ordered_domains(&op),
        tl_catalog::Projection::slots(&op),
        |_, _, _| {
            Some(tl_catalog::Projection { ready: None, snapshot: &src_root.content, root: Some(&src_root) })
        },
        None,
    )?;
    let receipt = UnitReceipt {
        node: op.id.clone(),
        unit,
        execution: "e".into(),
        dependencies: deps,
        attempt: 1,
        coverage,
        ports: Map::from([(String::new(), port)]),
    };
    let tl_store::JobResult::Complete(proof, _) = store.seal_job(&op, grant, None, |_| Ok(receipt))? else {
        panic!("expected complete job")
    };
    let mut nodes = store.history().snapshot("main")?.nodes;
    nodes.insert(
        op.id.clone(),
        ResolvedNode {
            lineage_hash: op.id.0.clone(),
            canonical_op_hash: op.op_hash.clone(),
            snapshot_hash: proof.dependencies.clone(),
            execution: Some(proof.execution.clone()),
            state: NodePlanState::Completed,
            tables: Map::from([(
                String::new(),
                ResolvedTable { ready: None, root: Some(proof.ports[""].clone()), schema: schema.clone() },
            )]),
            ..Default::default()
        },
    );
    let metric = TelemetrySnapshot { rows: 2, worker_s: 0.5, bytes: 4 << 20, ..Default::default() };
    let manifest = CommitManifest {
        nodes,
        ops: Map::from([(op.id.clone(), op.op_hash.clone())]),
        metrics: Map::from([(op.id.clone(), metric.clone())]),
        targets: vec![TargetPort { node: op.id.clone(), port: None }],
        git,
        parent: head.expected.clone(),
        eviction_epoch: head.eviction_epoch,
        branch: "main".into(),
        status: "complete".into(),
        ..Default::default()
    };
    assert!(matches!(store.publish(head, manifest).await?, Publication::Advanced(_)));

    let price = CostPricing {
        storage_usd_per_gb_day: 250.0,
        worker_usd_per_s: 0.4,
        egress_usd_per_gb: 50.0,
        expected_reuses: 0.0,
        ..Default::default()
    };
    let policy = GcPolicy {
        eviction: Eviction::BreakEven { min_days: 30.0 },
        gc_pricing: Some(price.clone()),
        ..Default::default()
    };
    store.collector().gc_policy(Some(policy.clone()))?;

    // Store::base wires gc_pricing into pricing.store_pricing without operation policies,
    // and load_selected preserves it.
    let caller = Caller::unlimited("owner", store.store().clone());
    let selected = Set::from([op.id.clone()]);
    let mut base = store.base(&caller, "main", None, None, &selected).await?;
    assert!(base.pricing.policies.is_empty());
    assert_eq!(base.pricing.store_pricing.as_ref(), Some(&price));
    assert_eq!(base.pricing.retention(&op), Some(&price));
    assert!(!price.should_store(&metric.cost_sample()));
    store.load_selected(&mut base, &Set::from([src_id.clone()])).await?;
    assert_eq!(base.pricing.store_pricing.as_ref(), Some(&price));

    // Advance main with a second run of `op` on a new source so r1's execution is a GC candidate.
    let src_root2 = store.tables().ingest(&src_id, &schema, &common::batch(vec![1, 2], vec![30, 40])).await?;
    store.history().put_source(&store.head("main")?, &src_id, &src_root2)?;
    let head2 = store.head("main")?;
    let git2 = GitRun { run_id: "r1b".into(), git_sha: "3".repeat(40), ..Default::default() };
    store.begin_run(&head2, &git2, head2.expected.clone(), Some(("plan-1b", 1)))?;
    let src_tbl2 = ResolvedTable { ready: None, root: Some(src_root2.clone()), schema: schema.clone() };
    let unit2 = UnitKey::Chunk(src_root2.content.clone());
    let (grant2, access2) =
        store.grant_job(&head2, &git2.run_id, &op, &unit2, |s| (s == "row").then_some(&src_tbl2), None)?;
    let dest2 = Destination { output: TargetPort { node: op.id.clone(), port: None }, unit: unit2.clone() };
    let port2 = access2.persist(dest2, stream::iter([Ok(common::batch(vec![1, 2], vec![60, 80]))])).await?;
    let cov2 = access2.coverage(2)?;
    drop(access2);
    let deps2 = tl_catalog::Projection::fingerprint(
        &op.id,
        tl_catalog::Projection::ordered_domains(&op),
        tl_catalog::Projection::slots(&op),
        |_, _, _| {
            Some(tl_catalog::Projection { ready: None, snapshot: &src_root2.content, root: Some(&src_root2) })
        },
        None,
    )?;
    let receipt2 = UnitReceipt {
        node: op.id.clone(),
        unit: unit2,
        execution: "e2".into(),
        dependencies: deps2,
        attempt: 1,
        coverage: cov2,
        ports: Map::from([(String::new(), port2)]),
    };
    let tl_store::JobResult::Complete(proof2, _) = store.seal_job(&op, grant2, None, |_| Ok(receipt2))?
    else {
        panic!("expected complete")
    };
    let mut nodes2 = store.history().snapshot("main")?.nodes;
    nodes2.insert(
        op.id.clone(),
        ResolvedNode {
            lineage_hash: op.id.0.clone(),
            canonical_op_hash: op.op_hash.clone(),
            snapshot_hash: proof2.dependencies.clone(),
            execution: Some(proof2.execution.clone()),
            state: NodePlanState::Completed,
            tables: Map::from([(
                String::new(),
                ResolvedTable { ready: None, root: Some(proof2.ports[""].clone()), schema: schema.clone() },
            )]),
            ..Default::default()
        },
    );
    let manifest2 = CommitManifest {
        nodes: nodes2,
        ops: Map::from([(op.id.clone(), op.op_hash.clone())]),
        targets: vec![TargetPort { node: op.id.clone(), port: None }],
        git: git2,
        parent: head2.expected.clone(),
        eviction_epoch: head2.eviction_epoch,
        branch: "main".into(),
        status: "complete".into(),
        ..Default::default()
    };
    assert!(matches!(store.publish(head2, manifest2).await?, Publication::Advanced(_)));

    // GC collect uses the exact same CostPricing math (including egress_usd_per_gb).
    let mut observed = None;
    store.collector().collect(&policy, &Default::default(), true, |page, _| {
        for item in page {
            if item.execution == proof.execution {
                observed = Some((item.bytes, item.rebuild_usd, item.break_even_days));
            }
        }
        Ok(vec![false; page.len()])
    })?;
    let (bytes, rebuild_usd, break_even_days) = observed.expect("gc candidate for computed op");
    let mut sample = metric.cost_sample();
    sample.bytes = bytes;
    assert_eq!(rebuild_usd, Some(price.compute_usd(&sample)));
    assert_eq!(break_even_days, Some(price.break_even_days(&sample)));
    Ok(())
}

#[tokio::test]
async fn disk_and_transient_nodes_report_availability_and_unmaterialized_accurately() -> Result<()> {
    let (_dir, store) = common::store();
    let src_id = LineageId("src".into());
    let schema = common::schema();
    let src_root = store.tables().ingest(&src_id, &schema, &common::batch(vec![1, 2], vec![10, 20])).await?;
    store.history().put_source(&store.head("main")?, &src_id, &src_root)?;
    let src_tbl = ResolvedTable { ready: None, root: Some(src_root.clone()), schema: schema.clone() };

    let disk_op = map_op("pinned_op", &src_id, PersistMode::Disk);
    let evicted_op = map_op("evicted_op", &src_id, PersistMode::Stored);
    let dropped_op = map_op("dropped_op", &src_id, PersistMode::Ephemeral);
    let unrun_id = LineageId("never-ran".into());

    let head = store.head("main")?;
    let git = GitRun { run_id: "r2".into(), git_sha: "2".repeat(40), ..Default::default() };
    store.begin_run(&head, &git, head.expected.clone(), Some(("plan-2", 3)))?;
    let mut nodes = store.history().snapshot("main")?.nodes;
    let mut executions = Map::new();
    for op in [&disk_op, &evicted_op] {
        let unit = UnitKey::Chunk(src_root.content.clone());
        let (grant, access) =
            store.grant_job(&head, &git.run_id, op, &unit, |s| (s == "row").then_some(&src_tbl), None)?;
        let dest = Destination { output: TargetPort { node: op.id.clone(), port: None }, unit: unit.clone() };
        let port = access.persist(dest, stream::iter([Ok(common::batch(vec![1, 2], vec![3, 4]))])).await?;
        let coverage = access.coverage(2)?;
        drop(access);
        let deps = tl_catalog::Projection::fingerprint(
            &op.id,
            tl_catalog::Projection::ordered_domains(op),
            tl_catalog::Projection::slots(op),
            |_, _, _| {
                Some(tl_catalog::Projection {
                    ready: None,
                    snapshot: &src_root.content,
                    root: Some(&src_root),
                })
            },
            None,
        )?;
        let receipt = UnitReceipt {
            node: op.id.clone(),
            unit,
            execution: "e".into(),
            dependencies: deps,
            attempt: 1,
            coverage,
            ports: Map::from([(String::new(), port)]),
        };
        let tl_store::JobResult::Complete(proof, _) = store.seal_job(op, grant, None, |_| Ok(receipt))?
        else {
            panic!("expected complete")
        };
        assert!(proof.available.contains(""));
        executions.insert(op.id.clone(), proof.execution.clone());
        nodes.insert(
            op.id.clone(),
            ResolvedNode {
                lineage_hash: op.id.0.clone(),
                canonical_op_hash: op.op_hash.clone(),
                snapshot_hash: proof.dependencies.clone(),
                execution: Some(proof.execution.clone()),
                state: NodePlanState::Completed,
                tables: Map::from([(
                    String::new(),
                    ResolvedTable {
                        ready: None,
                        root: Some(proof.ports[""].clone()),
                        schema: schema.clone(),
                    },
                )]),
                ..Default::default()
            },
        );
    }
    // Seal the auto-dropped (Ephemeral) intermediate: proof has empty `available` (transient).
    let dropped_root =
        store.tables().aligned(&src_root, &schema, &common::batch(vec![1, 2], vec![5, 6])).await?;
    let dropped_deps = tl_catalog::Projection::fingerprint(
        &dropped_op.id,
        tl_catalog::Projection::ordered_domains(&dropped_op),
        tl_catalog::Projection::slots(&dropped_op),
        |_, _, _| {
            Some(tl_catalog::Projection { ready: None, snapshot: &src_root.content, root: Some(&src_root) })
        },
        None,
    )?;
    let dropped_proof =
        store.seal(&dropped_op, &dropped_deps, Map::from([(String::new(), dropped_root.clone())]), 2)?;
    assert!(dropped_proof.available.is_empty());
    nodes.insert(
        dropped_op.id.clone(),
        ResolvedNode {
            lineage_hash: dropped_op.id.0.clone(),
            canonical_op_hash: dropped_op.op_hash.clone(),
            snapshot_hash: dropped_proof.dependencies.clone(),
            execution: Some(dropped_proof.execution.clone()),
            state: NodePlanState::Completed,
            tables: Map::from([(
                String::new(),
                ResolvedTable { ready: None, root: Some(dropped_root), schema: schema.clone() },
            )]),
            ..Default::default()
        },
    );
    let manifest = CommitManifest {
        nodes,
        targets: vec![TargetPort { node: disk_op.id.clone(), port: None }],
        git,
        parent: head.expected.clone(),
        eviction_epoch: head.eviction_epoch,
        branch: "main".into(),
        status: "complete".into(),
        ..Default::default()
    };
    assert!(matches!(store.publish(head, manifest).await?, Publication::Advanced(_)));

    // Withdraw evicted_op so we can verify evicted != unmaterialized transient.
    let epoch = store.head("main")?.eviction_epoch;
    store.collector().evict(&executions[&evicted_op.id], "", epoch)?;

    let snap = Arc::new(store.history().read_branch("main")?);
    let selected = Set::from([
        (disk_op.id.clone(), String::new()),
        (evicted_op.id.clone(), String::new()),
        (dropped_op.id.clone(), String::new()),
        (unrun_id.clone(), String::new()),
    ]);
    let access = store.clone().query_access(snap, &selected)?;
    assert!(access.tables().contains_key(&(disk_op.id.clone(), String::new())));
    assert!(!access.unmaterialized(&(disk_op.id, String::new())));

    assert!(!access.tables().contains_key(&(dropped_op.id.clone(), String::new())));
    assert!(access.unmaterialized(&(dropped_op.id, String::new())));

    assert!(!access.tables().contains_key(&(evicted_op.id.clone(), String::new())));
    assert!(!access.unmaterialized(&(evicted_op.id, String::new())));

    assert!(!access.tables().contains_key(&(unrun_id.clone(), String::new())));
    assert!(!access.unmaterialized(&(unrun_id, String::new())));
    Ok(())
}
