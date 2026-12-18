use super::*;

#[tokio::test]
async fn closed_inputs_have_a_replayable_order_and_latest_sample() -> Result<()> {
    let (storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = tl_repo::init(root.path())?;
    fs::write(
        dir.join("flow.tlane"),
        r#"from "ops.py" import apply
external rows: { value: str, label: str }
external models: { value: str, label: str }
let result = apply(rows.value, latest(models.value) group all, @order="ready")
"#,
    )
    .unwrap();
    fs::write(
        dir.join("ops.py"),
        "from typing import Iterator\ndef apply(xs:Iterator[str],m:str)->str:\n    return ''.join(xs)+m\n",
    )
    .unwrap();
    let repo = GitRepository::open(&dir)?;
    let source = repo.working_tree(&Map::new())?;
    let graph = tl_lang::Frontend::new(tl_sql::validate_view).compile(&source)?;
    let rows = graph.names.tables["flow.tlane:rows"].row.node.clone();
    let models = graph.names.tables["flow.tlane:models"].row.node.clone();
    let req = PlanRequest::bind(graph, &["flow.tlane:result".into()], "main".into(), None, None)?;
    initialize(&store, &req, &rows).await?;
    initialize(&store, &req, &models).await?;
    let project = Project::new(store.clone(), dir, storage.path().to_path_buf())?;
    let who = Caller { store: store.store().clone(), principal: "owner".into() };
    let preview = request(&repo, "result")?;
    let before = store.traffic().requests;
    let cold = project.plan(&who, preview.clone()).await?;
    assert_eq!(cold.stages.len(), 1);
    assert!(cold.nodes.iter().all(|n| !n.pending), "closed domains stayed unresolved");
    assert_eq!(store.traffic().requests, before);
    // The generic planner must still refuse jobs without observed facts.
    let unbound = prepare(&store, &req).await?;
    let id = unbound.stages[0].node_id.clone();
    assert!(unbound.report.pending.contains(&id));
    assert!(unbound.assignment_stage(0).is_err());
    let base = store.base(&who, "main", None, None, &req.base_nodes()?).await?;
    let (keys, spec) = derive_keys(&req, &base.snapshot())?;
    let (mut probe, inputs) = store.probe(&base, &spec).await?;
    keys.bind_closed_inputs(&mut probe)?;
    let observed = &probe.observations[&id];
    assert!(observed.order.is_some());
    assert_eq!(observed.samples.keys().map(String::as_str).collect::<Vec<_>>(), ["side:pos:1"]);
    for order in [false, true] {
        let mut changed = probe.clone();
        let other = changed.observations.get_mut(&id).unwrap();
        if order {
            other.order = Some("reversed".into());
        } else {
            other.samples.insert("side:pos:1".into(), "prior".into());
        }
        assert!(matches!(keys.bind_closed_inputs(&mut changed), Err(Error::PlanStale)));
    }
    let mut plan = finalize_plan(keys, &probe, &inputs, &base.pricing)?;
    assert!(!plan.report.pending.contains(&id));
    assert_ne!(unbound.resolved.nodes[&id].snapshot_hash, plan.resolved.nodes[&id].snapshot_hash);
    let node = &plan.graph.nodes[&id];
    let row = data(&[("value", vec!["abcc"])]);
    let output = store.ingest(&id, &node.outputs[""], &row).await?;
    let deps = &plan.resolved.nodes[&id].snapshot_hash;
    let proof = store.seal(node, deps, Map::from([(String::new(), output)]), 1)?;
    plan.complete_stage(StageCompletion {
        stage: 0,
        proof,
        plan_hash: plan.plan_hash.clone(),
        changes: Map::new(),
    })?;
    publish(&store, plan, "observed").await?;
    let before = store.traffic().requests;
    let hit = project.plan(&who, preview.clone()).await?;
    assert_eq!(hit.cached, 3);
    assert!(hit.stages.is_empty());
    assert_eq!(store.traffic().requests, before);

    replace(&store, &models, 1, "new label").await?;
    assert!(project.plan(&who, preview.clone()).await?.stages.is_empty());
    store
        .edit(
            store.head("main")?,
            TargetPort { node: models, port: None },
            Edit::Replace {
                block: 0,
                column: 0,
                positions: vec![2],
                values: data(&[("one", vec!["new model"])]),
            },
        )
        .await?;
    let before = store.traffic().requests;
    let changed = project.plan(&who, preview).await?;
    assert_eq!(changed.stages.len(), 1);
    assert!(changed.nodes.iter().all(|n| !n.pending));
    assert_eq!(store.traffic().requests, before);
    Ok(())
}
