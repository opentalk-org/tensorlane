// RQ0132. Reuse the production Git, planner, payload and publication path.
use super::*;

fn manifest(plan: ExecutionPlan, git: GitRun, head: &tl_store::Head) -> CommitManifest {
    CommitManifest {
        ops: plan.graph.nodes.iter().map(|(id, node)| (id.clone(), node.op_hash.clone())).collect(),
        nodes: plan.resolved.nodes,
        targets: plan.targets,
        git,
        parent: head.expected.clone(),
        eviction_epoch: head.eviction_epoch,
        branch: head.branch.clone(),
        status: "complete".into(),
        ..Default::default()
    }
}

fn projection(plan: &ExecutionPlan) -> NodeId {
    plan.resolved.nodes.iter().find(|(_, n)| n.version.is_some()).unwrap().0.clone()
}

#[tokio::test]
async fn only_verified_historical_inputs_can_be_published() -> Result<()> {
    let mut archive = Archive::publish(FLOW).await?;
    let (git, plan) = archive.copy_previous().await?;
    let id = projection(&plan);
    let store = &archive.store;
    let head = store.head("main")?;
    let start = archive.header().await?;
    let rows = archive.compile(&start.manifest.git)?.names.tables["flow.tlane:rows"].row.node.clone();
    store.begin_run(&head, &git, head.expected.clone(), None)?;
    let valid = manifest(plan, git, &head);
    let producer = &valid.nodes[&id];
    let version = producer.version.as_ref().unwrap();
    let expected = Map::from([(0, (version.source.clone(), start.manifest.id.clone()))]);
    let requests = store.traffic().requests;
    for change in [
        "source",
        "port",
        "reference",
        "commit",
        "mutable",
        "lineage",
        "op",
        "execution",
        "snapshot",
        "root",
        "schema",
        "key",
        "overrides",
        "origin",
        "unsolicited",
        "foreign restriction",
        "invalid ordinal",
        "absent",
    ] {
        let mut candidate = valid.clone();
        let node = candidate.nodes.get_mut(&id).unwrap();
        let pin = node.version.as_mut().unwrap();
        let table = node.tables.get_mut("").unwrap();
        match change {
            "source" => pin.source.node = rows.clone(),
            "port" => pin.source.port = Some("missing".into()),
            "reference" => pin.reference.push('2'),
            "commit" => pin.commit = start.manifest.parent.clone().unwrap(),
            "mutable" => pin.commit = "main".into(),
            "lineage" => {
                pin.reference.push('2');
                node.canonical_op_hash = pin.source.version_hash(&pin.reference);
                candidate.ops.insert(id.clone(), node.canonical_op_hash.clone());
            }
            "op" => node.canonical_op_hash.push('2'),
            "execution" => node.execution = None,
            "snapshot" => node.snapshot_hash.push('2'),
            "root" => table.root.as_mut().unwrap().rows += 1,
            "schema" => table.schema[0].ty = tl_graph::TypeSpec::Int,
            "key" => table.schema[0].key = true,
            "overrides" => node.overrides = !node.overrides,
            "origin" => {
                node.origin = Some(tl_catalog::Origin {
                    store: tl_run::StoreId("other".into()),
                    commit: pin.commit.clone(),
                })
            }
            "unsolicited" => candidate.versions = Map::from([(1, expected[&0].clone())]),
            "foreign restriction" => candidate.version_limits = Map::from([(1, Default::default())]),
            "invalid ordinal" => candidate.version_limits = Map::from([(0, tl_core::Set::from([1]))]),
            "absent" => node.version = None,
            _ => unreachable!(),
        }
        let outcome = store.publish(head.clone(), candidate).await;
        assert!(matches!(outcome, Err(Error::PlanStale | Error::VersionGone(_))), "{change}: {outcome:?}");
        assert_eq!(store.head("main")?, head, "head changed after rejecting {change}");
    }
    let outcome = store.publish(head.clone(), valid.clone()).await?;
    assert!(matches!(outcome, Publication::Advanced(_)));
    assert_eq!(store.publish(head, valid.clone()).await?, outcome, "lost acknowledgement");
    let stored = store.history().snapshot("main")?;
    assert_eq!(stored.versions, expected);
    let wire = serde_json::to_vec(&stored).unwrap();
    let decoded: CommitManifest = serde_json::from_slice(&wire).unwrap();
    assert_eq!(decoded.versions, expected);
    let projected = &stored.nodes[&id];
    assert_ne!(projected.execution, producer.execution);
    assert_eq!(projected.version.as_ref(), Some(version));
    assert_eq!(projected.tables[""].root, producer.tables[""].root);
    let input = store.history().snapshot(&version.commit)?;
    assert_eq!(input.nodes[&version.source.node].execution, producer.execution);
    {
        let snapshot = store.history().read_branch("main")?;
        let read = store.history().read_tables(&snapshot, &tl_core::Set::from([id.clone()]))?;
        assert_eq!(Some(&read[&(id.clone(), String::new())].root), producer.tables[""].root.as_ref());
    }
    assert_eq!(store.traffic().requests, requests, "version publication accessed payloads");
    replace(store, &rows, 1, "changed").await?;
    assert_eq!(archive.header().await?.manifest.versions, expected, "edit discarded version bindings");
    Ok(())
}

#[tokio::test]
async fn a_withdrawn_producer_cannot_certify_a_new_projection() -> Result<()> {
    let mut archive = Archive::publish(FLOW).await?;
    let (git, plan) = archive.copy_previous().await?;
    let store = &archive.store;
    let execution = plan.resolved.nodes[&projection(&plan)].execution.as_ref().unwrap();
    store.collector().evict(execution, "", store.head("main")?.eviction_epoch)?;
    let head = store.head("main")?;
    store.begin_run(&head, &git, head.expected.clone(), None)?;
    let candidate = manifest(plan, git, &head);
    let requests = store.traffic().requests;
    let outcome = store.publish(head.clone(), candidate).await;
    assert!(matches!(outcome, Err(Error::VersionGone(_))), "evicted producer: {outcome:?}");
    assert_eq!(store.head("main")?, head);
    assert_eq!(store.traffic().requests, requests);
    Ok(())
}

#[tokio::test]
async fn distinct_valid_projections_cannot_claim_the_same_occurrence() -> Result<()> {
    let mut archive = Archive::publish(FLOW).await?;
    let store = &archive.store;
    let head = store.head("main")?;
    let commit = head.expected.clone().unwrap();
    fs::write(&archive.path, format!("{FLOW}let fixed=result@\"{commit}\"\n")).unwrap();
    let tree = archive.repo.working_tree(&Map::new())?;
    let git = archive.repo.capture(
        &tree,
        Capture { run: "fixed".into(), message: "one source, two refs".into(), deps_overridden: false },
    )?;
    let proposal = tl_lang::Frontend::new(tl_sql::validate_view).compile(&tree)?;
    let names = proposal.names.clone();
    let paths = ["flow.tlane:previous".into(), "flow.tlane:fixed".into()];
    let request = PlanRequest::bind(proposal, &paths, "main".into(), None, None)?;
    let pins = request
        .selected_versions()?
        .references
        .into_values()
        .flatten()
        .map(|(id, source)| (id, (source, commit.clone())))
        .collect();
    let bound = request.bind_versions(names, pins)?;
    let request = PlanRequest::bind(bound, &paths, "main".into(), None, None)?;
    let plan = prepare(store, &request).await?;
    assert_eq!(plan.report.cached, 2);
    assert!(plan.stages.is_empty());
    let version = plan.resolved.nodes[&projection(&plan)].version.as_ref().unwrap();
    let expected = (version.source.clone(), commit);
    store.begin_run(&head, &git, head.expected.clone(), None)?;
    let valid = manifest(plan, git, &head);
    let mut duplicate = valid.clone();
    for node in duplicate.nodes.values_mut() {
        node.version.as_mut().unwrap().sites = tl_core::Set::from([0]);
    }
    let requests = store.traffic().requests;
    let rejected = store.publish(head.clone(), duplicate).await;
    assert_eq!(rejected, Err(Error::PlanStale), "duplicate source occurrence");
    assert_eq!(store.head("main")?, head);
    let outcome = store.publish(head, valid).await?;
    assert!(matches!(outcome, Publication::Advanced(_)));
    assert_eq!(archive.header().await?.manifest.versions, Map::from([(0, expected.clone()), (1, expected)]));
    assert_eq!(store.traffic().requests, requests);
    Ok(())
}

#[tokio::test]
async fn admission_freezes_archived_field_visibility() -> Result<()> {
    let mut archive = Archive::publish(FLOW).await?;
    let (git, plan) = archive.copy_previous().await?;
    let store = &archive.store;
    let head = store.head("main")?;
    let version = plan.resolved.nodes[&projection(&plan)].version.as_ref().unwrap();
    let selection = tl_store::RunSelection {
        versions: Map::from([(0, (version.source.clone(), version.commit.clone()))]),
        version_limits: Map::from([(0, Default::default())]),
        ..Default::default()
    };
    store.admit_run(
        &head,
        &git,
        head.expected.clone(),
        Default::default(),
        &selection,
        std::iter::empty(),
        None,
    )?;
    let mut candidate = manifest(plan, git, &head);
    let requests = store.traffic().requests;
    for limits in [Map::new(), Map::from([(0, tl_core::Set::from([0]))])] {
        candidate.version_limits = limits;
        let result = store.publish(head.clone(), candidate.clone()).await;
        assert_eq!(result, Err(Error::PlanStale));
        assert_eq!(store.head("main")?, head);
    }
    assert_eq!(store.traffic().requests, requests);
    Ok(())
}
