use super::*;
use tl_catalog::NodePlanState;
use tl_core::Error;

#[tokio::test]
async fn shared_generation_is_repacked_after_reopening_without_losing_a_live_column() -> Result<()> {
    use futures::TryStreamExt;
    use tl_pack::ArtifactReader;
    use tl_store::{Cleanup, Retirement};
    let (dir, store) = catalog();
    let (req, source, id) = audio::clips();
    initialize(&store, &req, &source).await?;
    let parent = input(&store, &source)?;
    let mut op = req.graph.nodes[&id].clone();
    let fields = req.graph.nodes[&source].outputs[""].clone();
    op.outputs.insert(String::new(), fields.clone());
    let values = data(&[("value", vec!["a", "kept", "c"]), ("label", vec!["old"; 3])]);
    let output = store.tables().aligned(&parent, &fields, &values).await?;
    let key = store.seal(&op, "old", Map::from([(String::new(), output)]), parent.rows)?.execution;
    let mut p = prepare(&store, &req).await?;
    finish(&store, &mut p, 0, &source, "kept").await?;
    publish(&store, p, "kept").await?;
    let live = input(&store, &id)?;
    let head = store.head("main")?;
    let requests = store.traffic().requests;
    let (revision, (_, bytes, held)) = store.collector().drop_candidate(&key, "", &head)?;
    assert!(!held && bytes > 0);
    store.collector().withdraw(&key, "", head.eviction_epoch, Some((&head, revision)))?;
    assert_eq!(store.traffic().requests, requests);
    assert_eq!(store.retired_bytes()?, 0);
    drop(store);
    let (local, deleter) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
    let store = Store::open(dir.path().join("catalog"), local)?;
    let cleanup = Cleanup::new(deleter);
    assert!(store.drain(&cleanup).await? > bytes);
    assert_eq!(store.drain(&cleanup).await?, 0);
    let fields = &req.graph.nodes[&id].outputs[""];
    let mut scan = store.scan(tl_work::Scan { root: &live.content, projection: &[0], schema: fields });
    let batch = scan.try_next().await?.unwrap();
    assert_eq!(batch.column(0), values.column(0));
    assert!(prepare(&store, &req).await?.stages.is_empty());
    Ok(())
}

async fn mapped_publication(wrong: Option<usize>) -> Result<()> {
    let (_root, store) = catalog();
    let (request, source, id) = audio::clips();
    initialize(&store, &request, &source).await?;
    let mut plan = prepare(&store, &request).await?;
    let op = &plan.graph.nodes[&id];
    let input = input(&store, &source)?;
    let count = wrong.unwrap_or(3);
    let values = data(&[("value", vec!["a", "b", "c"][..count].to_vec())]);
    let root = if wrong.is_some() {
        let other = store.tables().ingest(&id, &op.outputs[""], &values).await?;
        assert_ne!(other.domain, input.domain);
        other
    } else {
        store.tables().aligned(&input, &op.outputs[""], &values).await?
    };
    // A worker can seal an internally consistent shorter result. Publication
    // must independently check it against the actual parent in this manifest.
    let output = plan.resolved.nodes.get_mut(&id).unwrap();
    let proof =
        store.seal(op, &output.snapshot_hash, Map::from([(String::new(), root.clone())]), root.rows)?;
    output.tables.get_mut("").unwrap().root = Some(root);
    output.state = NodePlanState::Completed;
    output.execution = Some(proof.execution);
    let head = store.head("main")?;
    let git = GitRun {
        run_id: "coverage".into(),
        git_sha: tl_core::digest("git-fixture", ["coverage"])[..40].into(),
        ..Default::default()
    };
    store.begin_run(&head, &git, head.expected.clone(), None)?;
    let manifest = CommitManifest {
        nodes: plan.resolved.nodes,
        targets: plan.targets,
        ops: Map::from([(id.clone(), op.op_hash.clone())]),
        git,
        parent: head.expected.clone(),
        eviction_epoch: head.eviction_epoch,
        branch: "main".into(),
        status: "complete".into(),
        ..Default::default()
    };
    let before = store.traffic().requests;
    let result = store.publish(head.clone(), manifest).await;
    assert_eq!(store.traffic().requests, before);
    if wrong.is_some() {
        assert_eq!(result, Err(Error::PlanStale), "invalid map coverage advanced the branch");
        assert_eq!(store.head("main")?, head);
        assert!(!store.history().snapshot("main")?.nodes.contains_key(&id));
    } else {
        assert!(matches!(result, Ok(Publication::Advanced(_))), "{result:?}");
        assert_eq!(
            store.history().snapshot("main")?.nodes[&id].tables[""].root,
            Some(proof.ports[""].clone())
        );
    }
    Ok(())
}

#[tokio::test]
async fn matched_domain_and_full_count_publish() -> Result<()> {
    mapped_publication(None).await
}

#[tokio::test]
async fn matching_count_with_a_different_domain_cannot_publish() -> Result<()> {
    mapped_publication(Some(3)).await
}

#[tokio::test]
async fn sealed_prefix_cannot_publish_against_a_longer_parent() -> Result<()> {
    mapped_publication(Some(1)).await
}

#[tokio::test]
async fn edited_source_invalidates_reads_through_three_unrecomputed_maps() -> Result<()> {
    let (_root, s) = catalog();
    let (req, id, chain) = edits::chain();
    initialize(&s, &req, &id).await?;
    let mut plan = prepare(&s, &req).await?;
    for (i, parent) in std::iter::once(&id).chain(&chain[..2]).enumerate() {
        finish(&s, &mut plan, i, parent, "b").await?;
    }
    publish(&s, plan, "chain").await?;
    let last = tl_core::Set::from([chain[2].clone()]);
    let old = s.history().read_branch("main")?;
    replace(&s, &id, 1, "label").await?;
    assert_eq!(s.history().read_tables(&s.history().read_branch("main")?, &last)?.len(), 1);
    replace(&s, &id, 0, "new").await?;
    let count = s.traffic().requests;
    let now = s.history().read_branch("main")?;
    assert!(
        matches!(s.history().read_tables(&now, &last), Err(Error::PlanStale)),
        "served a grandchild of an edited source"
    );
    assert_eq!(s.history().read_tables(&old, &last)?.len(), 1);
    assert_eq!(s.traffic().requests, count);
    replace(&s, &id, 0, "b").await?;
    assert_eq!(s.history().read_tables(&s.history().read_branch("main")?, &last)?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn checkpoint_requires_the_actual_executable_under_keep() -> Result<()> {
    use tl_graph::{Compilation, InputRef, PortRef, SourceMap};

    let (_root, store) = catalog();
    let (request, source, id) = audio::clips();
    initialize(&store, &request, &source).await?;
    let mut first = prepare(&store, &request).await?;
    finish(&store, &mut first, 0, &source, "old").await?;
    publish(&store, first, "original").await?;

    let named = |request: PlanRequest, node| {
        let row = InputRef { node, ..Default::default() };
        let mut names = SourceMap::default();
        names.tables.insert("a.tlane:out".into(), PortRef { row, ..Default::default() });
        Compilation { graph: request.graph, names }
    };
    let who = Caller::unlimited("owner", store.store().clone());
    let base = store.base(&who, "main", None, None, &request.base_nodes()?).await?;
    let mut changed = request.clone();
    let new = audio::map(&mut changed, &source, "transcribe-v2");
    let refresh = PlanRequest::bind(
        named(changed, new),
        &["a.tlane:out".into()],
        "main".into(),
        Some("KEEP a.tlane:out; REFRESH a.tlane:out"),
        Some((&named(request, id.clone()), &base.snapshot())),
    )?;
    let mut plan = prepare(&store, &refresh).await?;
    finish(&store, &mut plan, 0, &source, "new").await?;
    let actual = &plan.graph.nodes[&id].op_hash;
    assert_eq!(actual, "transcribe-v2");
    let node = &plan.resolved.nodes[&id];
    let canonical = &node.canonical_op_hash;
    assert_eq!(plan.keep_map.get(actual), Some(canonical));
    let head = store.head("main")?;
    let remaining = store.index_changes([(tl_work::UnitKey::Chunk("batch".into()), vec![0])])?;
    let requests = store.traffic().requests;
    let register = |run: &str, executable: &str| -> Result<_> {
        let git = GitRun {
            run_id: run.into(),
            git_sha: tl_core::digest("git-fixture", [run])[..40].into(),
            ..Default::default()
        };
        store.begin_run(&head, &git, head.expected.clone(), None)?;
        let progress = tl_catalog::Recovery {
            lineage: id.clone(),
            execution: node.execution.clone().unwrap(),
            dependencies: node.snapshot_hash.clone(),
            executable: executable.to_owned(),
            remaining: remaining.clone(),
            checked_epoch: head.eviction_epoch,
        };
        store.checkpoint(run, &progress)?;
        Ok(CommitManifest {
            git,
            branch: head.branch.clone(),
            parent: head.expected.clone(),
            eviction_epoch: head.eviction_epoch,
            nodes: plan.resolved.nodes.clone(),
            targets: plan.targets.clone(),
            ops: Map::from([(id.clone(), actual.clone())]),
            keep_map: plan.keep_map.clone(),
            status: "complete".into(),
            ..Default::default()
        })
    };
    let stale = register("stale", canonical)?;
    let result = store.publish(head.clone(), stale).await;
    assert_eq!(result, Err(Error::PlanStale), "accepted the canonical executable as actual");
    assert_eq!(store.head("main")?, head);

    let manifest = register("matched", actual)?;
    let mut missing = manifest.clone();
    missing.ops.clear();
    let result = store.publish(head.clone(), missing).await;
    assert_eq!(result, Err(Error::PlanStale), "accepted missing executable");
    let mut hit = manifest.clone();
    hit.nodes.get_mut(&id).unwrap().state = NodePlanState::Cached;
    let result = store.publish(head.clone(), hit).await;
    assert_eq!(result, Err(Error::PlanStale), "cache hit superseded active work");
    assert_eq!(store.head("main")?, head);

    // Independent full coverage can supersede an earlier nonempty remaining mask.
    let result = store.publish(head.clone(), manifest.clone()).await?;
    assert!(matches!(result, Publication::Advanced(_)));
    assert_eq!(store.publish(head, manifest).await?, result);
    let saved = store.history().snapshot("main")?;
    assert_eq!(&saved.ops[&id], actual);
    assert_eq!(&saved.nodes[&id].canonical_op_hash, canonical);
    assert_eq!(saved.nodes[&id].execution, node.execution);
    assert_eq!(requests, store.traffic().requests);
    Ok(())
}

#[tokio::test]
async fn successful_publication_rejects_retry_of_an_earlier_snapshot() -> Result<()> {
    let (_root, store) = catalog();
    let (request, source, _) = audio::clips();
    initialize(&store, &request, &source).await?;
    let who = Caller::unlimited("owner", store.store().clone());
    let nodes = request.base_nodes()?;
    let base = store.base(&who, "main", None, None, &nodes).await?;
    let mut plan = prepare(&store, &request).await?;
    finish(&store, &mut plan, 0, &source, "value").await?;
    publish(&store, plan, "done").await?;
    let requests = store.traffic().requests;
    let retry = "done".to_owned();
    let spec = tl_catalog::ProbeSpec {
        nodes: nodes.clone(),
        binding: "test".into(),
        retry: Some(retry.clone()),
        ..Default::default()
    };
    let probe = store.probe(&base, &spec).await;
    let seed = store.base(&who, "main", None, Some(&retry), &nodes).await;
    assert!(matches!(seed, Err(Error::PlanStale)), "reopened a successful run for retry");
    assert!(matches!(probe, Err(Error::PlanStale)), "recovered a successful run");
    assert_eq!(requests, store.traffic().requests);
    Ok(())
}

#[tokio::test]
async fn retry_waits_for_current_owner_to_finish_partial_run() -> Result<()> {
    let (_root, store) = catalog();
    let (request, source, id) = audio::clips();
    initialize(&store, &request, &source).await?;
    let who = Caller::unlimited("owner", store.store().clone());
    let nodes = request.base_nodes()?;
    let base = store.base(&who, "main", None, None, &nodes).await?;
    let plan = prepare(&store, &request).await?;
    let head = store.head("main")?;
    let git = GitRun { run_id: "partial".into(), git_sha: "b".repeat(40), ..Default::default() };
    store.begin_run(&head, &git, head.expected.clone(), None)?;
    let progress = tl_catalog::Recovery {
        lineage: id.clone(),
        execution: "staged".into(),
        dependencies: plan.resolved.nodes[&id].snapshot_hash.clone(),
        executable: plan.graph.nodes[&id].op_hash.clone(),
        remaining: store.index_changes([(tl_work::UnitKey::Chunk("batch".into()), vec![1])])?,
        checked_epoch: head.eviction_epoch,
    };
    store.checkpoint(&git.run_id, &progress)?;
    let requests = store.traffic().requests;
    let spec = tl_catalog::ProbeSpec {
        nodes,
        binding: "test".into(),
        retry: Some(git.run_id.clone()),
        ..Default::default()
    };
    let seed = store.base(&who, "main", None, spec.retry.as_ref(), &spec.nodes).await;
    let probe = store.probe(&base, &spec).await;
    assert!(matches!(seed, Err(Error::PlanStale)), "reopened a live run for retry");
    assert!(matches!(probe, Err(Error::PlanStale)), "recovered a live run");

    let partial = CommitManifest {
        git,
        branch: head.branch.clone(),
        parent: head.expected.clone(),
        eviction_epoch: head.eviction_epoch,
        status: "partial".into(),
        ..Default::default()
    };
    let result = store.publish(head.clone(), partial).await?;
    assert!(matches!(result, Publication::FailedRef { head_changed: false, .. }));
    assert_eq!(store.head("main")?, head);
    let seed = store.base(&who, "main", None, spec.retry.as_ref(), &spec.nodes).await?;
    let (facts, _) = store.probe(&seed, &spec).await?;
    assert_eq!(facts.recovered[&id].remaining, progress.remaining);
    assert_eq!(store.positions(&progress.remaining, 0, 0)?, [1]);
    assert_eq!(requests, store.traffic().requests);
    Ok(())
}

#[tokio::test]
async fn equal_values_cannot_relabel_execution_under_keep() -> Result<()> {
    let (_root, store) = catalog();
    let (request, source, id) = audio::clips();
    initialize(&store, &request, &source).await?;
    let mut plan = prepare(&store, &request).await?;
    finish(&store, &mut plan, 0, &source, "old").await?;
    let first = &plan.resolved.nodes[&id];
    let mut changed = plan.graph.nodes[&id].clone();
    changed.op_hash = "transcribe-v2".into();
    let head = store.head("main")?;
    let git = GitRun {
        run_id: "mislabeled".into(),
        git_sha: tl_core::digest("git-fixture", ["mislabeled"])[..40].into(),
        ..Default::default()
    };
    store.begin_run(&head, &git, head.expected.clone(), None)?;
    let mut manifest = CommitManifest {
        git,
        branch: head.branch.clone(),
        parent: head.expected.clone(),
        eviction_epoch: head.eviction_epoch,
        nodes: plan.resolved.nodes.clone(),
        targets: plan.targets.clone(),
        ops: Map::from([(id.clone(), changed.op_hash.clone())]),
        keep_map: Map::from([(changed.op_hash.clone(), first.canonical_op_hash.clone())]),
        status: "complete".into(),
        ..Default::default()
    };
    let result = store.publish(head.clone(), manifest.clone()).await;
    assert_eq!(result, Err(Error::PlanStale), "changed executable accepted prior seal");
    assert_eq!(store.head("main")?, head);
    let output = first.tables[""].root.clone().unwrap();
    let proof = store.seal(&changed, &first.snapshot_hash, Map::from([(String::new(), output)]), 3)?;
    assert_ne!(Some(&proof.execution), first.execution.as_ref(), "two executable hashes shared a seal");
    manifest.nodes.get_mut(&id).unwrap().execution = Some(proof.execution);
    assert!(matches!(store.publish(head, manifest).await?, Publication::Advanced(_)));
    Ok(())
}
