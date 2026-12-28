use super::*;
use tl_core::Error;
use tl_store::{RefEdit, References, Retirement};

#[tokio::test]
async fn expired_git_release_waits_for_the_backup_watermark() -> Result<()> {
    use tl_repo::{Capture, GitRepository, Repository, RunHistory};
    let (root, store) = catalog();
    let dir = root.path().join("checkout");
    assert!(std::process::Command::new("git").args(["init", "-q"]).arg(&dir).status().unwrap().success());
    crate::write_source(&dir, "pipeline.tlane", "let source=[1]");
    let mut repo = GitRepository::open(&dir)?;
    let snapshot = repo.working_tree(&Default::default())?;
    let git = repo.capture(
        &snapshot,
        Capture { run: "expired".into(), message: "old failed run".into(), deps_overridden: false },
    )?;
    let sha = tl_run::GitRevision::parse(&git.git_sha)?;
    repo.protect("retained", &sha)?;
    let head = store.head("main")?;
    store.begin_run(&head, &git, None, None)?;
    // created_at stays 0, so the failure is older than the one-hour grace floor.
    let eviction_epoch = head.eviction_epoch;
    let (branch, status) = ("main".into(), "failed".into());
    let failed = CommitManifest { branch, git, status, eviction_epoch, ..Default::default() };
    store.publish(head, failed).await?;
    let policy =
        store.collector().gc_policy(Some(tl_run::GcPolicy { keep_failed: Some(0), ..Default::default() }))?;
    let collect = |repo: &mut GitRepository, preview| {
        store.collector().expire_failures(&policy, preview, |run, sha| repo.release(run, sha))
    };
    assert_eq!(collect(&mut repo, true)?, 1);
    assert!(collect(&mut repo, false).unwrap_err().to_string().contains("backup"));
    assert_eq!(repo.run("expired")?.git_sha, sha.as_str());
    repo.unprotect("retained", &sha)?;
    assert_eq!(collect(&mut repo, false)?, 0);
    assert!(repo.run("expired").is_err());
    assert_eq!(store.run_outcome("expired")?.1.git.git_sha, sha.as_str());
    Ok(())
}

#[tokio::test]
async fn tags_protect_exact_published_roots_across_reopen_and_release_independently() -> Result<()> {
    let (root, s) = catalog();
    let (req, source, id) = audio::clips();
    initialize(&s, &req, &source).await?;
    let mut p = prepare(&s, &req).await?;
    finish(&s, &mut p, 0, &source, "a").await?;
    let first = p.resolved.nodes[&id].execution.clone().unwrap();
    publish(&s, p, "initial").await?;
    let revision = s.head("main")?.expected.unwrap();
    let before = s.traffic().requests;
    assert!(s.tag_run("bad", "initial", "wrong-commit").is_err());
    s.tag_run("baseline", "initial", &revision)?;
    let (old, pins) = s.tags(None)?;
    assert_eq!(pins.len(), 1);
    assert_eq!(pins[0].commit, revision);
    assert!(s.tag_run("baseline", "initial", &revision).is_err());
    s.tag_run("v1", "initial", &revision)?;
    assert!(s.tags(Some(("baseline", &old))).is_err());
    assert!(s.remove_tag("baseline", &revision, &old).is_err());
    assert!(s.edit_ref(RefEdit::Unpin(pins[0].id.clone())).await.is_err());
    assert_eq!(s.traffic().requests, before);
    replace(&s, &source, 0, "new").await?;
    let mut p = prepare(&s, &req).await?;
    finish(&s, &mut p, 0, &source, "b").await?;
    let later = p.resolved.nodes[&id].execution.clone().unwrap();
    assert_ne!(first, later);
    publish(&s, p, "later").await?;
    let next = s.head("main")?.expected.unwrap();
    let (v, _) = s.tags(None)?;
    drop(s);

    let (local, _) = Local::open(root.path().join("objects"), 4, 128 << 20)?;
    let s = Store::open(root.path().join("catalog"), local)?;
    let before = s.traffic().requests;
    assert!(s.remove_tag("v1", &revision, &v).is_err());
    let epoch = s.head("main")?.eviction_epoch;
    assert!(s.collector().evict(&first, "", epoch).unwrap_err().to_string().contains("tagged run"));
    s.collector().evict(&later, "", epoch)?;
    assert!(matches!(s.tag_run("lost", "later", &next), Err(Error::VersionGone(_))));
    assert!(matches!(
        s.edit_ref(RefEdit::Branch { head: s.head("lost")?, from: next.clone() }).await,
        Err(Error::VersionGone(_))
    ));
    let epoch = s.head("main")?.eviction_epoch;
    let (v, pins) = s.tags(None)?;
    assert_eq!(pins.len(), 2);
    assert!(s.remove_tag("baseline", &next, &v).is_err());
    s.remove_tag("baseline", &revision, &v)?;
    assert!(s.collector().evict(&first, "", epoch).is_err());
    let (v, _) = s.tags(None)?;
    s.remove_tag("v1", &revision, &v)?;
    assert!(s.tags(None)?.1.is_empty());
    s.collector().evict(&first, "", epoch)?;
    assert_eq!(s.traffic().requests, before);
    Ok(())
}

#[tokio::test]
async fn scoped_pin_protects_a_published_port_after_restart() -> Result<()> {
    let (root, s) = catalog();
    let (req, source, id) = audio::clips();
    initialize(&s, &req, &source).await?;
    let mut p = prepare(&s, &req).await?;
    finish(&s, &mut p, 0, &source, "a").await?;
    let execution = p.resolved.nodes[&id].execution.clone().unwrap();
    let version = p.resolved.nodes[&id].snapshot_hash.clone();
    publish(&s, p, "initial").await?;
    let scope = [tl_graph::InputRef { node: id, port: None, column: Some(0) }];
    let pin = s.pin(&s.history().read_version("main")?, "pipeline.tlane:clips.sample".into(), &scope)?;
    assert_eq!(pin.snapshot_hash, Some(version));
    assert_eq!(pin.kind(), "column");
    let epoch = s.head("main")?.eviction_epoch;
    drop(s);
    let (local, _) = Local::open(root.path().join("objects"), 4, 128 << 20)?;
    let s = Store::open(root.path().join("catalog"), local)?;
    assert!(s.collector().evict(&execution, "", epoch).is_err());
    assert_eq!(s.unpin(&pin.id)?.id, pin.id);
    s.collector().evict(&execution, "", epoch)?;
    assert!(s.pin(&s.history().read_version("main")?, pin.path, &scope).is_err());
    Ok(())
}

#[tokio::test]
async fn stale_or_read_protected_withdrawals_never_retire_another_generation() -> Result<()> {
    for shared in [false, true] {
        let (root, s) = catalog();
        let (req, source, id) = audio::clips();
        initialize(&s, &req, &source).await?;
        let mut p = prepare(&s, &req).await?;
        let value = if shared { "b" } else { "different" };
        finish(&s, &mut p, 0, &source, value).await?;
        let key = p.resolved.nodes[&id].execution.clone().unwrap();
        publish(&s, p, "initial").await?;
        let head = s.head("main")?;
        let epoch = head.eviction_epoch;
        let (revision, (_, bytes, protected)) = s.collector().drop_candidate(&key, "", &head)?;
        assert!(!protected);
        assert_eq!(bytes == 0, shared);
        let reader = s.history().read_version("main")?;
        assert!(s.collector().withdraw(&key, "", epoch, Some((&head, revision))).is_err());
        let pin = s.pin(&reader, head.expected.clone().unwrap(), &[])?;
        drop(reader);
        assert!(s.collector().withdraw(&key, "", epoch, Some((&head, revision))).is_err());
        s.unpin(&pin.id)?;
        assert!(s.collector().withdraw(&key, "", epoch, Some((&head, revision))).is_err());
        let (revision, _) = s.collector().drop_candidate(&key, "", &head)?;
        s.collector().withdraw(&key, "", epoch, Some((&head, revision)))?;
        assert_eq!(s.retired_bytes()?, bytes);
        drop(s);
        let (local, mut deleter) = Local::open(root.path().join("objects"), 4, 128 << 20)?;
        let s = Store::open(root.path().join("catalog"), local)?;
        let mut next = prepare(&s, &req).await?;
        assert_eq!(next.stages.len(), 1);
        finish(&s, &mut next, 0, &source, value).await?;
        publish(&s, next, "restored").await?;
        assert_eq!(s.collector().sweep(&mut deleter).await?, bytes);
        assert_eq!(s.collector().sweep(&mut deleter).await?, 0);
        assert!(prepare(&s, &req).await?.stages.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn inventory_rechecks_pins_and_counts_shared_commits_once() -> Result<()> {
    let (_root, s) = catalog();
    let (req, source, id) = audio::clips();
    initialize(&s, &req, &source).await?;
    let mut first = prepare(&s, &req).await?;
    finish(&s, &mut first, 0, &source, "old").await?;
    let old = first.resolved.nodes[&id].execution.clone().unwrap();
    publish(&s, first, "old").await?;
    let commit = s.head("main")?.expected.unwrap();
    publish(&s, prepare(&s, &req).await?, "hit").await?;
    replace(&s, &source, 0, "later").await?;
    let mut second = prepare(&s, &req).await?;
    finish(&s, &mut second, 0, &source, "new").await?;
    let new = second.resolved.nodes[&id].execution.clone().unwrap();
    publish(&s, second, "new").await?;
    // The failed attempt holds the new seed, but not the replaced execution.
    let head = s.head("main")?;
    let git = GitRun { run_id: "failed".into(), git_sha: "3".repeat(40), ..Default::default() };
    s.begin_run(&head, &git, head.expected.clone(), None)?;
    let failed = CommitManifest {
        git,
        parent: head.expected.clone(),
        branch: head.branch.clone(),
        status: "failed".into(),
        eviction_epoch: head.eviction_epoch,
        ..Default::default()
    };
    s.publish(head.clone(), failed).await?;
    assert!(s.collector().evict(&new, "", head.eviction_epoch).is_err());
    let policy = s.collector().gc_policy(Some(tl_run::GcPolicy {
        eviction: tl_run::Eviction::Ttl { seconds: 3600 },
        ..Default::default()
    }))?;
    let before = s.traffic().requests;
    let mut seen = 0;
    let bytes = s.collector().collect(&policy, &Default::default(), true, |page, remaining| {
        assert!(matches!(page, [i] if i.execution == old && i.bytes > 0 && i.bytes < remaining));
        seen += 1;
        Ok(tl_gc::plan_automatic_page(&policy, u64::MAX, remaining, page)?.into_iter().map(|d| d.0).collect())
    })?;
    assert_eq!(seen, 1);
    assert_eq!(s.retired_bytes()?, 0);
    let result = s.collector().collect(&policy, &Default::default(), false, |page, _| {
        s.pin(&s.history().read_version(&commit)?, commit.clone(), &[])?;
        Ok(vec![true; page.len()])
    });
    assert!(matches!(result, Err(Error::PlanStale)));
    assert_eq!(
        s.collector().collect(&policy, &Default::default(), true, |_, _| panic!("pin not honored"))?,
        0
    );
    s.unpin(&commit)?;
    assert_eq!(
        s.collector().collect(&policy, &Default::default(), false, |page, _| Ok(vec![true; page.len()]))?,
        bytes
    );
    assert_eq!(s.retired_bytes()?, bytes);
    assert!(prepare(&s, &req).await?.stages.is_empty());
    assert_eq!(s.traffic().requests, before);
    Ok(())
}

#[tokio::test]
async fn owner_protection_applies_to_tags_branches_and_targeted_drops() -> Result<()> {
    let (_root, s) = catalog();
    let (req, source, id) = audio::clips();
    initialize(&s, &req, &source).await?;
    let mut p = prepare(&s, &req).await?;
    finish(&s, &mut p, 0, &source, "new").await?;
    let key = p.resolved.nodes[&id].execution.clone().unwrap();
    publish(&s, p, "run").await?;
    let head = s.head("main")?;
    let revision = head.expected.as_ref().unwrap();
    s.tag_run("protected", "run", revision)?;
    let (v, _) = s.tags(None)?;
    s.collector().gc_policy(Some(tl_run::GcPolicy {
        protect_tags: ["protected".into()].into(),
        ..Default::default()
    }))?;
    assert!(s.remove_tag("protected", revision, &v).is_err());
    s.collector().gc_policy(Some(tl_run::GcPolicy {
        protect_branches: ["main".into()].into(),
        ..Default::default()
    }))?;
    s.remove_tag("protected", revision, &v)?;
    assert!(s.edit_ref(RefEdit::Delete { head: head.clone() }).await.is_err());
    assert!(s.collector().drop_candidate(&key, "", &head)?.1.2);
    s.collector().gc_policy(Some(Default::default()))?;
    assert!(!s.collector().drop_candidate(&key, "", &head)?.1.2);
    Ok(())
}

#[tokio::test]
async fn an_offline_copy_protects_the_table_even_when_the_execution_is_unpinned() -> Result<()> {
    let (_root, s) = catalog();
    let (req, source, id) = audio::clips();
    initialize(&s, &req, &source).await?;
    let mut p = prepare(&s, &req).await?;
    finish(&s, &mut p, 0, &source, "offline").await?;
    let key = p.resolved.nodes[&id].execution.clone().unwrap();
    let table = p.resolved.nodes[&id].tables[""].root.as_ref().unwrap().content.clone();
    publish(&s, p, "run").await?;
    let head = s.head("main")?;
    let origin = tl_run::Origin {
        branch: "main".into(),
        store: tl_run::StoreId("other".into()),
        generation: 1,
        commit: head.expected.clone().unwrap(),
        git: tl_run::GitRevision::parse(&"1".repeat(40))?,
    };
    s.history().track("remote", &origin, Default::default())?;
    let (stale, (_, bytes, held)) = s.collector().drop_candidate(&key, "", &head)?;
    assert!(!held && bytes > 0);
    s.history().publish_pull(
        "remote/main",
        &origin.commit,
        None,
        Map::from([("pipeline.tlane:clips".into(), table)]),
        Map::new(),
        Map::new(),
    )?;
    assert!(s.collector().withdraw(&key, "", head.eviction_epoch, Some((&head, stale))).is_err());
    let (revision, (_, bytes, held)) = s.collector().drop_candidate(&key, "", &head)?;
    assert!(held && bytes == 0);
    assert!(s.collector().withdraw(&key, "", head.eviction_epoch, Some((&head, revision))).is_err());
    assert_eq!(s.retired_bytes()?, 0);
    Ok(())
}

#[tokio::test]
async fn pulled_source_seed_rechecks_lineage_root_and_current_tracking() -> Result<()> {
    let (_upstream, remote) = catalog();
    let (_local, s) = catalog();
    let (mut req, source, _) = audio::clips();
    initialize(&remote, &req, &source).await?;
    let root = input(&remote, &source)?;
    let mut origin = tl_run::Origin {
        branch: "exp/demo".into(),
        store: remote.store().clone(),
        generation: 1,
        commit: remote.head("main")?.expected.unwrap(),
        git: tl_run::GitRevision::parse(&"2".repeat(40))?,
    };
    s.history().track("team:audio", &origin, Default::default())?;
    let who = Caller::unlimited("owner", s.store().clone());
    let wrong = tl_run::Origin { store: s.store().clone(), ..origin.clone() };
    assert!(
        s.history()
            .track(
                "team:audio",
                &wrong,
                remote.history().export_seed(&remote.history().read_branch("main")?)?
            )
            .is_err()
    );
    assert_eq!(s.history().tracked_zone(&wrong)?, None);
    let long = "team:audio/exp/demo";
    let short = "team:exp/demo";
    let ids = req.base_nodes()?;
    let read = |name| s.base(&who, "training", Some(name), None, &ids);
    assert!(matches!(read(short).await, Err(Error::VersionGone(_))));
    let schema = req.graph.nodes[&source].outputs[""].clone();
    let mut fields = schema.clone();
    fields.extend(tl_graph::ROW_COLUMNS.map(|(n, t)| tl_graph::Field::new(n, t)));
    let batch =
        data(&[("value", vec!["a", "b", "c"]), ("label", vec!["x", "y", "x"]), ("_id", vec!["a", "b", "c"])]);
    let col = |i| batch.column(i).clone();
    let imported = RecordBatch::try_from_iter([
        ("value", col(0)),
        ("label", col(1)),
        ("_pos", Arc::new(arrow_array::Int64Array::from(vec![0, 1, 2])) as ArrayRef),
        ("_id", col(2)),
    ])
    .unwrap();
    let copy = s.tables().ingest(&tl_graph::LineageId("copy".into()), &fields, &imported).await?;
    let tables = Map::from([("raw".into(), copy.content)]);
    let inputs = |expected| Map::from([("raw".into(), (source.clone(), schema.clone(), expected))]);
    s.history().publish_pull(
        long,
        &origin.commit,
        None,
        tables.clone(),
        Map::new(),
        inputs("wrong".into()),
    )?;
    assert!(matches!(read(long).await, Err(Error::VersionGone(_))));
    let before = s.traffic().requests;
    s.history().publish_pull(long, &origin.commit, None, tables, Map::new(), inputs(root.content.clone()))?;
    let base = read(short).await?;
    assert_eq!(base.manifest.id, read(long).await?.manifest.id);
    assert_eq!(base.manifest.offline.as_ref().unwrap().commit, origin.commit);
    assert_eq!(base.destination, None);
    req.from_ref = Some(short.into());
    let (keys, spec) = derive_keys(&req, &base.snapshot())?;
    let (facts, inputs) = s.probe(&base, &spec).await?;
    assert_eq!(facts.sources[&source], root);
    let plan = finalize_plan(keys, &facts, &inputs, &base.pricing)?;
    assert_eq!(plan.report.cached, 1);
    assert_eq!(plan.stages.len(), 1);
    s.history().track("team:other", &origin, Default::default())?;
    assert!(read(short).await.is_err());
    origin.generation += 1;
    origin.commit = "3".repeat(64);
    s.history().track("team:audio", &origin, Default::default())?;
    assert!(read(long).await.is_err());
    assert_eq!(s.probe(&base, &spec).await?.0.sources[&source], root);
    assert_eq!(s.traffic().requests, before);
    Ok(())
}
