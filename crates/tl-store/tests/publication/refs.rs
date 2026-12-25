use super::*;
use tl_store::RefCursor;

#[tokio::test]
async fn browse_failures_separately_from_data_refs() -> Result<()> {
    let (_root, s) = store();
    let id = source(&s).await?;
    let head = s.head("main")?;
    let from = head.expected.clone().unwrap();
    for branch in ["alpha", "failed", "failed.", "failed0", "zzz"] {
        s.edit_ref(RefEdit::Branch { head: s.head(branch)?, from: from.clone() }).await?;
    }
    let names = |s: &Store<Local>| -> Result<Vec<String>> {
        let mut cursor = RefCursor::default();
        let result = s.refs(&mut cursor)?.unwrap().into_keys().collect();
        assert!(s.refs(&mut cursor)?.is_none());
        Ok(result)
    };
    let before = s.stats().queries;
    assert_eq!(names(&s)?, ["alpha", "failed", "failed.", "failed0", "main", "zzz"]);
    let cost = s.stats().queries - before;
    for i in 0..132 {
        let mut m = proposal(&s, &id, &format!("job-{i:03}"))?;
        m.status = match i {
            130 => "partial",
            131 => "cancelled",
            _ => "failed",
        }
        .into();
        assert!(matches!(s.publish(head.clone(), m).await?, Publication::FailedRef { .. }));
    }
    let before = s.stats().queries;
    assert_eq!(names(&s)?.len(), 6);
    assert_eq!(s.stats().queries - before, cost);
    let traffic = s.traffic().requests;
    let page = |branch, prefix, cursor| s.failures(branch, prefix, cursor, |m, _| (m.git.run_id, m.status));
    let first = page("main", "", None)?;
    assert_eq!(first.latest, Some(("job-130".into(), "partial".into())));
    assert_eq!(first.entries.len(), 16);
    let cursor = first.next.clone().unwrap();
    let mut ids = Set::new();
    let mut current = first;
    loop {
        for (run, _) in current.latest.into_iter().chain(current.entries) {
            assert!(ids.insert(run));
        }
        let Some(next) = current.next else { break };
        current = page("main", "", Some(next))?;
    }
    assert_eq!(ids.len(), 132);
    assert_eq!(
        page("main", "job-13", None)?.entries,
        [("job-130".into(), "partial".into()), ("job-131".into(), "cancelled".into())]
    );
    assert!(page("zzz", "", None)?.entries.is_empty());
    assert!(matches!(page("zzz", "", Some(cursor.clone())), Err(Error::PlanStale)));
    assert!(matches!(page("main", "job-", Some(cursor.clone())), Err(Error::PlanStale)));
    assert_eq!(traffic, s.traffic().requests);
    s.edit_ref(RefEdit::Branch { head: s.head("new")?, from }).await?;
    assert!(matches!(page("main", "", Some(cursor)), Err(Error::PlanStale)));
    Ok(())
}

#[tokio::test]
async fn stale_listing_rejects_mixed_pages_and_tombstones() -> Result<()> {
    let (_root, s) = store();
    source(&s).await?;
    let from = s.head("main")?.expected.unwrap();
    for i in 0..132 {
        let head = s.head(&format!("b/{i:03}"))?;
        s.edit_ref(RefEdit::Branch { head, from: from.clone() }).await?;
    }
    let mut list = RefCursor::default();
    let first = s.refs(&mut list)?.unwrap();
    assert_eq!(first.len(), 128);
    let name = "b/000";
    let stale = s.head(name)?;
    s.edit_ref(RefEdit::Delete { head: stale.clone() }).await?;
    s.edit_ref(RefEdit::Branch { head: s.head(name)?, from }).await?;
    assert!(matches!(s.refs(&mut list), Err(Error::PlanStale)));
    assert_eq!(s.edit_ref(RefEdit::Delete { head: stale }).await, Err(Error::PlanStale));
    for name in first.keys() {
        s.edit_ref(RefEdit::Delete { head: s.head(name)? }).await?;
    }
    let mut list = RefCursor::default();
    assert!(s.refs(&mut list)?.unwrap().is_empty());
    assert_eq!(s.refs(&mut list)?.unwrap().len(), 5);
    assert!(s.refs(&mut list)?.is_none());
    Ok(())
}

#[tokio::test]
async fn reset_requires_strict_ancestry_and_live_data() -> Result<()> {
    let (root, s) = store();
    let (fs, mut owner) = Local::open(root.path().join("objects"), 4, 128 << 20)?;
    let id = source(&s).await?;
    let start = s.head("main")?.expected.unwrap();
    let original = s.history().snapshot("main")?.nodes[&id].tables[""].root.clone().unwrap();
    let objects = fs.list("", None, 8).await?;
    assert!(!objects.is_empty());
    let tip = s.history().put_source(&s.head("main")?, &id, &original)?;
    let reset = |to: String| RefEdit::Reset { head: s.head("main").unwrap(), to };
    assert!(s.edit_ref(reset(tip.clone())).await.is_err());
    let stale = reset(start.clone());
    owner.delete(&objects).await?;
    let mut scan = s.scan(Scan { root: &original.content, projection: &[0], schema: &schema() });
    assert!(scan.try_next().await.is_err());
    drop(scan);
    assert_eq!(s.edit_ref(stale).await, Err(Error::PlanStale));
    let before = s.traffic().requests;
    assert!(matches!(s.edit_ref(reset(start.clone())).await, Err(Error::VersionGone(_))));
    assert_eq!(s.head("main")?.expected.as_ref(), Some(&tip));
    assert_eq!(s.traffic().requests, before);
    s.tables().ingest(&id, &schema(), &batch(vec![1, 2], vec![3, 4])).await?;
    s.edit_ref(reset(start.clone())).await?;
    assert_eq!(s.head("main")?.expected, Some(start));
    assert!(s.edit_ref(reset(tip)).await.is_err());
    Ok(())
}

#[tokio::test]
async fn build_progress_survives_owner_loss_without_advancing_the_branch() -> Result<()> {
    use tl_run::ArtifactId;
    let (root, s) = store();
    let id = source(&s).await?;
    let head = s.head("main")?;
    let before = s.traffic().requests;
    for run in ["issued", "built", "refused", "moved"] {
        s.begin_run(&head, &git(run), None, Some(("hash", 7)))?;
        let mut wrong = head.clone();
        wrong.generation += 1;
        assert!(matches!(s.grant_build(&wrong, run), Err(Error::PlanStale)));
        let grant = s.grant_build(&head, run)?;
        let manifest = CommitManifest {
            git: git(run),
            branch: head.branch.clone(),
            parent: head.expected.clone(),
            status: "complete".into(),
            nodes: s.history().snapshot("main")?.nodes,
            targets: vec![TargetPort { node: id.clone(), port: None }],
            eviction_epoch: head.eviction_epoch,
            ..Default::default()
        };
        let rejected = s.publish(head.clone(), manifest.clone()).await.unwrap_err();
        assert!(rejected.to_string().contains("outstanding writes"));
        let built = |epoch| {
            assert_eq!(epoch, head.eviction_epoch);
            Ok(ArtifactId("binary".into()))
        };
        match run {
            "issued" => drop(grant),
            "built" => assert_eq!(grant.accept(built)?.0, "binary"),
            "refused" => {
                assert_eq!(grant.accept(|_| Err(Error::PlanStale)), Err(Error::PlanStale));
                let rejected = s.publish(head.clone(), manifest).await.unwrap_err();
                assert!(rejected.to_string().contains("outstanding writes"));
            }
            _ => {
                s.edit_ref(RefEdit::Delete { head: head.clone() }).await?;
                s.edit_ref(RefEdit::Branch { head: s.head("main")?, from: head.expected.clone().unwrap() })
                    .await?;
                assert_eq!(grant.accept(built), Err(Error::PlanStale));
            }
        }
    }
    assert_eq!(s.traffic().requests, before);
    drop(s);
    let (objects, _) = Local::open(root.path().join("objects"), 4, 128 << 20)?;
    let owner = Store::open(root.path().join("catalog"), objects)?;
    assert_eq!(owner.recover_local_runs()?, 4);
    assert_eq!(owner.recover_local_runs()?, 0);
    assert_eq!(owner.head("main")?.expected, head.expected);
    for (run, sequence) in [("issued", 2), ("built", 3), ("refused", 2), ("moved", 2)] {
        let (_, outcome) = owner.run_outcome(run)?;
        let stats = outcome.stats.unwrap();
        assert_eq!(outcome.status, "failed");
        assert_eq!((stats.leases, stats.sequence, stats.completed_rows, stats.cached), (1, sequence, 0, 7));
    }
    Ok(())
}

#[tokio::test]
async fn expiry_removes_only_retry_refs_and_invalidates_admission_epoch() -> Result<()> {
    async fn inspected_errors(s: &Store<Local>) -> Result<usize> {
        let snapshot = std::sync::Arc::new(s.history().read_branch("main")?);
        let mut access = s.clone().query_access(snapshot, &Default::default())?;
        let (_, tables) = s.history().grant_system(&mut access, vec!["errors"], Some("main"))?;
        let (root, schema) = &tables["errors"];
        let rows = access.scan(Scan { root, schema, projection: &[0] }).try_collect::<Vec<_>>().await?;
        Ok(rows.iter().map(|b| b.num_rows()).sum())
    }
    let (root, s) = store();
    let id = source(&s).await?;
    let head = s.head("main")?;
    let mut m = proposal(&s, &id, "old")?;
    m.status = "failed".into();
    m.stats = Some(tl_owner::RunStats { error: Some(Error::PlanStale), ..Default::default() });
    let result = s.publish(head.clone(), m).await?;
    let Publication::FailedRef { commit, .. } = &result else { panic!("failed run was published") };
    assert!(matches!(
        s.edit_ref(RefEdit::Branch { head: s.head("ghost")?, from: commit.clone() }).await,
        Err(Error::VersionGone(_))
    ));
    assert!(matches!(
        s.compare(["main", commit], |_| panic!("failed source exposed"), |_, _, _, _| Ok(())),
        Err(Error::VersionGone(_))
    ));
    let mut recent = proposal(&s, &id, "recent")?;
    recent.status = "cancelled".into();
    recent.created_at = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    s.publish(head.clone(), recent).await?;
    let page = || s.failures("main", "", None, |m, _| m.git.run_id);
    assert_eq!(page()?.latest.as_deref(), Some("old"));
    fn held(_: &String, _: &tl_run::GitRevision) -> Result<()> {
        panic!("premature Git release")
    }
    assert_eq!(s.collector().expire_failures(&s.collector().gc_policy(None)?, false, held)?, 0);
    let policy =
        s.collector().gc_policy(Some(tl_run::GcPolicy { keep_failed: Some(0), ..Default::default() }))?;
    assert_eq!(s.collector().expire_failures(&policy, true, held)?, 1);
    assert_eq!(inspected_errors(&s).await?, 1);
    let snapshot = s.history().read_version("main")?;
    assert!(s.collector().expire_failures(&policy, false, held).is_err());
    drop(snapshot);
    assert_eq!(s.head("main")?, head);
    assert_eq!(
        s.collector().expire_failures(&policy, false, |_, _| Err(Error::PlanStale)),
        Err(Error::PlanStale)
    );
    assert_eq!(s.head("main")?.eviction_epoch, head.eviction_epoch + 1);
    assert_eq!(inspected_errors(&s).await?, 0);
    assert_eq!(s.run_outcome("old")?.0, result);
    assert!(s.failed_run("main", Some("old")).is_err());
    assert!(page()?.latest.is_none());
    assert_eq!(page()?.entries, ["recent"]);
    drop(s);
    let (objects, _) = Local::open(root.path().join("objects"), 4, 128 << 20)?;
    let s = Store::open(root.path().join("catalog"), objects)?;
    let pin = s.pin(&s.history().read_version("main")?, head.expected.unwrap(), &[])?;
    assert_eq!(s.collector().expire_failures(&policy, false, held)?, 0);
    s.unpin(&pin.id)?;
    let mut released = Vec::new();
    assert_eq!(
        s.collector().expire_failures(&policy, false, |run, sha| {
            assert_eq!(sha.as_str(), git(run).git_sha);
            released.push(run.clone());
            Ok(())
        })?,
        0
    );
    assert_eq!(released, ["old"]);
    assert_eq!(s.collector().expire_failures(&policy, false, held)?, 0);
    Ok(())
}

#[tokio::test]
async fn individual_assignment_history_survives_multiple_pages() -> Result<()> {
    use tl_store::SignedReads;
    use tl_work::{CallInfo, TelemetrySnapshot};
    let (_root, store) = store();
    let op = source(&store).await?;
    let mut manifest = proposal(&store, &op, "split-job")?;
    let mut stats = tl_owner::RunStats::default();
    let mut expected = Set::new();
    for i in 0..4099 {
        let id = tl_core::digest("part", [i.to_string()]);
        expected.insert(id.clone());
        let call = CallInfo {
            id,
            worker: tl_core::digest("worker", [(i % 2).to_string()]),
            key: tl_core::digest("execution", [i.to_string()]),
            op_hash: tl_core::digest("op", ["leaf"]),
            attempt: 1,
            rows_in: None,
            error_type: None,
            whole: false,
        };
        let mut metrics = TelemetrySnapshot { rows: 1, ..Default::default() };
        store.record_call(&mut stats.call_history, &manifest.git.run_id, &op, call, &mut metrics)?;
    }
    manifest.stats = Some(stats);
    manifest.metrics.insert(op, TelemetrySnapshot { rows: 4099, ..Default::default() });
    store.publish(store.head("main")?, manifest).await?;
    let snapshot = std::sync::Arc::new(store.history().read_branch("main")?);
    let mut access = store.clone().query_access(snapshot, &Set::new())?;
    let (_, tables) = store.history().grant_system(&mut access, vec!["calls"], None)?;
    let (root, schema) = &tables["calls"];
    let scan = || Scan { root, schema, projection: &[0] };
    let grants = access.signed()?;
    let encoded = serde_json::to_vec(&grants).unwrap();
    assert!(encoded.len() < 1024);
    let observed = tl_pack::Observed::default();
    let mut joined: tl_pack::QueryGrants = serde_json::from_slice(&encoded).unwrap();
    assert!(joined.scan(scan(), &observed).try_next().await.is_err());
    let (mut owner, bytes) = grants.reads.catalog_file()?.unwrap();
    assert!(bytes > 1 << 20);
    assert!(joined.attach_catalog(tempfile::tempfile().unwrap()).is_err());
    let mut file = tempfile::tempfile().unwrap();
    assert_eq!(std::io::copy(&mut owner, &mut file).unwrap(), bytes);
    joined.attach_catalog(file)?;
    let (left, right) = futures::try_join!(
        joined.scan(scan(), &observed).try_collect::<Vec<_>>(),
        joined.scan(scan(), &observed).try_collect::<Vec<_>>()
    )?;
    for pages in [access.scan(scan()).try_collect::<Vec<_>>().await?, left, right] {
        let mut actual = Set::new();
        for batch in pages {
            let ids = batch.column(0).as_any().downcast_ref::<arrow_array::StringArray>().unwrap();
            for id in ids {
                assert!(actual.insert(id.unwrap().to_string()));
            }
        }
        assert_eq!(actual, expected);
    }
    Ok(())
}

#[tokio::test]
async fn errors_table_splits_the_worker_traceback() -> Result<()> {
    use arrow_array::{Array, StringArray};
    let (_root, s) = store();
    let id = source(&s).await?;
    let head = s.head("main")?;
    let mut m = proposal(&s, &id, "python")?;
    m.status = "failed".into();
    // The exact text `tensorlane/_diagnostic.py` writes for a Python error.
    let message = "ValueError: bad clip\nTraceback (most recent call last):\n  ops.py:3 in decode\n  codec.py:9 in read";
    m.stats = Some(tl_owner::RunStats { error: Some(Error::Call(message.into())), ..Default::default() });
    s.publish(head, m).await?;
    let snapshot = std::sync::Arc::new(s.history().read_branch("main")?);
    let mut access = s.clone().query_access(snapshot, &Default::default())?;
    let (_, tables) = s.history().grant_system(&mut access, vec!["errors"], Some("main"))?;
    let (root, schema) = &tables["errors"];
    let column = |name: &str| schema.iter().position(|f| f.name == name).unwrap();
    let projection = [column("message"), column("traceback")];
    let rows = access.scan(Scan { root, schema, projection: &projection }).try_collect::<Vec<_>>().await?;
    let text = |i: usize| rows[0].column(i).as_any().downcast_ref::<StringArray>().unwrap().clone();
    assert_eq!((text(0).len(), text(0).value(0)), (1, "ValueError: bad clip"));
    assert_eq!(text(1).value(0), "  ops.py:3 in decode\n  codec.py:9 in read");
    Ok(())
}

#[tokio::test]
async fn unknown_reference_names_the_missing_ref() -> Result<()> {
    // A historical read like `variants@"p3_full_60"` on a fresh store.
    let (_root, s) = store();
    source(&s).await?;
    let message = "VersionGone: no published branch or commit p3_full_60";
    assert_eq!(s.history().snapshot("p3_full_60").err().map(|e| e.to_string()).as_deref(), Some(message));
    assert_eq!(s.history().read_version("p3_full_60").err().map(|e| e.to_string()).as_deref(), Some(message));
    Ok(())
}
