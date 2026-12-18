use super::*;
use tl_store::RefCursor;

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
    let original = s.snapshot("main")?.nodes[&id].tables[""].root.clone().unwrap();
    let objects = fs.list("", None, 8).await?;
    assert!(!objects.is_empty());
    let tip = s.put_source(&s.head("main")?, &id, &original)?;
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
    s.ingest(&id, &schema(), &batch(vec![1, 2], vec![3, 4])).await?;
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
            nodes: s.snapshot("main")?.nodes,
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
