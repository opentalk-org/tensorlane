use super::*;

#[tokio::test]
async fn stale_payload_during_admission_closes_only_the_verified_failure() -> Result<()> {
    let (root, mut s) = store();
    let (fs, mut owner) = Local::open(root.path().join("objects"), 4, 128 << 20)?;
    let id = source(&s).await?;
    let head = s.head("main")?;
    let mut damaged = proposal(&s, &id, "lost")?;
    damaged.status = "failed".into();
    damaged.segments_root = Some("unproven".into());
    let mut stale = proposal(&s, &id, "complete")?;
    let denied = proposal(&s, &id, "revoked")?;
    let mut hit = stale.clone();
    hit.git = git("atomic");
    hit.nodes.get_mut(&id).unwrap().state = tl_catalog::NodePlanState::Cached;
    let key = damaged.nodes[&id].tables[""].root.clone().unwrap().content;
    owner.delete(&fs.list("", None, 8).await?).await?;
    assert!(s.scan(Scan { root: &key, projection: &[0], schema: &schema() }).try_next().await.is_err());
    let now = s.head("main")?;
    assert!(now.eviction_epoch > head.eviction_epoch);
    let requests = s.traffic().requests;
    assert_eq!(s.publish_cached(head.clone(), head.expected.clone(), hit, None), Err(Error::PlanStale));
    assert!(s.head("failed/atomic")?.expected.is_none());
    let mut changed = damaged.clone();
    changed.eviction_epoch = now.eviction_epoch;
    assert_eq!(s.publish(head.clone(), changed).await, Err(Error::PlanStale));
    changed = damaged.clone();
    changed.git.git_sha = "c".repeat(40);
    assert_eq!(s.publish(head.clone(), changed).await, Err(Error::PlanStale));
    assert!(s.head("failed/lost")?.expected.is_none());
    stale.nodes.get_mut(&id).unwrap().snapshot_hash = "attempted update".into();
    for manifest in [damaged, stale] {
        let run = manifest.git.run_id.clone();
        let reply = s.publish(head.clone(), manifest.clone()).await?;
        assert!(matches!(reply, Publication::FailedRef { head_changed: true, .. }));
        assert_eq!(s.publish(head.clone(), manifest).await?, reply);
        let (terminal, failure) = s.run_outcome(&run)?;
        assert_eq!(terminal, reply);
        assert_eq!(failure.status, "failed");
        assert_eq!(failure.parent, head.expected);
        assert_eq!(failure.eviction_epoch, now.eviction_epoch);
        assert!(failure.targets.is_empty() && failure.segments_root.is_none());
        let snapshot = s.history().snapshot(&format!("failed/{run}"))?;
        assert_eq!(snapshot.id, failure.id);
        assert_eq!(snapshot.nodes[&id].snapshot_hash, s.history().snapshot("main")?.nodes[&id].snapshot_hash);
        assert_eq!(s.head("main")?, now);
    }
    assert_eq!(s.traffic().requests, requests);
    s.revoke()?;
    assert_eq!(s.publish(head, denied).await, Err(Error::PlanStale));
    assert!(s.head("failed/revoked")?.expected.is_none());
    Ok(())
}
