//! Atomic full hits still have all run, revision, receipt and ref constraints.
use super::*;
use tl_catalog::NodePlanState;

fn reuse(store: &Store<Local>, id: &LineageId, name: &str) -> Result<CommitManifest> {
    let head = store.head("main")?;
    let mut nodes = store.history().snapshot("main")?.nodes;
    nodes.get_mut(id).unwrap().state = NodePlanState::Cached;
    Ok(CommitManifest {
        nodes,
        targets: vec![TargetPort { node: id.clone(), port: None }],
        git: git(name),
        branch: head.branch,
        parent: head.expected,
        eviction_epoch: head.eviction_epoch,
        status: "complete".into(),
        ..Default::default()
    })
}

#[tokio::test]
async fn cached_publication_replays_the_same_ack_and_rejects_rebinding() -> Result<()> {
    let (_root, store) = store();
    let id = source(&store).await?;
    let head = store.head("main")?;
    let run = reuse(&store, &id, "hit")?;
    let requests = store.traffic().requests;
    let submit = |manifest| store.publish_cached(head.clone(), head.expected.clone(), manifest, None);
    let writes = store.stats().writes;
    let result = submit(run.clone())?;
    assert_eq!(store.stats().writes, writes + 1);
    let first = store.head("main")?;
    assert_eq!(result, Publication::Advanced(first.expected.clone().unwrap()));
    assert_eq!(submit(run.clone())?, result);
    assert_eq!(store.run_outcome("hit")?.0, result);
    assert_eq!(store.publish_cached(head.clone(), None, run.clone(), None), Err(Error::PlanStale));
    let mut changed = run.clone();
    changed.git.run_message = "other".into();
    assert_eq!(submit(changed), Err(Error::PlanStale));
    let mut duplicate = reuse(&store, &id, "other")?;
    duplicate.git.git_sha = run.git.git_sha;
    assert!(store.publish_cached(first.clone(), first.expected.clone(), duplicate, None).is_err());
    assert_eq!(store.head("main")?, first);
    assert_eq!(store.latest_run("main")?, "hit");
    assert_eq!(store.traffic().requests, requests);
    Ok(())
}

#[tokio::test]
async fn a_full_hit_cannot_consume_a_live_run_or_install_unverified_nodes() -> Result<()> {
    let (_root, store) = store();
    let id = source(&store).await?;
    let head = store.head("main")?;
    let submit = |run| store.publish_cached(head.clone(), head.expected.clone(), run, None);
    let registered = proposal(&store, &id, "active")?;
    let current = reuse(&store, &id, "active")?;
    assert_eq!(submit(current), Err(Error::PlanStale));
    let run = reuse(&store, &id, "other")?;
    let mut compute = run.clone();
    compute.nodes.get_mut(&id).unwrap().state = NodePlanState::Completed;
    assert!(submit(compute).unwrap_err().to_string().contains("non-cached"));
    let mut forged = run.clone();
    forged.nodes.get_mut(&id).unwrap().snapshot_hash = "unverified".into();
    assert!(submit(forged).is_err());
    let mut missing = run.clone();
    missing.nodes.clear();
    assert!(submit(missing).is_err());
    assert_eq!(store.head("main")?, head);
    assert!(store.run_outcome("other").is_err());
    assert_eq!(store.latest_run("main")?, "active");
    assert!(matches!(store.publish(head.clone(), registered).await?, Publication::Advanced(_)));
    let advanced = store.head("main")?;
    assert!(matches!(submit(run)?, Publication::FailedRef { head_changed: true, .. }));
    assert_eq!(store.head("main")?, advanced);
    assert_eq!(store.history().snapshot("failed/other")?.status, "failed");
    assert_eq!(store.latest_run("main")?, "other");
    Ok(())
}
