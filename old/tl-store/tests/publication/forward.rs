//! In-store fast-forward (`tl branch NAME --fast-forward REF`): one fenced
//! compare-and-swap on the head, only to a complete descendant.
use super::*;
use tl_run::CommitId;

/// Publish one complete commit on `branch` and return its ID.
async fn publish_on(s: &Store<Local>, branch: &str, id: &LineageId, run: &str) -> Result<CommitId> {
    let head = s.head(branch)?;
    let git = git(run);
    s.begin_run(&head, &git, head.expected.clone(), None)?;
    let manifest = CommitManifest {
        nodes: s.history().snapshot(branch)?.nodes,
        targets: vec![TargetPort { node: id.clone(), port: None }],
        git,
        parent: head.expected.clone(),
        eviction_epoch: head.eviction_epoch,
        branch: branch.into(),
        status: "complete".into(),
        ..Default::default()
    };
    match s.publish(head, manifest).await? {
        Publication::Advanced(commit) => Ok(commit),
        Publication::FailedRef { .. } => panic!("fixture publication failed"),
    }
}

/// `main` at the source commit, `exp` two complete commits `first` and
/// `tip` ahead of it.
async fn fixture(s: &Store<Local>) -> Result<(LineageId, CommitId, CommitId, CommitId)> {
    let id = source(s).await?;
    let base = s.head("main")?.expected.unwrap();
    s.edit_ref(RefEdit::Branch { head: s.head("exp")?, from: base.clone() }).await?;
    let first = publish_on(s, "exp", &id, "exp-1").await?;
    let tip = publish_on(s, "exp", &id, "exp-2").await?;
    Ok((id, base, first, tip))
}

#[tokio::test]
async fn fast_forward_moves_only_to_a_descendant() -> Result<()> {
    let (_root, s) = store();
    let (id, _, first, tip) = fixture(&s).await?;
    let before = s.head("main")?;
    s.promote(&before, &tip, true, true)?;
    let after = s.head("main")?;
    assert_eq!(after.expected.as_ref(), Some(&tip));
    assert_eq!(after.generation, before.generation + 1);
    // Repeating it after a lost reply is a success that writes nothing.
    s.promote(&after, &tip, true, true)?;
    assert!(s.head("main")? == after);
    // Backwards is a reset, not a fast-forward.
    let backwards = s.promote(&after, &first, true, true).unwrap_err().to_string();
    assert!(backwards.contains(&format!("main head {tip} is not an ancestor of {first}")), "{backwards}");

    // Diverged heads: neither is an ancestor of the other.
    let side = publish_on(&s, "main", &id, "main-1").await?;
    let next = publish_on(&s, "exp", &id, "exp-3").await?;
    let diverged = s.promote(&s.head("main")?, &next, true, true).unwrap_err().to_string();
    assert!(diverged.contains(&format!("main head {side} is not an ancestor of {next}")), "{diverged}");
    assert_eq!(s.head("main")?.expected, Some(side));
    Ok(())
}

#[tokio::test]
async fn fast_forward_fails_when_the_head_moved_meanwhile() -> Result<()> {
    let (_root, s) = store();
    let (id, _, _, tip) = fixture(&s).await?;
    let stale = s.head("main")?;
    // A concurrent writer publishes first. Its commit must survive.
    let moved = publish_on(&s, "main", &id, "main-1").await?;
    assert_eq!(s.promote(&stale, &tip, true, true), Err(Error::PlanStale));
    assert_eq!(s.head("main")?.expected, Some(moved.clone()));
    // A head that moved away and back still carries a new generation.
    let away = s.head("main")?;
    s.edit_ref(RefEdit::Reset { head: s.head("main")?, to: stale.expected.clone().unwrap() }).await?;
    s.promote(&s.head("main")?, &moved, true, true)?;
    assert_eq!(s.head("main")?.expected, away.expected);
    assert_eq!(s.promote(&away, &tip, true, true), Err(Error::PlanStale));
    Ok(())
}

#[tokio::test]
async fn protected_branches_take_only_clean_revisions() -> Result<()> {
    let (_root, s) = store();
    let (_, base, _, tip) = fixture(&s).await?;
    let protect = ["main".to_owned()].into_iter().collect();
    s.collector().gc_policy(Some(tl_run::GcPolicy { protect_branches: protect, ..Default::default() }))?;
    let head = s.head("main")?;
    let refused = s.promote(&head, &tip, false, true);
    assert!(matches!(refused, Err(Error::PermissionDenied(_))), "{refused:?}");
    assert_eq!(s.head("main")?.expected, Some(base));
    s.promote(&head, &tip, true, true)?;
    assert_eq!(s.head("main")?.expected, Some(tip));
    Ok(())
}
