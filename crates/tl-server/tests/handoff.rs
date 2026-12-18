use tl_coord::Provenance;
use tl_run::{GitRevision, GitRun};

#[test]
fn protected_publication_checks_both_local_and_promoted_sources() {
    let revision = GitRevision::parse(&"a".repeat(40)).unwrap();
    let mut tip = GitRun { git_sha: revision.as_str().into(), ..Default::default() };
    let mut submission = Provenance {
        reference: "main",
        revision: &revision,
        dirty_worktree: false,
        deps_overridden: false,
        locks_current: true,
        promoted_tip: None,
    };
    assert!(submission.clean());
    submission.deps_overridden = true;
    assert!(!submission.clean());
    submission.deps_overridden = false;
    submission.dirty_worktree = true;
    assert!(!submission.clean());
    submission.dirty_worktree = false;
    submission.locks_current = false;
    assert!(!submission.clean());
    submission.locks_current = true;
    let clean = |tip: &GitRun| Provenance { promoted_tip: Some(tip), ..submission }.clean();
    assert!(clean(&tip));
    tip.dirty_worktree = true;
    assert!(!clean(&tip));
    tip.dirty_worktree = false;
    tip.deps_overridden = true;
    assert!(!clean(&tip));
    tip.deps_overridden = false;
    tip.git_sha = "b".repeat(40);
    assert!(!clean(&tip));
}
