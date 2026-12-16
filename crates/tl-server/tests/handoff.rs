use tl_run::{GitRevision, GitRun};
use tl_server::Provenance;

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

#[test]
fn only_compile_the_verified_commit() -> tl_core::Result<()> {
    use std::cell::RefCell;
    use tl_core::{Error, Map, Result};
    use tl_graph::{DesiredGraph, SourceMap};
    use tl_repo::{Dependency, Repository};
    use tl_server::{CompilerHook, SourcePolicy};
    use tl_source::{InMemoryVfs, Vfs};

    struct Project<'a>(&'a RefCell<Vec<&'static str>>);

    impl SourcePolicy for Project<'_> {
        fn verify(&self, source: Provenance<'_>) -> Result<()> {
            self.0.borrow_mut().push("verify");
            source.clean().then_some(()).ok_or_else(|| Error::PermissionDenied("dirty".into()))
        }
    }

    impl Repository for Project<'_> {
        type Snapshot = InMemoryVfs;
        fn working_tree(&self, _: &Map<String, Dependency>) -> Result<Self::Snapshot> {
            panic!("a hosted run must read the commit")
        }
        fn at_commit(&self, revision: &GitRevision, _: &Map<String, Dependency>) -> Result<Self::Snapshot> {
            self.0.borrow_mut().push("open");
            let mut snapshot = InMemoryVfs::default();
            snapshot.add("revision", revision.as_str());
            Ok(snapshot)
        }
    }

    impl CompilerHook for Project<'_> {
        fn compile(&mut self, snapshot: &dyn Vfs) -> Result<(DesiredGraph, SourceMap)> {
            self.0.borrow_mut().push("compile");
            assert_eq!(snapshot.text("revision")?, "a".repeat(40));
            Ok((DesiredGraph::default(), SourceMap::default()))
        }
    }

    let log = RefCell::new(Vec::new());
    let policy = Project(&log);
    let revision = GitRevision::parse(&"a".repeat(40))?;
    let compile = |dirty_worktree| {
        let source = Provenance {
            reference: "main",
            revision: &revision,
            dirty_worktree,
            deps_overridden: false,
            locks_current: true,
            promoted_tip: None,
        };
        policy.compile_at(source, &Project(&log), &Map::new(), &mut Project(&log))
    };
    assert!(matches!(compile(true), Err(Error::PermissionDenied(_))));
    assert_eq!(log.take(), ["verify"]);
    compile(false)?;
    assert_eq!(log.take(), ["verify", "open", "compile"]);
    Ok(())
}
