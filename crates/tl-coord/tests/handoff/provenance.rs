use tl_coord::Provenance;
use tl_run::GitRevision;

#[test]
fn only_compile_the_verified_commit() -> tl_core::Result<()> {
    use std::cell::RefCell;
    use tl_coord::SourcePolicy;
    use tl_core::{Error, Map, Result};
    use tl_graph::Compilation;
    use tl_repo::{Dependency, Repository};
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

    impl Project<'_> {
        fn compile(&mut self, snapshot: &dyn Vfs) -> Result<Compilation> {
            self.0.borrow_mut().push("compile");
            assert_eq!(snapshot.text("revision")?, "a".repeat(40));
            Ok(Compilation { graph: Default::default(), names: Default::default() })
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
        let snapshot = policy.verified_snapshot(source, &Project(&log), &Map::new())?;
        Project(&log).compile(&snapshot)
    };
    assert!(matches!(compile(true), Err(Error::PermissionDenied(_))));
    assert_eq!(log.take(), ["verify"]);
    compile(false)?;
    assert_eq!(log.take(), ["verify", "open", "compile"]);
    Ok(())
}
