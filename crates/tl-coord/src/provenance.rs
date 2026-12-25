use tl_core::{Map, Result};
use tl_repo::{Dependency, Repository};
use tl_run::{GitRevision, GitRun};

pub struct Provenance<'a> {
    pub reference: &'a str,
    pub revision: &'a GitRevision,
    pub dirty_worktree: bool,
    pub deps_overridden: bool,
    pub locks_current: bool,
    pub promoted_tip: Option<&'a GitRun>,
}

impl Provenance<'_> {
    /// Use for protected refs after resolving the actual revision and locks.
    pub fn clean(&self) -> bool {
        self.locks_current
            && !self.dirty_worktree
            && !self.deps_overridden
            && self.promoted_tip.is_none_or(|tip| {
                !tip.dirty_worktree && !tip.deps_overridden && tip.git_sha == self.revision.as_str()
            })
    }
}

/// The owner applies the installed policy to the exact commit before opening source.
pub trait SourcePolicy {
    fn verify(&self, source: Provenance<'_>) -> Result<()>;

    fn verified_snapshot<R: Repository>(
        &self,
        source: Provenance<'_>,
        repo: &R,
        dependencies: &Map<String, Dependency>,
    ) -> Result<R::Snapshot> {
        let revision = source.revision;
        self.verify(source)?;
        repo.at_commit(revision, dependencies)
    }
}
