//! Git snapshots, per-run commits, and repository transfer boundaries.
#![forbid(unsafe_code)]
use tl_core::{Hash, Map, Result};
use tl_run::{GitRevision, GitRun, RunId};
use tl_source::Vfs;

/// Mount only checked dependency snapshots. Machine-local overrides are resolved
/// by the repository adapter before the compiler sees a repository-relative VFS.
pub struct Dependency {
    pub git: String,
    pub revision: GitRevision,
}

pub trait Repository {
    type Snapshot: Vfs;
    fn working_tree(&self, dependencies: &Map<String, Dependency>) -> Result<Self::Snapshot>;
    fn at_commit(
        &self,
        revision: &GitRevision,
        dependencies: &Map<String, Dependency>,
    ) -> Result<Self::Snapshot>;
}

pub struct Capture {
    pub run: RunId,
    pub message: String,
    pub deps_overridden: bool,
}

pub trait RunHistory: Repository {
    /// Each distinct run gets a new immutable commit and `refs/tl/runs/<run>`.
    /// Retrying the same capture must resolve the original commit. Leave HEAD,
    /// the worktree and the user's index untouched.
    fn capture(&mut self, snapshot: &Self::Snapshot, request: Capture) -> Result<GitRun>;
    /// Compare the expected revision before releasing a dead run's keep-ref.
    fn release(&mut self, run: &RunId, expected: &GitRevision) -> Result<()>;
}

pub trait GitTransfer {
    fn fetch(&self, remote: &str, reference: &str) -> impl Future<Output = Result<GitRevision>> + Send;
    fn push_run(
        &self,
        remote: &str,
        run: &RunId,
        revision: &GitRevision,
    ) -> impl Future<Output = Result<()>> + Send;
    fn pin_dependency(
        &self,
        git: &str,
        rev: &str,
        expected: Option<&Hash>,
    ) -> impl Future<Output = Result<GitRevision>> + Send;
}
