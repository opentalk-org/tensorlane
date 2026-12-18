//! Repository snapshots, per-run commits, dependency pins and transfers.
//! Repository providers perform Git reads, writes and network transfers.
#![forbid(unsafe_code)]
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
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
    /// When supplied, `expected` is the locked full Git commit SHA.
    fn pin_dependency(
        &self,
        git: &str,
        rev: &str,
        expected: Option<&Hash>,
    ) -> impl Future<Output = Result<GitRevision>> + Send;
}

mod git;
mod history;
mod init;
pub use init::init;
mod objects;
mod output;
mod preview;
mod resolver;
mod snapshot;
mod transfer;
mod tree;

pub use snapshot::{GitRepository, GitVfs};
pub use tl_run::Preview;

/// A Git-visible source snapshot. Files are read on demand.
pub struct WorkingTree {
    root: PathBuf,
    files: Map<String, tree::Entry>,
    mounts: Map<String, WorkingTree>,
    blobs: Arc<Mutex<Option<git::Blobs>>>,
}

impl WorkingTree {
    pub fn discover(dir: &Path) -> Result<Self> {
        Self::open(dir)
    }
    pub fn root(&self) -> &Path {
        &self.root
    }
    pub fn contains(&self, path: &str) -> bool {
        if let Some((alias, name)) = path.strip_prefix('@').and_then(|s| s.split_once('/')) {
            return self.mounts.get(alias).is_some_and(|tree| tree.files.contains_key(name));
        }
        self.files.contains_key(path)
    }
    pub fn local_config(&self) -> Result<Option<String>> {
        self.read_local_config()
    }
    pub fn mount_override(&mut self, alias: &str, dir: &Path) -> Result<()> {
        self.attach_checkout(alias, dir)
    }
    pub fn mount(&mut self, alias: &str, sha: &GitRevision) -> Result<()> {
        self.attach_commit(alias, sha)
    }
    /// Fetch into a private ref only during explicit lock updates.
    pub fn pin(&self, url: &str, revision: &str) -> Result<GitRevision> {
        transfer::pin(&self.root, url, revision, None)
    }
    /// Stage all files and replace each changed file atomically.
    pub fn write(&self, changes: &Map<String, String>) -> Result<()> {
        self.replace_files(changes)
    }
}

/// Temporary checkout used only for explicit package lock updates.
pub struct Resolver(tempfile::TempDir);
impl Resolver {
    pub fn stage(tree: &WorkingTree) -> Result<Self> {
        Self::copy_sources(tree)
    }
    pub fn lock(&self, manifest: &str) -> Result<String> {
        self.resolve(manifest)
    }
}
