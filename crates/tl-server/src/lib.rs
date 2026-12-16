//! Server authority and project lookup. The selected owner handles the original operation.
#![forbid(unsafe_code)]
use tl_coord::{Caller, Coordinator};
use tl_core::{Map, Result};
use tl_graph::{DesiredGraph, SourceMap};
use tl_job::Lease;
use tl_net::Dispatch;
use tl_repo::{Dependency, Repository};
use tl_run::{ArtifactId, GitRevision, GitRun, RunId, StoreId};
use tl_source::Vfs;
use tl_storage::Part;
use tl_store::Catalog;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Permission {
    Read,
    Run,
    Edit,
    Publish,
    Collect,
    Manage,
    Join,
}

/// Authentication material stays at this boundary. Do not log or persist raw tokens.
pub struct Credential(pub String);

pub type Authorized<'a, C, D> = (&'a Coordinator<C, D>, Caller);

/// The result is a direct reference, not a second RPC endpoint. A failed
/// lookup or authorization must never invoke any method on a coordinator.
pub trait Registry {
    type Catalog: Catalog;
    type Workers: Dispatch;
    fn authorize(
        &self,
        credential: &Credential,
        store: &StoreId,
        permission: Permission,
    ) -> Result<Authorized<'_, Self::Catalog, Self::Workers>>;
}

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

/// Installed once per project. Both hosted and historical compilation use
/// the same caller-owned compiler. The server never chooses a SQL validator.
pub trait CompilerHook {
    fn compile(&mut self, snapshot: &dyn Vfs) -> Result<(DesiredGraph, SourceMap)>;
}

pub trait SourcePolicy {
    /// Check the submitted source and promoted tip. Use only a verified
    /// snapshot and the compiler injected by the binary assembly layer.
    fn verify(&self, source: Provenance<'_>) -> Result<()>;
    fn compile_at(
        &self,
        source: Provenance<'_>,
        repo: &impl Repository,
        dependencies: &Map<String, Dependency>,
        compiler: &mut dyn CompilerHook,
    ) -> Result<(DesiredGraph, SourceMap)> {
        let revision = source.revision;
        self.verify(source)?;
        let snapshot = repo.at_commit(revision, dependencies)?;
        compiler.compile(&snapshot)
    }
}

pub struct UploadScope {
    pub lease: Lease,
    pub upload_id: String,
    pub artifact: ArtifactId,
    pub expires_at_s: u64,
}

/// URLs grant one authorized part each. Never give a worker bucket master credentials.
pub struct PartUrl {
    pub number: u32,
    pub url: String,
}

pub trait UploadAuthority {
    fn mint_part_urls(
        &self,
        caller: &Caller,
        scope: &UploadScope,
        parts: &[u32],
    ) -> impl Future<Output = Result<Vec<PartUrl>>> + Send;
    fn finish(
        &self,
        caller: &Caller,
        scope: &UploadScope,
        parts: Vec<Part>,
    ) -> impl Future<Output = Result<()>> + Send;
}

pub trait Recovery {
    /// Restore the exclusive store owner and reconcile durable runs before admission.
    fn recover(&mut self, store: &StoreId) -> impl Future<Output = Result<Vec<RunId>>> + Send;
}
