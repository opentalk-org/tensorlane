use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tl_catalog::{BaseSnapshot, InputSnapshots, KeepMap, Pricing, ProbeResult, ProbeSpec, ResolvedNode};
use tl_core::{Hash, Map, Result, Set};
use tl_graph::{LineageId, NodeId, TargetPort};
use tl_run::{Caller, CommitId, GitRun, RunId, StoreId};
use tl_work::TelemetrySnapshot;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CommitManifest {
    pub blobs_root: Option<Hash>,
    pub id: CommitId,
    pub parent: Option<CommitId>,
    pub branch: String,
    pub created_at: u64,
    #[serde(flatten)]
    pub git: GitRun,
    pub nodes: Map<NodeId, ResolvedNode>,
    pub targets: Vec<TargetPort>,
    pub keep_map: KeepMap,
    pub origin_stores: Map<Hash, CommitId>,
    pub eviction_epoch: u64,
    pub ops: Map<NodeId, Hash>,
    pub metrics: Map<NodeId, TelemetrySnapshot>,
    pub segments_root: Option<Hash>,
    pub status: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RefEntry {
    pub commit: CommitId,
    pub updated_at: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PinEntry {
    pub id: String,
    pub path: String,
    pub commit: CommitId,
    pub lineage: Option<LineageId>,
    pub snapshot_hash: Option<Hash>,
    pub objects_root: Hash,
    pub created_at: u64,
}

/// One immutable view of the selected base. A branch seeded with --from
/// can have a base commit even when its destination head does not yet exist.
pub struct PlanningBase {
    pub manifest: Arc<CommitManifest>,
    pub authorization: Hash,
    pub destination: Option<CommitId>,
    pub generation: u64,
    pub owner_term: u64,
    pub eviction_epoch: u64,
    pub imports: Map<NodeId, ResolvedNode>,
    pub pricing: Pricing,
}

impl PlanningBase {
    pub fn snapshot(&self) -> BaseSnapshot<'_> {
        BaseSnapshot {
            authorization: &self.authorization,
            destination: self.destination.as_ref(),
            generation: self.generation,
            owner_term: self.owner_term,
            imports: Some(&self.imports),
            id: &self.manifest.id,
            nodes: &self.manifest.nodes,
            ops: &self.manifest.ops,
            keep_map: &self.manifest.keep_map,
        }
    }
}

/// The owning store of a catalog, reader or maintenance handle. The coordinator
/// checks this identity against the authorized project before any I/O.
pub trait Scoped {
    fn store(&self) -> &StoreId;
}

/// Read-only metadata access. The store can share an existing snapshot.
/// One probe covers all selected units, recovery, versions and external inputs.
pub trait Catalog: Scoped + Sync {
    /// Pin the destination and seed together. Default to the destination head,
    /// or an empty manifest on an unborn branch. Explicit refs must resolve
    /// uniquely. A linked retry reopens its original seed and locks.
    fn base(
        &self,
        caller: &Caller,
        branch: &str,
        from: Option<&str>,
        retry: Option<&RunId>,
        selected: &Set<NodeId>,
    ) -> impl Future<Output = Result<PlanningBase>> + Send;
    /// Extend the same immutable seed after KEEP binding. Never reopen a mutable name.
    fn load_selected(
        &self,
        base: &mut PlanningBase,
        ids: &Set<NodeId>,
    ) -> impl Future<Output = Result<()>> + Send;
    /// For a retry, load the failed run's pinned inputs, order and samples.
    /// Return VersionGone if an original version is no longer available.
    fn probe(
        &self,
        base: &PlanningBase,
        spec: &ProbeSpec,
    ) -> impl Future<Output = Result<(ProbeResult, InputSnapshots)>> + Send;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Head {
    pub authorization: Hash,
    pub branch: String,
    pub expected: Option<CommitId>,
    pub generation: u64,
    pub owner_term: u64,
    pub eviction_epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Publication {
    Advanced(CommitId),
    FailedRef { run: RunId, commit: CommitId, head_changed: bool },
}

pub enum RefEdit {
    Branch { head: Head, from: CommitId },
    Reset { head: Head, to: CommitId },
    Delete { head: Head },
    Pin(PinEntry),
    Unpin(String),
}

#[derive(Clone, Debug)]
pub struct Transfer {
    pub remote: StoreId,
    pub reference: String,
    pub commit: CommitId,
    pub missing_root: Hash,
}

pub enum Edit<Batch> {
    Replace { block: u64, column: usize, positions: Vec<u64>, values: Batch },
    Append(Batch),
    Upsert(Batch),
    DeleteKeys(Batch),
}
