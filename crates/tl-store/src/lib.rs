//! Logical artifacts, snapshots, publication and sync. The physical mapping stays private.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
use arrow_array::RecordBatch;
use futures_core::Stream;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tl_core::{Hash, Map, Result, Set};
use tl_graph::{LineageId, NodeId, TargetPort};
use tl_run::{ArtifactId, CommitId, GitRun, LiveObjectGraph, RunId, StoreId};
use tl_work::{
    BaseSnapshot, Destination, InputSnapshots, KeepMap, Pricing, ProbeResult, ProbeSpec, ResolvedNode, Scan,
    TelemetrySnapshot, UnitReceipt,
};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CommitManifest {
    pub blob_overflow: Option<ArtifactId>,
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
    pub blob_refs: Set<ArtifactId>,
    pub eviction_epoch: u64,
    pub ops: Map<NodeId, Hash>,
    pub metrics: Map<NodeId, TelemetrySnapshot>,
    pub segments: Vec<ArtifactId>,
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
    pub objects: Set<ArtifactId>,
    pub created_at: u64,
}

impl<'a> From<&'a CommitManifest> for BaseSnapshot<'a> {
    fn from(m: &'a CommitManifest) -> Self {
        Self {
            id: &m.id,
            destination: (!m.id.is_empty()).then_some(&m.id),
            nodes: &m.nodes,
            ops: &m.ops,
            keep_map: &m.keep_map,
            imports: None,
        }
    }
}

/// One immutable view of the selected base. A branch seeded with --from
/// can have a base commit even when its destination head does not yet exist.
pub struct PlanningBase {
    pub manifest: Arc<CommitManifest>,
    pub destination: Option<CommitId>,
    pub imports: Map<NodeId, ResolvedNode>,
    pub pricing: Pricing,
}

impl PlanningBase {
    pub fn snapshot(&self) -> BaseSnapshot<'_> {
        BaseSnapshot {
            destination: self.destination.as_ref(),
            imports: Some(&self.imports),
            ..self.manifest.as_ref().into()
        }
    }
}

/// Read-only metadata access. The store can share an existing snapshot.
/// One probe covers all selected units, recovery, versions and external inputs.
pub trait Catalog: Sync {
    fn base(
        &self,
        branch: &str,
        from: Option<&str>,
        retry: Option<&RunId>,
    ) -> impl Future<Output = Result<PlanningBase>> + Send;
    fn probe(
        &self,
        base: &PlanningBase,
        spec: &ProbeSpec,
    ) -> impl Future<Output = Result<(ProbeResult, InputSnapshots)>> + Send;
}

/// A scan is lazy. Polling the returned stream supplies backpressure.
/// Return read errors on the stream, and end it after the first error.
pub trait ArtifactReader: Sync {
    type Stream: Stream<Item = Result<RecordBatch>> + Send + 'static;
    fn scan(&self, request: Scan<'_>) -> Self::Stream;
}

/// Scoped to one authorized run, lease and eviction epoch by the node.
pub trait ArtifactWriter: Sync {
    /// Register pending artifacts before upload. Successful receipts include
    /// transitive blob references, including unchanged passthrough values.
    fn persist(
        &self,
        destination: Destination,
        batches: impl Stream<Item = Result<RecordBatch>> + Send,
    ) -> impl Future<Output = Result<UnitReceipt>> + Send;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Head {
    pub branch: String,
    pub expected: Option<CommitId>,
    pub eviction_epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Publication {
    Advanced(CommitId),
    FailedRef { run: RunId, commit: CommitId, head_changed: bool },
}

/// Only the store owner can advance refs.
/// Publish the immutable manifest durably before conditionally advancing
/// the branch. A failed or partial run and head drift preserve a failed ref.
pub trait PublicationStore {
    fn publish(
        &self,
        head: Head,
        manifest: CommitManifest,
    ) -> impl Future<Output = Result<Publication>> + Send;
}

/// Implemented by the store's exclusive maintenance adapter. It resolves
/// logical artifacts to physical keys and preserves co-packed live artifacts.
pub trait Reclaimer {
    type Tombstone;
    fn tombstone(
        &mut self,
        expected_epoch: u64,
        artifacts: &Set<ArtifactId>,
    ) -> impl Future<Output = Result<Self::Tombstone>> + Send;
    /// The durable tombstone authorizes exactly its recorded set.
    fn delete(&mut self, committed: Self::Tombstone) -> impl Future<Output = Result<u64>> + Send;
}

/// Return an exclusive owner only while the inventory epoch still matches.
pub trait Maintenance {
    type Owner: Reclaimer;
    fn inventory(&self) -> impl Future<Output = Result<LiveObjectGraph>> + Send;
    fn exclusive(&mut self, expected_epoch: u64) -> impl Future<Output = Result<Self::Owner>> + Send;
}

pub enum RefEdit {
    Branch { name: String, from: CommitId },
    Reset { head: Head, to: CommitId },
    Delete { head: Head },
    Pin(PinEntry),
    Unpin(String),
}

pub trait References {
    fn resolve(&self, reference: &str) -> impl Future<Output = Result<CommitManifest>> + Send;
    fn pins(&self) -> impl Future<Output = Result<Vec<PinEntry>>> + Send;
    fn refs(&self) -> impl Future<Output = Result<Map<String, RefEntry>>> + Send;
    fn edit_ref(&self, edit: RefEdit) -> impl Future<Output = Result<()>> + Send;
}

pub enum Edit {
    Append(RecordBatch),
    Upsert(RecordBatch),
    DeleteKeys(RecordBatch),
}

pub trait Editable {
    fn edit(
        &self,
        head: Head,
        table: TargetPort,
        change: Edit,
    ) -> impl Future<Output = Result<CommitId>> + Send;
}

#[derive(Clone, Debug)]
pub struct Transfer {
    pub remote: StoreId,
    pub reference: String,
    pub commit: CommitId,
    pub missing: Set<ArtifactId>,
}

pub trait SyncStore {
    /// Fetch resolves remote metadata only. Pull materializes the requested artifacts.
    fn fetch(&self, store: &StoreId, reference: &str) -> impl Future<Output = Result<RefEntry>> + Send;
    fn pull(&self, transfer: Transfer) -> impl Future<Output = Result<CommitId>> + Send;
    fn plan_push(
        &self,
        head: &Head,
        manifest: &CommitManifest,
    ) -> impl Future<Output = Result<Transfer>> + Send;
    fn commit_push(&self, head: Head, transfer: Transfer)
    -> impl Future<Output = Result<Publication>> + Send;
}
