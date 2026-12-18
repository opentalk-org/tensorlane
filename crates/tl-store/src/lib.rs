//! Read logical artifacts, persist outputs, publish manifests and reclaim storage.
//! Provider interfaces own storage, synchronization and exclusive deletion.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
use arrow_array::RecordBatch;
use futures_core::Stream;
mod catalog;
pub use catalog::{
    Catalog, CommitManifest, Edit, Head, PinEntry, PlanningBase, Publication, RefEdit, RefEntry, Scoped,
    Transfer,
};
use tl_core::{Map, Result, Set};
use tl_graph::TargetPort;
use tl_run::{ArtifactId, CommitId, GcPlan, LiveObjectGraph, Reclaimed, StoreId};
use tl_work::{Destination, PortReceipt, Scan};

/// A scan is lazy. Polling the returned stream supplies backpressure.
/// Return read errors on the stream, and end it after the first error.
pub trait ArtifactReader: Scoped + Sync {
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
    ) -> impl Future<Output = Result<PortReceipt>> + Send;
}

/// Only the store owner can advance refs.
/// Commit the immutable roots, terminal outcome, protections and conditional
/// branch update in one catalog transaction. A failed or partial run and head drift preserve a failed ref.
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
/// The provider holds its maintenance lock for the returned owner's lifetime.
pub trait Maintenance: Scoped {
    type Owner: Reclaimer;
    fn inventory(&self) -> impl Future<Output = Result<LiveObjectGraph>> + Send;
    fn exclusive(&self, expected_epoch: u64) -> impl Future<Output = Result<Self::Owner>> + Send;
}

pub trait References {
    fn resolve(&self, reference: &str) -> impl Future<Output = Result<CommitManifest>> + Send;
    fn pins(&self) -> impl Future<Output = Result<Vec<PinEntry>>> + Send;
    fn refs(&self) -> impl Future<Output = Result<Map<String, RefEntry>>> + Send;
    fn edit_ref(&self, edit: RefEdit) -> impl Future<Output = Result<()>> + Send;
}

pub trait Editable {
    fn edit(
        &self,
        head: Head,
        table: TargetPort,
        change: Edit<RecordBatch>,
    ) -> impl Future<Output = Result<CommitId>> + Send;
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

/// Apply a retention decision under the store's exclusive epoch check.
/// Dry runs return the plan directly. Only the repository releases Git refs.
pub async fn apply_gc(store: &impl Maintenance, plan: GcPlan) -> Result<Reclaimed> {
    let mut owner = store.exclusive(plan.expected_epoch).await?;
    let deleted_bytes = if plan.remove.is_empty() {
        0
    } else {
        let committed = owner.tombstone(plan.expected_epoch, &plan.remove).await?;
        owner.delete(committed).await?
    };
    Ok(Reclaimed { deleted_bytes, release_runs: plan.release_runs })
}

mod db;
mod owner;
pub use db::DatabaseStats;
pub use owner::Store;
mod blobs;
mod pages;
mod payload;
mod selections;
pub use blobs::Blob;
mod availability;
mod data;
mod history;
pub use data::DenseWriter;
pub use history::ReadSnapshot;
