//! The store's owner-side provider interfaces: publication, references,
//! edits and exclusive reclamation. Scoped reads and assigned writes are
//! tl-pack's `ArtifactReader` and `AssignedStreams`.
use crate::{Cleanup, EditBatch, RefCursor, StagedEdit};
use arrow_array::RecordBatch;
use futures::future::BoxFuture;
use futures_core::Stream;
use tl_assign::{BlobRequest, Upload};
use tl_collect::Footprint;
use tl_core::{Map, Result, Set};
use tl_graph::TargetPort;
use tl_history::{Schemas, TransferTarget};
use tl_owner::{CommitManifest, Edit, Head, Publication, RefEdit, RefEntry};
use tl_pack::{Outbound, ReadGrant, Scoped, VerifyPack};
use tl_run::{ArtifactId, CommitId, GcPlan, Origin, Reclaimed, SourcePack};

/// Only the store owner can advance refs.
/// Commit the immutable roots, terminal outcome, protections and conditional
/// branch update in one catalog transaction. A failed or partial run and head drift preserve a failed ref.
pub trait PublicationStore {
    fn publish(
        &self,
        head: Head,
        manifest: CommitManifest,
    ) -> impl Future<Output = Result<Publication>> + Send;

    /// Seal a loop's own stage from its last iteration (`Store::seal_loop`).
    #[allow(clippy::too_many_arguments)]
    fn bind_loop(
        &self,
        run: &str,
        node: &tl_graph::OpNode,
        dependencies: &str,
        ports: tl_core::Map<tl_graph::PortId, tl_catalog::TableRoot>,
        iterations: u32,
        actors: &tl_core::Map<tl_graph::ActorId, (tl_graph::NodeId, tl_core::Hash)>,
    ) -> impl Future<Output = Result<tl_catalog::Completion>> + Send;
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
    fn inventory(&self) -> impl Future<Output = Result<u64>> + Send;
    fn exclusive(&self, expected_epoch: u64) -> impl Future<Output = Result<Self::Owner>> + Send;
}

/// Only the owner can probe storage. A scoped reader cannot list payloads.
pub trait PayloadCheck: Scoped {
    fn check_access(&self) -> impl Future<Output = Result<()>> + Send;
}

pub trait References {
    fn resolve(&self, reference: &str) -> impl Future<Output = Result<CommitManifest>> + Send;
    fn refs(&self, cursor: &mut RefCursor) -> Result<Option<Map<String, RefEntry>>>;
    /// Return the resulting branch tip on creation or reset.
    fn edit_ref(&self, edit: RefEdit) -> impl Future<Output = Result<Option<CommitId>>> + Send;
}

pub trait Editable {
    fn blob_grants(
        &self,
        source: &tl_table::IssuedGrants,
        hashes: &[String],
    ) -> Result<Vec<Option<ReadGrant>>>;
    /// Read access to the state of each actor after a call of `commit`.
    fn call_states(
        &self,
        commit: &str,
        calls: &[(tl_graph::NodeId, tl_graph::ActorId)],
    ) -> Result<Vec<tl_history::GrantedState>>;
    /// Copy such a state here.
    fn receive_state(
        &self,
        state: tl_history::GrantedState,
    ) -> impl Future<Output = Result<tl_history::CopiedState>> + Send;
    fn materialize(
        &self,
        namespace: tl_core::Hash,
        dependency: Option<(tl_run::Origin, String)>,
        schema: tl_graph::Schema,
        input: impl Stream<Item = Result<RecordBatch>> + Send,
        request: &mut BlobRequest<'_>,
    ) -> impl Future<Output = Result<tl_core::Hash>> + Send;
    /// Stage a finite, typed edit. Only the original head can publish it.
    fn stage_edit<T: Into<EditBatch> + Send>(
        &self,
        head: Head,
        target: TargetPort,
        schema: tl_graph::Schema,
        change: Edit<impl Stream<Item = Result<T>> + Send>,
    ) -> impl Future<Output = Result<StagedEdit>> + Send;
    fn publish_edit(&self, edit: StagedEdit, source: tl_run::GitRun) -> Result<CommitId>;

    fn edit(
        &self,
        head: Head,
        table: TargetPort,
        change: Edit<RecordBatch>,
    ) -> impl Future<Output = Result<CommitId>> + Send;
}

/// Exchange approved tables with another store.
pub trait SyncStore {
    fn export(&self, origin: Origin, sign: bool) -> Result<(SourcePack, Outbound, Vec<ReadGrant>)>;
    fn commit_push<'a>(
        &'a self,
        target: TransferTarget,
        pack: SourcePack,
        schemas: Schemas,
        upload: Upload<'a>,
        verify: Box<dyn FnOnce(VerifyPack) -> BoxFuture<'a, Result<()>> + Send + 'a>,
    ) -> BoxFuture<'a, Result<String>>;
}

/// Space of withdrawn payloads, and its deletion by the exclusive owner.
pub trait Retirement {
    fn retired_bytes(&self) -> Result<u64>;
    fn drain(&self, owner: &Cleanup) -> impl Future<Output = Result<u64>> + Send;
}

/// Read-only storage accounting.
pub trait Usage {
    fn footprint(&self) -> Result<Footprint>;
}

/// Apply a retention decision under the store's exclusive epoch check.
/// Dry runs return the plan directly. Only the repository releases Git refs.
pub async fn apply_gc(store: &impl Maintenance, plan: GcPlan) -> Result<Reclaimed> {
    if plan.remove.len() + plan.release_runs.len() > 128 {
        return Err(tl_core::invalid("oversized collection page"));
    }
    let mut owner = store.exclusive(plan.expected_epoch).await?;
    let deleted_bytes = if plan.remove.is_empty() {
        0
    } else {
        let committed = owner.tombstone(plan.expected_epoch, &plan.remove).await?;
        owner.delete(committed).await?
    };
    Ok(Reclaimed { deleted_bytes, release_runs: plan.release_runs })
}
