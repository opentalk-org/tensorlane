//! `TableStore`: the `Tables` implementation over the storage kernel.
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use async_trait::async_trait;
use tl_core::{Map, Result, runtime};
use tl_graph::{Field, PersistMode, Schema};
use tl_objects::{InputFiles, ObjectRouter, Objects, Tally};
use tl_refs::{RefState, Refs};
use tl_run::{CommitId, GcPolicy};
use tl_storage::KernelStorage;
use tl_types::{
    CasToken, Commit, CommitMeta, GcMode, GcReport, OriginId, RawHash, ReadSet, ShareSpec, TableRoot,
    TargetKey,
};
use tokio::task::JoinHandle;

use crate::commit::{CommitCache, HeadRef, Recent};
use crate::write::WriteContext;
use crate::{
    BatchStream, CommitOutcome, EditOp, OverlayRequest, ReuseHit, ReuseQuery, ScanRequest, ShareRequest,
    TableDiffSummary, Tables, WriteRequest,
};

/// Tables of one project store and of the upstream stores in `router`. Cheap to clone.
#[derive(Clone)]
pub struct TableStore {
    pub(crate) storage: KernelStorage,
    pub(crate) router: ObjectRouter,
    pub(crate) refs: Arc<dyn Refs>,
    pub(crate) inputs: InputFiles,
    /// Meaning of `origin_idx` in table roots and manifest entries.
    pub(crate) origins: Arc<[OriginId]>,
    /// Declared columns of tables in commits that do not record them.
    pub(crate) schemas: Arc<Map<TargetKey, Schema>>,
    /// Latest version seen of each branch head.
    pub(crate) heads: Arc<Mutex<HashMap<String, (CasToken, HeadRef)>>>,
    pub(crate) commits: Arc<Mutex<CommitCache>>,
    /// Decoded `Commit::meta_extent`s by the hash of their content.
    pub(crate) metas: Arc<Mutex<Recent<RawHash, CommitMeta>>>,
}

impl TableStore {
    /// `storage` has to read the same stores as `router`.
    pub fn new(storage: KernelStorage, router: ObjectRouter, refs: Arc<dyn Refs>) -> Self {
        Self {
            storage,
            router,
            refs,
            inputs: InputFiles::default(),
            origins: Arc::new([0]),
            schemas: Arc::default(),
            heads: Arc::default(),
            commits: Arc::default(),
            metas: Arc::default(),
        }
    }

    /// The same store reading tables of a commit with this `origin_table`. An empty one is local.
    pub fn with_origins(&self, origins: &[OriginId]) -> Self {
        let origins = if origins.is_empty() { &[0] } else { origins };
        Self { storage: self.storage.with_origins(origins), origins: origins.into(), ..self.clone() }
    }

    /// The same store with the files outside of it that runs read, whose versions a publication checks again.
    pub fn with_inputs(&self, inputs: InputFiles) -> Self {
        Self { inputs, ..self.clone() }
    }

    /// The same store with the declared columns of these tables. `materialize_share` finds columns by name
    /// and needs them for commits from before schemas were recorded.
    pub fn with_schemas(&self, schemas: Map<TargetKey, Schema>) -> Self {
        Self { schemas: Arc::new(schemas), ..self.clone() }
    }

    /// The kernel below, for extents that this store hands out.
    pub fn storage(&self) -> &KernelStorage {
        &self.storage
    }

    /// Files outside the store that runs read.
    pub fn inputs(&self) -> &InputFiles {
        &self.inputs
    }

    /// Objects of the store that these tables belong to.
    pub fn local(&self) -> &Arc<dyn Objects> {
        self.router.local()
    }
}

#[async_trait]
impl Tables for TableStore {
    async fn resolve_head(&self, branch: &str) -> Result<(Option<CommitId>, RefState)> {
        let (head, state) = self.head(branch).await?;
        Ok((head.head, state))
    }

    async fn read_commit(&self, origin: OriginId, commit_id: &str) -> Result<Option<Commit>> {
        Ok(self.commit(origin, commit_id).await?.map(Arc::unwrap_or_clone))
    }

    async fn commit_cas(
        &self,
        branch: &str,
        expected: Option<&CasToken>,
        read_set: &ReadSet,
        commit: &Commit,
    ) -> Result<CommitOutcome> {
        self.publish(branch, expected, read_set, commit, None).await
    }

    async fn scan(&self, req: ScanRequest) -> Result<BatchStream> {
        self.scan_persisted(req, PersistMode::Stored).await
    }

    async fn write_table(&self, req: WriteRequest) -> Result<TableRoot> {
        self.write_table_with(req, &WriteContext::default()).await
    }

    async fn edit_table(&self, base: &TableRoot, schema: &[Field], ops: &[EditOp]) -> Result<TableRoot> {
        self.edit_table_with(base, schema, ops, &WriteContext::default()).await
    }

    async fn project(&self, table: &TableRoot, columns: &[usize]) -> Result<TableRoot> {
        crate::manifest::project(self, table, columns).await
    }

    async fn apply_overlay(&self, req: OverlayRequest) -> Result<TableRoot> {
        self.overlay(req).await
    }

    fn rollback_overlay(&self, table: &TableRoot) -> Result<TableRoot> {
        crate::edit::overlay::rollback(table)
    }

    async fn diff_tables(&self, a: &TableRoot, b: &TableRoot) -> Result<TableDiffSummary> {
        self.diff(a, b).await
    }

    async fn probe_reuse(&self, query: &ReuseQuery) -> Result<Vec<Option<ReuseHit>>> {
        self.probe(query).await
    }

    async fn materialize_share(&self, req: ShareRequest) -> Result<ShareSpec> {
        self.share(req).await
    }

    async fn transfer_objects(&self, src: OriginId, dst: OriginId, commit_id: &str) -> Result<u64> {
        self.transfer_vetted(src, dst, commit_id, &|_| Ok(())).await
    }

    async fn gc(&self, mode: GcMode, dry_run: bool, policy: &GcPolicy) -> Result<GcReport> {
        self.collect(mode, dry_run, policy, None).await
    }
}

/// A task that stops when nobody waits for it anymore.
pub(crate) struct AbortOnDrop<T>(JoinHandle<Result<T>>);

impl<T> Future for AbortOnDrop<T> {
    type Output = Result<T>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(context).map(|done| done.map_err(runtime)?)
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Run `work` on the runtime's threads, starting now.
pub(crate) fn spawned<T: Send + 'static>(
    work: impl Future<Output = Result<T>> + Send + 'static,
) -> AbortOnDrop<T> {
    AbortOnDrop(tokio::spawn(Tally::carry(work)))
}
