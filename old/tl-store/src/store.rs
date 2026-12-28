//! One open store. It owns the fenced catalog and payload handle and grants
//! each part of the storage layer its own typed view of them.
use crate::PayloadCheck;
use arrow_array::RecordBatch;
use bytes::Bytes;
use futures::stream::BoxStream;
use std::{ops::Range, path::Path, sync::Arc};
use tl_assign::{Jobs, jobs};
use tl_catalog::OperationPolicy;
use tl_collect::{Collector, collector};
use tl_core::{Hash, Map, Result, Set};
use tl_db::{DatabaseStats, PostgresConfig};
use tl_graph::NodeId;
use tl_history::{History, QueryAccess, ReadSnapshot, history};
use tl_owner::{Admin, CallHistory, Head, Owner};
use tl_pack::{ArtifactReader, Blob, Scoped};
use tl_run::{Answer, Once, RunId, StoreId};
use tl_storage::ObjectStore;
use tl_table::{Tables, tables};
use tl_work::{CallInfo, ChangedUnit, Prune, Scan, TelemetrySnapshot, UnitKey, WorkIndex};

#[derive(Clone)]
pub struct Store<S> {
    /// Never handed out: whoever holds it can open a fenced transaction.
    pub(crate) owner: Owner<S>,
}

impl<S> Scoped for Store<S> {
    fn store(&self) -> &StoreId {
        self.owner.store()
    }
}

impl<S: ObjectStore + Clone + 'static> ArtifactReader for Store<S> {
    type Stream = BoxStream<'static, Result<RecordBatch>>;
    fn scan(&self, request: Scan<'_>) -> Self::Stream {
        self.tables().scan(request)
    }
    fn scan_pruned(&self, request: Scan<'_>, prune: Option<&Prune>) -> Self::Stream {
        self.tables().scan_pruned(request, prune)
    }
}

impl<S: ObjectStore> PayloadCheck for Store<S> {
    async fn check_access(&self) -> Result<()> {
        self.owner.check_access().await
    }
}

impl<S: ObjectStore> Store<S> {
    pub fn create(directory: impl AsRef<Path>, objects: S) -> Result<Self> {
        Ok(Self { owner: Owner::create(directory, objects)? })
    }
    pub fn open(directory: impl AsRef<Path>, objects: S) -> Result<Self> {
        Ok(Self { owner: Owner::open(directory, objects)? })
    }
    pub fn postgres(directory: &Path, objects: S, config: &PostgresConfig) -> Result<Self> {
        Ok(Self { owner: Owner::postgres(directory, objects, config)? })
    }
    pub async fn blobs(&self, values: &[Bytes]) -> Result<Vec<Blob>> {
        self.owner.blobs(values).await
    }
    pub async fn read_blob(&self, blob: &Blob) -> Result<Bytes> {
        self.owner.read_blob(blob).await
    }
    pub async fn blob_range(&self, blob: &Blob, range: Range<u64>) -> Result<Bytes> {
        self.owner.blob_range(blob, range).await
    }
    /// A restored authority must never reissue a post-watermark grant.
    pub fn rotate_authority(&mut self) -> Result<()> {
        self.owner.rotate_authority()
    }
    /// Revoke previously issued capabilities. Outstanding operations retain their original fence.
    pub fn revoke(&mut self) -> Result<()> {
        self.owner.revoke()
    }
}

impl<S> Store<S> {
    pub fn zone(&self) -> &str {
        self.owner.zone()
    }
    /// The address of the bucket that holds the payloads, if any.
    pub fn bucket(&self) -> Option<&str>
    where
        S: tl_storage::ObjectStore,
    {
        self.owner.bucket()
    }
    pub fn stats(&self) -> DatabaseStats {
        self.owner.stats()
    }
    pub fn head(&self, branch: &str) -> Result<Head> {
        self.owner.head(branch)
    }
    pub fn replication_status(&self) -> Result<bool> {
        self.owner.replication_status()
    }
    /// Configure only on the exclusive owner, before granting any sessions.
    pub fn set_operation_policies(&mut self, policies: Map<Hash, OperationPolicy>) -> Result<()> {
        self.owner.set_operation_policies(policies)
    }
    /// Index the changed positions of these units for one incremental job.
    pub fn index_changes(&self, units: impl IntoIterator<Item = (UnitKey, Vec<u64>)>) -> Result<WorkIndex> {
        self.owner.index_changes(units)
    }
    pub fn changes(&self, index: &WorkIndex, start: u64, limit: usize) -> Result<Vec<ChangedUnit>> {
        self.owner.changes(index, start, limit)
    }
    pub fn positions(&self, index: &WorkIndex, unit: u64, page: u64) -> Result<Vec<u64>> {
        self.owner.positions(index, unit, page)
    }
    /// Add one completed call to a run's history. Full batches are saved.
    pub fn record_call(
        &self,
        history: &mut CallHistory,
        job: &RunId,
        op: &NodeId,
        call: CallInfo,
        metrics: &mut TelemetrySnapshot,
    ) -> Result<()> {
        history.record(&self.owner, job, op, call, metrics)
    }
    /// Reads of `snapshot` limited to the `selected` outputs.
    pub fn query_access(
        self,
        snapshot: Arc<ReadSnapshot>,
        selected: &Set<(NodeId, String)>,
    ) -> Result<QueryAccess<S>> {
        QueryAccess::open(self.owner, snapshot, selected)
    }
    /// The first answer to a repeated change.
    pub fn answered(&self, once: &Once) -> Result<Option<Answer>> {
        self.owner.read(|tx, _| tl_owner::answered(tx, once))
    }
    pub fn unanswer(&self, once: &Once) -> Result<()> {
        self.owner.write(|tx, _| tl_owner::unanswer(tx, once))
    }
    /// Keep the answer to a change that has no transaction of its own.
    pub fn record_answer(&self, once: &Once, answer: Answer) -> Result<()> {
        self.owner.write(|tx, _| tl_owner::record_answer(tx, once, answer))
    }
    pub fn collector(&self) -> Collector<'_, S> {
        collector(&self.owner)
    }
    pub fn jobs(&self) -> Jobs<'_, S> {
        jobs(&self.owner)
    }
    pub fn history(&self) -> History<'_, S> {
        history(&self.owner)
    }
    pub fn tables(&self) -> Tables<'_, S> {
        tables(&self.owner)
    }
    /// Backup, mirroring, Git archives and hosted control records.
    pub fn admin(&self) -> Admin<'_, S> {
        self.owner.admin()
    }
}

impl Store<tl_storage::Local> {
    pub fn traffic(&self) -> tl_storage::Traffic {
        self.owner.traffic()
    }
}
