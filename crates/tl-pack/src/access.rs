//! The interfaces a scoped reader or an assigned writer uses, and the
//! frames and recovery records exchanged through them.
use crate::{PartitionCache, ValueLookup, WorkerBlobs};
use arrow_array::RecordBatch;
use futures::Stream;
use std::sync::Arc;
use tl_core::{Map, Result};
use tl_graph::{Field, PortId, SlotKey};
use tl_run::StoreId;
use tl_work::{Coverage, Destination, LogLine, PortReceipt, Scan, UnitKey};

/// The owning store of a catalog, reader or maintenance handle. The coordinator
/// checks this identity against the authorized project before any I/O.
pub trait Scoped {
    fn store(&self) -> &StoreId;
}

/// A scan is lazy. Polling the returned stream supplies backpressure.
/// Return read errors on the stream, and end it after the first error.
pub trait ArtifactReader: Scoped + Sync {
    type Stream: Stream<Item = Result<RecordBatch>> + Send + 'static;
    fn scan(&self, request: Scan<'_>) -> Self::Stream;
    /// SQL pushdown evidence lets a reader skip blocks whose trusted
    /// extrema prove that no row qualifies. Rows are never filtered here,
    /// so a reader without block statistics simply reads everything.
    fn scan_pruned(&self, request: Scan<'_>, _prune: Option<&tl_work::Prune>) -> Self::Stream {
        self.scan(request)
    }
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

/// A parent ordinal is absolute within the assignment. Repeated frames
/// for the same parent extend its range. A zero-row batch closes an empty leg.
/// Dense tuple columns can omit ordinals. Only clean EOF after Closed seals them.
pub enum OutputFrame {
    Batch {
        port: PortId,
        parent: Option<u64>,
        /// The checked typed key and optional window on a keyed parent's first frame.
        group: Option<tl_core::Hash>,
        batch: RecordBatch,
    },
    Closed {
        scopes: u64,
    },
    /// Brackets the per-parent frames split from one joined worker frame.
    /// Subscribers may receive their rows as one page.
    Burst(bool),
}

pub struct PredicateInput {
    pub alias: String,
    pub fields: tl_graph::Schema,
    pub frames: futures::stream::BoxStream<'static, Result<RecordBatch>>,
    pub subquery: Option<QueryInputs>,
}

type QueryRead =
    dyn Fn(tl_work::Scan<'_>) -> futures::stream::BoxStream<'static, Result<RecordBatch>> + Send + Sync;

pub struct QueryInputs {
    pub sources: Map<String, tl_work::ReadBinding>,
    pub read: std::sync::Arc<QueryRead>,
}

/// What a failed attempt may keep for its retry. The writer drops more than
/// this, so every kept output can be read back.
pub const RETAINED_ROWS: usize = 65_536;
pub const RETAINED_BYTES: usize = 256 << 20;

#[derive(serde::Serialize, serde::Deserialize)]
pub enum Retained {
    Sparse(Vec<(u32, String)>),
    Prefix(tl_work::IteratorPositions, Vec<u32>),
}

/// An earlier result by stored block, and the rows it came from if they have to
/// be compared. Blocks may differ in how they hold large values.
pub struct EarlierScopes {
    pub ports: tl_core::Map<tl_graph::PortId, EarlierPages>,
    pub inputs: Option<tl_core::Map<tl_graph::SlotKey, Vec<RecordBatch>>>,
}

pub struct EarlierPages {
    pub pages: Vec<RecordBatch>,
    /// Where the rows of each scope end, unless every scope has one row.
    pub ends: Option<Vec<u64>>,
}

/// Only sparse map holes can be retried independently. Opaque calls must
/// re-execute and verify their entire saved prefix before publication.
pub enum Replay {
    /// Groups or windows that can keep their result. None if all are called.
    Scopes(Option<EarlierScopes>),
    Sparse {
        selected: Vec<u32>,
        prior: Option<RecordBatch>,
        omitted: Vec<(u32, String)>,
    },
    Prefix {
        consumed: tl_work::IteratorPositions,
        parent_offsets: Vec<u32>,
        prior: RecordBatch,
    },
}

/// Only named input slots and the assigned outputs are available to the job.
/// Literal data comes from the immutable grant, never from supplied batches.
pub trait AssignedStreams: ArtifactWriter {
    fn save_rows(&self, coverage: Retained, output: RecordBatch) -> impl Future<Output = Result<()>> + Send;
    fn resume_rows(&self) -> impl Future<Output = Result<Option<Replay>>> + Send;
    fn worker_blobs<'a>(&self) -> WorkerBlobs<'a>;
    /// The disposable value index for this job's executable.
    fn value_index(&self) -> Box<dyn ValueLookup>;
    /// Evaluate only the assigned predicate on its immutable starting view.
    fn selection_input(&self, actions: &[tl_work::SliceAction], port: &str) -> Result<PredicateInput>;
    /// One 1-based matching rule per visible child of each filtered port.
    /// Zero means no predicate matched this child.
    fn select(
        &mut self,
        decisions: Map<PortId, futures::stream::BoxStream<'_, Result<Vec<usize>>>>,
    ) -> impl Future<Output = Result<tl_work::ChangedUnit>> + Send;
    /// Last snapshot from the single authorized predecessor. Empty means
    /// that no call has yet instantiated the actor.
    fn actor_state(
        &self,
        actor: &tl_graph::ActorId,
        execution: &str,
    ) -> impl Future<Output = Result<Vec<u8>>> + Send;
    /// Record one complete state timeline for the leased actor, before closing its output.
    fn actor_states(&self, scopes: u64, states: Vec<u8>) -> impl Future<Output = Result<()>> + Send;
    fn persist_outputs(
        &self,
        unit: UnitKey,
        frames: impl Stream<Item = Result<OutputFrame>> + Send,
    ) -> impl Future<Output = Result<Map<PortId, PortReceipt>>> + Send;
    fn input(
        &self,
        slot: &str,
        unit: &tl_work::UnitKey,
    ) -> Result<futures::stream::BoxStream<'static, Result<RecordBatch>>>;
    fn literal(&self, destination: Destination) -> impl Future<Output = Result<PortReceipt>> + Send;
    /// Ordinals of the assigned closed domain in delivery order, if traced.
    fn delivery_order(&self, unit: &UnitKey, domain: &str, rows: usize) -> Result<Option<Vec<u32>>>;
    /// The worker may tag each completed parent: the writer keeps canonical order.
    fn completion_order(&self) -> bool;
    /// Bundled ports stream separately; otherwise one dense output table.
    fn has_bundle(&self) -> bool;
    /// The sealed coverage of exactly `scopes` assigned logical scopes.
    fn coverage(&self, scopes: u64) -> Result<Coverage>;
    /// The field of every single-column projected input slot.
    fn fields(&self) -> Result<Map<SlotKey, Field>>;
    fn was_auto_dropped(&self) -> bool;
    /// Bytes of blobs this job wrote itself.
    fn own_blob_bytes(&self) -> u64;
    /// The worker's clock of time spent waiting, for automatic pricing.
    fn set_wait_clock(&mut self, clock: Arc<dyn Fn() -> u64 + Send + Sync>);
    fn partition_cache(&self) -> Option<PartitionCache>;
    /// Keep a failed attempt's last log lines for the owner's failure record.
    fn record_failure_logs(&self, lines: Vec<LogLine>) -> Result<()>;
    /// Rows of the closed aligned parent a sparse checkpoint indexes.
    /// Whether the rows are only kept for a retry, after an earlier block failed.
    fn holds_rows(&self) -> bool;
    fn recovery_size(&self) -> Option<usize>;
    /// A live-fed 1->1 consumer may retain its successes.
    fn live_recovery(&self) -> bool;
    /// An isolated closed iterator may checkpoint its emitted prefix.
    fn closed_iterator(&self) -> bool;
    /// A retry resumes saved rows or groups.
    fn resuming_rows(&self) -> bool;
}
