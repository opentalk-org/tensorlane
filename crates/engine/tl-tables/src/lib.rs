//! Columnar CoW B+Tree tables, edits, overlays, value reuse, chosen-data sharing, and fenced TTL GC.
#![forbid(unsafe_code)]

mod adopt;
mod blobs;
mod blocks;
mod bundle;
mod cache_parts;
mod commit;
mod edit;
mod extract;
mod filter;
mod gc;
mod layers;
mod manifest;
mod meta;
mod pending;
mod reuse;
mod scan;
mod share;
mod store;
mod transfer;
mod walk;
mod write;

use std::ops::Range;
use std::pin::Pin;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use futures_core::Stream;
use tl_core::{Hash, Result};
use tl_graph::{Field, PersistMode, Schema};
use tl_refs::RefState;
use tl_run::{CommitId, GcPolicy};
use tl_types::{
    CasToken, Commit, Extent, GcMode, GcReport, OriginId, OverlaySlice, RawHash, ReadSet, ShareSpec,
    TableRoot, TargetKey,
};

pub use adopt::{AdoptRequest, StoredBlocks};
pub use blobs::{BlobRefs, BlobValue, blob_len};
pub use blocks::{Chunk, encode_chunk};
pub use commit::{CommitRef, HeadRef, PinKind, PinRef, table_version, unchanged};
pub use edit::overlay::Replacement;
pub use gc::{GitRef, RunCost, RunHooks, git_pack_keys, is_committed};
pub use manifest::entry::{is_metadata, pack_scope};
pub use manifest::rows::{BlockRows, RowIndex, RowRun, column_roots};
pub use manifest::spans::BlockPage;
pub use pending::PendingBlob;
pub use reuse::{CacheRef, ReuseSegment, reuse_segments};
pub use share::ShareRef;
pub use store::TableStore;
pub use tl_types::{decode_cbor, encode_cbor};
pub use walk::Parts;
pub use write::WriteContext;

/// Stream of decoded Arrow record batches.
pub type BatchStream = Pin<Box<dyn Stream<Item = Result<RecordBatch>> + Send>>;

/// Column-projected table scan descriptor.
#[derive(Clone, Debug)]
pub struct ScanRequest {
    pub table: TableRoot,
    pub schema: Schema,
    pub projection: Option<Vec<usize>>,
    pub row_range: Option<Range<u64>>,
    pub filter_hint: Option<String>,
}

/// Columnar write batch parameters for encoding Lance v2.1 blocks and packing `.pk` extents.
#[derive(Clone, Debug)]
pub struct WriteRequest {
    pub scope: String,
    pub schema: Schema,
    pub persist: PersistMode,
    pub batches: Vec<RecordBatch>,
}

/// Editable table mutation applied via `Tables::edit_table`.
#[derive(Clone, Debug)]
pub enum EditOp {
    Append(RecordBatch),
    /// Rows with a known key change where they are. The others are added.
    Upsert {
        key_col: String,
        batch: RecordBatch,
    },
    DeleteKeys {
        key_col: String,
        keys: Vec<String>,
    },
    /// Rows that replace those with these row IDs, which all have to be there. Primary keys stay as they are.
    UpsertId {
        rows: Vec<u64>,
        batch: RecordBatch,
    },
    /// Delete rows by their row IDs. Rows that are gone already stay so.
    DeleteId {
        rows: Vec<u64>,
    },
}

/// Overlay application descriptor for edits and `KEEP`/`REFRESH`/`UNREFRESH`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OverlayRequest {
    pub base: TableRoot,
    pub slices: Vec<OverlaySlice>,
    pub keep_refresh_base: bool,
}

/// Structural diff summary produced by `Tables::diff_tables`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableDiffSummary {
    pub added_blocks: u64,
    pub removed_blocks: u64,
    /// Rows that only the second table shows, and those that only the first one does.
    pub added_rows: u64,
    pub removed_rows: u64,
    /// Blocks of both tables that have other overlays.
    pub redrawn_blocks: u64,
    pub changed_columns: Vec<usize>,
}

/// Partitioned value-reuse probe query (256 buckets, 4 KiB fence pointers, XOR/Ribbon filters).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReuseQuery {
    pub op_hash: Hash,
    pub answer_mark: Hash,
    pub input_hashes: Vec<RawHash>,
}

/// One matched cached value returned by `Tables::probe_reuse`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReuseHit {
    pub input_hash: RawHash,
    pub extent: Extent,
    pub row_idx: u64,
}

/// Request to materialize a self-contained read-only share under `shared/<share_id>/`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShareRequest {
    pub share_id: String,
    pub source_commit: CommitId,
    pub target: TargetKey,
    pub columns: Vec<String>,
    pub filter_sql: Option<String>,
}

/// Result of atomic branch head publication.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommitOutcome {
    Published(CommitId),
    Conflict { current_head: Option<CommitId> },
}

/// Domain table engine built strictly above `tl-objects`, `tl-refs`, `tl-storage`, and `tl-columns`.
#[async_trait]
pub trait Tables: Send + Sync {
    async fn resolve_head(&self, branch: &str) -> Result<(Option<CommitId>, RefState)>;
    async fn read_commit(&self, origin: OriginId, commit_id: &str) -> Result<Option<Commit>>;
    async fn commit_cas(
        &self,
        branch: &str,
        expected: Option<&CasToken>,
        read_set: &ReadSet,
        commit: &Commit,
    ) -> Result<CommitOutcome>;

    async fn scan(&self, req: ScanRequest) -> Result<BatchStream>;
    async fn write_table(&self, req: WriteRequest) -> Result<TableRoot>;
    async fn edit_table(&self, base: &TableRoot, schema: &[Field], ops: &[EditOp]) -> Result<TableRoot>;

    /// Zero-copy column selection composing `col_tree_roots` and `blob_refs_roots`.
    async fn project(&self, table: &TableRoot, columns: &[usize]) -> Result<TableRoot>;
    async fn apply_overlay(&self, req: OverlayRequest) -> Result<TableRoot>;
    /// Zero-copy `UNREFRESH` rollback restoring `refresh_base_root`.
    fn rollback_overlay(&self, table: &TableRoot) -> Result<TableRoot>;
    async fn diff_tables(&self, a: &TableRoot, b: &TableRoot) -> Result<TableDiffSummary>;

    async fn probe_reuse(&self, query: &ReuseQuery) -> Result<Vec<Option<ReuseHit>>>;
    async fn materialize_share(&self, req: ShareRequest) -> Result<ShareSpec>;
    /// Copy missing immutable `.mpk`/`.pk`/`.blob` objects between two `ObjectRouter` origins.
    async fn transfer_objects(
        &self,
        src_origin: OriginId,
        dst_origin: OriginId,
        commit_id: &str,
    ) -> Result<u64>;
    async fn gc(&self, mode: GcMode, dry_run: bool, policy: &GcPolicy) -> Result<GcReport>;
}
