//! Validate SQL from schemas or evaluate a query over supplied streams.
//! Logical validation is pure. Query providers read through a scan callback or ordered inputs.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
use arrow_array::RecordBatch;
use futures::Stream;
use std::sync::Arc;
use tl_api::Query;
use tl_core::{Hash, Map, Result};
use tl_graph::{Schema, SqlSpec};
use tl_run::{CommitId, StoreId};

mod bind;
mod blobs;
mod exec;
mod incremental;
mod rewrite;
mod scan;
mod schema;
mod selection;

pub use bind::predicate_inputs;
pub use exec::{Batches, DataFusion};
pub use incremental::{PartitionCache, ordered_keys};
pub use scan::{Prune, RowParents, RowProvenance, Scan, Writer};
pub use schema::{
    RetryPredicate, arrow_schema, check_retry_filter, logical_schema, predicate_columns, validate_view,
};
pub use selection::{
    PreparedQuery, ScanPartition, ScanRange, ScanTable, allow_block_subset, export, scan_sources,
};

/// One immutable snapshot. It names only the tables this query may read.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct CatalogView {
    pub store: StoreId,
    pub commit: CommitId,
    /// An explicitly bound SQL qualifier, or None for unqualified names.
    pub alias: Option<String>,
    pub tables: Map<String, (Hash, InputSchema)>,
}

/// Logical names and types come from the binding. Supply the physical Arrow
/// schema for inline blobs or tensors whose dtype or width is unspecified.
/// The default blob representation is a durable 52-byte descriptor.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct InputSchema {
    pub fields: Schema,
    pub physical: Option<datafusion::arrow::datatypes::SchemaRef>,
    aligned: Option<Arc<exec::Aligned>>,
}

impl From<Schema> for InputSchema {
    fn from(fields: Schema) -> Self {
        Self { fields, physical: None, aligned: None }
    }
}

pub trait Logical {
    /// Pure, read-only SELECT/EXPLAIN validation with literal binding.
    /// Use quoted SQL identifiers for qualified keys, e.g. `"main"."file.tlane:var"`.
    fn describe(&self, query: &Query, schemas: &Map<String, Schema>) -> Result<Schema>;
}

/// Execute a bound query with one read-only callback. Fetching batches
/// is lazy. Dropping the stream stops demand for further input.
pub trait Engine: Sync {
    type Output: Stream<Item = Result<RecordBatch>> + Send;

    fn query<B>(
        &self,
        request: Query,
        views: &[CatalogView],
        read: impl Fn(Scan<'_>) -> B + Send + Sync + 'static,
    ) -> impl Future<Output = Result<Self::Output>> + Send
    where
        B: Stream<Item = Result<RecordBatch>> + Send + 'static;
}

/// The execution driver needs only an ordered pipeline SELECT. It cannot
/// open an interactive query or access a catalog through this operation.
pub trait View: Sync {
    type Output: Stream<Item = Result<RecordBatch>> + Send;

    fn view(
        &self,
        spec: &SqlSpec,
        inputs: Vec<(impl Into<InputSchema>, impl Stream<Item = Result<RecordBatch>> + Send + 'static)>,
    ) -> Result<Self::Output>;
}
