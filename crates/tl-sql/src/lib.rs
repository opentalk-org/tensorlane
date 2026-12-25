//! Validate SQL from schemas or evaluate a query over supplied streams.
//! Logical validation is pure. Query providers read through a scan callback or ordered inputs.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
use arrow_array::RecordBatch;
use futures::Stream;
use tl_api::Query;
use tl_core::{Map, Result};
use tl_graph::{Schema, SqlSpec};
use tl_run::{CommitId, StoreId};
use tl_work::Scan;

/// The owner binds only authorized immutable sources for this query.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct CatalogView {
    pub store: StoreId,
    pub commit: CommitId,
    /// An explicitly bound SQL qualifier, or None for unqualified names.
    pub alias: Option<String>,
    pub tables: Map<String, (tl_core::Hash, InputSchema)>,
}

/// Logical names and types come from the binding. Supply the physical Arrow
/// schema for inline blobs or tensors whose dtype or width is unspecified.
/// The default blob representation is a durable 52-byte descriptor.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct InputSchema {
    pub fields: Schema,
    pub physical: Option<datafusion::arrow::datatypes::SchemaRef>,
    aligned: Option<std::sync::Arc<aligned::Aligned>>,
}

impl From<Schema> for InputSchema {
    fn from(fields: Schema) -> Self {
        Self { fields, physical: None, aligned: None }
    }
}

pub trait Logical {
    /// Resolve a normalized pipeline SELECT from schemas alone, without a catalog.
    fn validate_view(&self, query: &str, inputs: &Map<String, Schema>) -> Result<Schema> {
        validate_view(query, inputs)
    }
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

mod aligned;
mod bind;
mod blobs;
mod columnless;
mod correlated;
mod engine;
mod extremes;
#[cfg(test)]
mod function_tests;
mod incremental;
mod input;
mod map_concat;
mod ordered;
mod ordinal;
mod padded;
mod predicate;
mod pushdown;
mod replay;
mod schema;
mod selection;
mod types;
mod untagged;
mod windows;
pub use types::{arrow as arrow_schema, fields as logical_schema};

pub use bind::predicate_inputs;
pub use engine::{Batches, DataFusion};
pub use incremental::{PartitionCache, ordered_keys};
pub use ordinal::private_name;
pub use schema::{RetryPredicate, check_retry_filter, predicate_columns};
pub use selection::{PreparedQuery, ScanRange, allow_block_subset, export, scan_sources};

/// Infer a pipeline SELECT after the language frontend has bound its tables
/// and literals. This entry point has no catalog or scan capability.
pub fn validate_view(query: &str, inputs: &Map<String, Schema>) -> Result<Schema> {
    schema::validate(query, inputs)
}
