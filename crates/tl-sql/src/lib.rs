//! SQL planning uses schemas alone. Data queries stream Arrow batches.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
use arrow_array::RecordBatch;
use futures_core::Stream;
use tl_catalog::{CatalogView, Query};
use tl_core::{Map, Result};
use tl_graph::{Schema, SqlSpec};
use tl_work::Scan;

pub trait Logical {
    /// Resolve a normalized pipeline SELECT from schemas alone, without a catalog.
    fn validate_view(&self, query: &str, inputs: &Map<String, Schema>) -> Result<Schema>;
    /// Pure, read-only SELECT/EXPLAIN validation with literal binding.
    fn describe(&self, query: &Query, schemas: &Map<String, Schema>) -> Result<Schema>;
}

/// Execute a bound query with one read-only callback. Fetching batches
/// is lazy. Dropping the stream stops demand for further input.
pub trait Engine: Sync {
    type Output: Stream<Item = Result<RecordBatch>> + Send;

    fn query<B>(
        &self,
        request: Query,
        views: &[CatalogView<'_>],
        read: impl Fn(Scan<'_>) -> B + Send + Sync,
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
        inputs: Vec<impl Stream<Item = Result<RecordBatch>> + Send + 'static>,
    ) -> Self::Output;
}
