//! SQL planning uses schemas alone. Data queries stream Arrow batches.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
use arrow_array::RecordBatch;
use futures_core::Stream;
use tl_core::{Map, Result};
use tl_graph::{Schema, SourceMap, SqlSpec};
use tl_run::{CommitId, StoreId};
use tl_work::{ResolvedGraph, Scan};

#[derive(Clone, Debug, PartialEq)]
pub enum Scalar {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
}

#[derive(Clone, Debug, Default)]
pub struct Parameters {
    pub positional: Vec<Scalar>,
    pub named: Map<String, Scalar>,
}

#[derive(Clone, Debug)]
pub struct Query {
    pub statement: String,
    pub parameters: Parameters,
}

/// Names are ephemeral. One binding per immutable version, including
/// cross-branch queries. No complete source repository crosses this boundary.
pub struct CatalogView<'a> {
    pub store: &'a StoreId,
    pub commit: &'a CommitId,
    pub graph: &'a ResolvedGraph,
    pub names: &'a SourceMap,
}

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
