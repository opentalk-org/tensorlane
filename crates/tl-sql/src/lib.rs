//! SQL planning uses schemas alone. Data queries stream Arrow batches.
#![forbid(unsafe_code)]
use tl_core::{Map, Result};
use tl_graph::{DesiredGraph, Schema, SourceMap, SqlSpec};
use tl_plan::{BaseSnapshot, ResolvedGraph};
use tl_run::{CommitId, StoreId};
use tl_store::{ArtifactReader, Batches};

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

pub trait Engine: Sync {
    type Stream: Batches;
    fn query(
        &self,
        request: Query,
        views: &[CatalogView<'_>],
        reader: &impl ArtifactReader,
    ) -> impl Future<Output = Result<Self::Stream>> + Send;
    /// Inputs follow the compiler's ordered $inN slots. No catalog lookup.
    fn view(
        &self,
        spec: &SqlSpec,
        inputs: Vec<impl Batches>,
    ) -> impl Future<Output = Result<Self::Stream>> + Send;
}

/// Historical resolution applies the same KEEP map as the planner to the
/// source map compiled from the selected commit before exposing its tables.
pub fn resolve_historical(
    base: &BaseSnapshot<'_>,
    graph: &DesiredGraph,
    names: &mut SourceMap,
) -> Result<ResolvedGraph> {
    tl_plan::rekey_source_map(graph, names, base.keep_map)?;
    Ok(tl_plan::resolve_commit(base))
}
