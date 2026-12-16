//! Public compiler and source tooling. Implementation modules stay private.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
use tl_core::{Hash, Map, Result, Set, digest, invalid, repo_path, runtime};
use tl_graph::{
    ActorId, ActorSpec, Arg, CallSpec, ComputeShape, DesiredGraph, Field, InputRef, InputSpec, LoopBindings,
    LoopExport, NodeId, OpKind, OpNode, PersistMode, PortRef, Schema, SlotKey, SourceMap, TuneHints,
    TypeSpec, lineage,
};
use tl_source::Vfs;
mod codegen;
mod config;
mod leaf;
mod lsp;
mod query;
mod syntax;

mod call;
mod compiler;
mod functions;
mod index;
mod scope;
mod source;
mod tune;
mod value;
use call::Args;
use compiler::{Compiler, Site, build, new_node, physical, port};
use index::{Index, Modules, key, names, parse_in, split, strip};
use syntax::{Binding, Expr, Item};

pub use crate::config::{
    Dep, DependencyStore, Lock, Manifest, Pin, Preset, Project, Python, Rust, lock, package_hash,
    parse as parse_manifest, read as read_manifest,
};
pub use crate::leaf::summary;
pub use crate::lsp::{capabilities, request as editor_request};
pub use crate::syntax::format;

/// Pure type inference for a normalized SELECT over named input schemas.
/// Assembly binds it once. It has no catalog, batch reader or query engine.
pub trait SqlLogicalValidator {
    fn validate(&self, query: &str, inputs: &Map<String, Schema>) -> Result<Schema>;
}

/// Standalone checking supports direct projections and literals. Expressions
/// that require SQL type inference return a schema error.
pub fn compile(snapshot: &dyn Vfs) -> Result<(DesiredGraph, SourceMap)> {
    build(&leaf::Sources::new(snapshot)?, query::Validation::Simple)
}

/// One project compiler. Reuse syntax only for unchanged source bytes.
pub struct Frontend<S> {
    sql: S,
    cache: leaf::SourceCache,
}
impl<S: SqlLogicalValidator> Frontend<S> {
    pub fn new(sql: S) -> Self {
        Self { sql, cache: leaf::SourceCache::default() }
    }

    pub fn compile(&mut self, snapshot: &dyn Vfs) -> Result<(DesiredGraph, SourceMap)> {
        self.cache.with_sources(snapshot, |sources| build(sources, query::Validation::Logical(&self.sql)))
    }
}

/// Editor analysis can inspect provisional types before SQL validation.
pub struct Preview {
    pub graph: DesiredGraph,
    pub map: SourceMap,
}
pub fn analyze(vfs: &dyn Vfs) -> Result<Preview> {
    let (graph, map) = build(&leaf::Sources::new(vfs)?, query::Validation::Preview)?;
    Ok(Preview { graph, map })
}

/// Produce the files for check --codegen from one repository snapshot.
/// Only the caller may write these repository-relative files.
pub fn generate(vfs: &dyn Vfs) -> Result<Map<String, String>> {
    let sources = leaf::Sources::new(vfs)?;
    let (modules, _) = crate::index::parse_in(&sources)?;
    crate::codegen::generate_in(&sources, &modules)
}

#[cfg(test)]
mod tests;
