//! Compile a repository snapshot into a Compilation or return diagnostics.
//! Reads the supplied Vfs and calls a schema validator. No direct filesystem, network or store access.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
pub use config::schema::{
    AppConfig, Dep, DependencyStore, Lock, Manifest, PackageInputs, Pin, Preset, Project, Python, Root, Rust,
    System,
};
pub use config::{
    allocate_files, allocate_roots, inherited_workspace, lock, package_hash, package_inputs, parse_manifest,
    project_manifest, project_pins, read_manifest, reference as valid_reference, verify_lock,
};
pub use diagnostics::Observed;
pub use query::SqlLogicalValidator;
use serde::Serialize;
use tl_leaf::{self as leaf, PythonSyntax};

pub use sample::check_sample;
use tl_core::{Hash, Map, Result};
use tl_graph::{Compilation, Schema, SourceMap};
use tl_source::Vfs;

/// One project compiler. Reuse syntax only for unchanged source bytes.
pub struct Frontend<S> {
    sql: S,
    cache: cache::SourceCache,
}
impl<S: SqlLogicalValidator> Frontend<S> {
    pub fn new(sql: S) -> Self {
        Self { sql, cache: cache::SourceCache::default() }
    }

    /// Reuse path-local Python parsing across short-lived compiler tasks.
    pub fn with_python_syntax(mut self, syntax: PythonSyntax) -> Self {
        self.cache.leaves.shared = Some(syntax);
        self
    }

    /// Compile one repository snapshot. Each historical reference keeps a
    /// separate graph input until the planner binds its archived producer.
    pub fn compile(&mut self, snapshot: &dyn Vfs) -> Result<Compilation> {
        self.cache.with_sources(snapshot, |sources, cache| {
            build(sources, cache, &self.sql, &mut Diagnostics::default(), None)
        })
    }

    /// Use the same compiler with additional diagnostics for check and the editor.
    pub fn check(&mut self, snapshot: &dyn Vfs) -> Result<Check> {
        self.check_with(snapshot, &mut |_| {})
    }
}

/// Repository files and URLs read by the root project, including loop bodies.
pub fn data_files(graph: &tl_graph::DesiredGraph, files: &mut crate::Set<String>) {
    use tl_graph::{InputSpec, OpKind};
    for node in graph.nodes.values() {
        match &node.kind {
            OpKind::Loop { body, .. } => data_files(body, files),
            OpKind::Input(InputSpec::External { uri, .. }) if !uri.starts_with('@') => {
                files.insert(uri.clone());
            }
            _ => (),
        }
    }
}

/// Check folded inputs of some operations after macro expansion, including loop bodies.
/// Private paths must not leave the checkout, even in a proposal.
pub fn portable<'a>(nodes: impl IntoIterator<Item = &'a tl_graph::OpNode>) -> Result<()> {
    use tl_graph::{InputSpec, OpKind};
    for node in nodes {
        match &node.kind {
            OpKind::Loop { body, .. } => body.nodes.values().try_for_each(|node| portable([node]))?,
            OpKind::Input(InputSpec::External { uri, .. })
                if tl_core::repo_path(uri).is_err()
                    && !["https://", "s3://", "gs://", "r2://", "hf://"]
                        .iter()
                        .any(|scheme| uri.starts_with(scheme)) =>
            {
                return Err(tl_core::invalid(
                    "hosted inputs must use remote URLs or repository-relative paths",
                ));
            }
            _ => (),
        }
    }
    Ok(())
}

pub struct Check {
    pub compilation: Option<Compilation>,
    pub diagnostics: Vec<Diagnostic>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    Error,
    Warning,
}

/// Offsets are UTF-8 bytes within the supplied snapshot.
#[derive(Clone, PartialEq, Eq, Debug, Serialize)]
pub struct Diagnostic {
    pub file: String,
    pub offset: usize,
    pub line: usize,
    pub column: usize,
    pub severity: Severity,
    pub code: &'static str,
    pub message: String,
}

/// Produce the files for check --codegen from one repository snapshot.
/// Only the caller may write these repository-relative files.
pub fn generate(vfs: &dyn Vfs) -> Result<Map<String, String>> {
    let sources = leaf::Sources::new(vfs)?;
    let mut cache = Map::new();
    let (modules, _) = crate::index::parse_in(&sources, &mut cache)?;
    crate::codegen::generate_in(&sources, &modules)
}

/// Row types for clients, as Python, TypeScript or Rust source.
pub fn row_types(vfs: &dyn Vfs, language: &str) -> Result<String> {
    rowtypes::generate(&leaf::Sources::new(vfs)?, language)
}

/// Only these non-fatal findings can be disabled.
pub const WARNINGS: &[&str] = &[
    "unused-import",
    "unused-parameter",
    "unused-temp",
    "short-sql-alias",
    "filtered-left-join",
    "unordered-limit",
    "global-list",
    "disjoint-record-reads",
    "worker-cache",
    "mutable-global",
];

// Private compiler modules and shared implementation imports.
mod codegen;
mod diagnostics;
use diagnostics::Diagnostics;
mod cache;
mod config;
mod lint;

mod query;
mod rowtypes;
use tl_syntax as syntax;
mod sample;

mod call;
mod compiler;
mod functions;
mod index;
mod scope;
mod source;
mod tune;
mod value;

use compiler::{Compiler, build, new_node, port};
use index::{Index, Modules};
pub use index::{import_path, key, namespace, physical, split};
pub use query::{Dependencies as SqlDependencies, dependencies as sql_dependencies};
use syntax::{Binding, Expr, Item};

use tl_syntax::names;
use tune::Site;

use tl_core::{Set, digest, invalid, repo_path, runtime};
use tl_graph::{
    ActorId, ActorSpec, Arg, CallSpec, ComputeShape, DesiredGraph, Field, InputRef, InputSpec, LoopBindings,
    LoopExport, NodeId, OpKind, OpNode, PersistMode, PortRef, SlotKey, TuneHints, TypeSpec, lineage,
};

#[cfg(test)]
mod tests;
