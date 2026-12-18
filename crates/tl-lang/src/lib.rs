//! Compile a repository snapshot into a Compilation or return diagnostics and editor results.
//! Reads the supplied Vfs and calls a schema validator. No direct filesystem, network or store access.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
pub use leaf::{PythonSyntax, rust_worker};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tl_core::{Hash, Map, Result};
use tl_graph::{Compilation, Schema, SourceMap};
use tl_source::Vfs;

/// Pure type inference for a normalized SELECT over named input schemas.
/// Assembly binds it once. It has no catalog, batch reader or query engine.
pub trait SqlLogicalValidator {
    fn validate(&self, query: &str, inputs: &Map<String, Schema>) -> Result<Schema>;
}

impl<F> SqlLogicalValidator for F
where
    F: Fn(&str, &Map<String, Schema>) -> Result<Schema>,
{
    fn validate(&self, query: &str, inputs: &Map<String, Schema>) -> Result<Schema> {
        self(query, inputs)
    }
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

    /// Reuse path-local Python parsing across short-lived compiler tasks.
    pub fn with_python_syntax(mut self, syntax: PythonSyntax) -> Self {
        self.cache.shared = Some(syntax);
        self
    }

    /// Check the full repository. Every SQL view uses this frontend's validator.
    /// Editors can pass the returned names to `editor_request` for the same snapshot.
    pub fn compile(&mut self, snapshot: &dyn Vfs) -> Result<Compilation> {
        self.lower(snapshot, false)
    }

    /// Keep historical occurrences distinct until the planner binds their
    /// archived ports. The resulting local slots must be resolved before use.
    pub fn compile_proposal(&mut self, snapshot: &dyn Vfs) -> Result<Compilation> {
        self.lower(snapshot, true)
    }

    fn lower(&mut self, snapshot: &dyn Vfs, proposal: bool) -> Result<Compilation> {
        self.cache.with_sources(snapshot, |sources| {
            build(sources, &self.sql, &mut Diagnostics::default(), None, proposal)
        })
    }

    /// Use the same compiler with additional diagnostics for check and the editor.
    pub fn check(&mut self, snapshot: &dyn Vfs) -> Result<Check> {
        self.check_with(snapshot, &mut |_| {})
    }

    fn check_with(&mut self, snapshot: &dyn Vfs, record: &mut dyn FnMut(&SourceMap)) -> Result<Check> {
        self.cache.with_sources(snapshot, |sources| {
            let mut out = Diagnostics::default();
            let compilation = match build(sources, &self.sql, &mut out, Some(record), false) {
                Ok(checked) => Some(checked),
                Err(error) => {
                    sources.ensure_current()?;
                    out.fallback(sources, error);
                    None
                }
            };
            Ok(Check { compilation, diagnostics: out.into_items(sources) })
        })
    }

    pub fn editor_request(
        &mut self,
        snapshot: &dyn Vfs,
        path: &str,
        method: &str,
        params: &Value,
    ) -> Result<Value> {
        Editor::default().request(self, snapshot, path, method, params)
    }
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
    let (modules, _) = crate::index::parse_in(&sources)?;
    crate::codegen::generate_in(&sources, &modules)
}

// Source tooling

pub fn format(source: &str) -> Result<String> {
    syntax::format(source)
}

pub fn summary(file: &str, text: &str, symbol: &str) -> Result<Option<String>> {
    leaf::summary(file, text, symbol)
}

pub fn capabilities() -> Value {
    lsp::capabilities()
}

/// Supply checked names for this snapshot, or `None` for syntax-based editing.
pub fn editor_request(
    vfs: &dyn Vfs,
    path: &str,
    method: &str,
    params: &Value,
    names: Option<&SourceMap>,
) -> Result<Value> {
    lsp::request(vfs, path, method, params, names)
}

// Tracked project configuration
pub use config::{project_pins, reference as valid_reference};

/// Apply the machine fallback only when the tracked project omits a branch.
pub fn project_manifest(vfs: &dyn Vfs, fallback: Option<&str>) -> Result<Manifest> {
    let source =
        if vfs.paths().iter().any(|name| name == "tl.toml") { vfs.text("tl.toml")? } else { String::new() };
    let mut cfg = parse_manifest(&source)?;
    if let Some(branch) = fallback {
        let table: toml::Table = config::decode(&source, "tl.toml")?;
        if table.get("project").and_then(|p| p.get("branch")).is_none() {
            cfg.project.branch = branch.to_owned();
        }
    }
    Ok(cfg)
}

pub fn parse_manifest(src: &str) -> Result<Manifest> {
    config::parse(src)
}

pub fn read_manifest(vfs: &dyn Vfs) -> Result<Manifest> {
    let sources = leaf::Sources::new(vfs)?;
    let modules = if sources.contains("tl.toml") { Map::new() } else { parse_in(&sources)?.0 };
    config::read_in(&sources, &modules)
}

pub fn lock(vfs: &dyn Vfs, cfg: &Manifest) -> Result<Lock> {
    config::lock_in(&leaf::Sources::new(vfs)?, cfg)
}

/// Require every package input and generated lock, including workspaces
/// omitted from an otherwise valid lock file.
pub fn verify_lock(vfs: &dyn Vfs, cfg: &Manifest, pins: &Lock) -> Result<()> {
    verify_inputs(&package_inputs(vfs, cfg)?, pins)
}

fn verify_inputs(inputs: &PackageInputs, pins: &Lock) -> Result<()> {
    for path in inputs.hashes.keys().chain(inputs.outputs.values()) {
        if !pins.packages.contains_key(path) {
            return Err(invalid(format!("{path}: missing package pin, use tl check --update-lock")));
        }
    }
    Ok(())
}

/// Hash manifest semantics, excluding comments and ordinary Python code.
pub fn package_hash(vfs: &dyn Vfs, name: &str) -> Result<Hash> {
    config::package_hash_in(&leaf::Sources::new(vfs)?, name)
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Manifest {
    pub project: Project,
    pub deps: Map<String, Dep>,
    pub run: Map<String, Preset>,
    pub python: Option<Python>,
    pub rust: Option<Rust>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Project {
    pub branch: String,
    pub require_clean_git_refs: Vec<String>,
}
impl Default for Project {
    fn default() -> Self {
        Self { branch: "main".into(), require_clean_git_refs: vec!["main".into(), "v*".into()] }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Dep {
    pub git: String,
    pub rev: String,
    pub store: Option<DependencyStore>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum DependencyStore {
    Enabled(bool),
    Named(String),
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Preset {
    pub targets: Vec<String>,
    pub branch: Option<String>,
    pub cache: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Python {
    pub requires: Option<String>,
    #[serde(default = "uv_lock")]
    pub lockfile: String,
}
fn uv_lock() -> String {
    "uv.lock".into()
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Rust {
    pub toolchain: Option<String>,
    pub profile: Option<String>,
    #[serde(default = "cargo_lock")]
    pub lockfile: String,
}
fn cargo_lock() -> String {
    "Cargo.lock".into()
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Lock {
    #[serde(skip_serializing_if = "Map::is_empty")]
    pub packages: Map<String, Hash>,
    pub deps: Map<String, Pin>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Pin {
    pub git: String,
    pub rev: String,
    pub sha: String,
}

// Private compiler modules and shared implementation imports.
mod codegen;
mod diagnostics;
use diagnostics::Diagnostics;
mod config;
mod leaf;
mod lint;
mod lsp;
pub use lsp::Editor;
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
use compiler::{Compiler, Site, build, new_node, physical, port};
use index::{Index, Modules, key, names, parse_in, split, strip};
use syntax::{Binding, Expr, Item};

use tl_core::{Set, digest, invalid, repo_path, runtime};
use tl_graph::{
    ActorId, ActorSpec, Arg, CallSpec, ComputeShape, DesiredGraph, Field, InputRef, InputSpec, LoopBindings,
    LoopExport, NodeId, OpKind, OpNode, PersistMode, PortRef, SlotKey, TuneHints, TypeSpec, lineage,
};

#[cfg(test)]
mod tests;

/// Hash every manifest, but resolve only one lock per package workspace.
#[derive(Default)]
pub struct PackageInputs {
    pub hashes: Map<String, Hash>,
    pub outputs: Map<String, String>,
}

pub fn package_inputs(vfs: &dyn Vfs, cfg: &Manifest) -> Result<PackageInputs> {
    config::packages_in(&leaf::Sources::new(vfs)?, cfg)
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
