//! What a continuous runner compares to decide whether an edit concerns it.
use super::StreamingState;
use crate::project::{Project, preview};
use std::{path::Path, sync::Arc};
use tl_api::Target;
use tl_core::{Hash, Map, Result, Set, invalid, runtime};
use tl_graph::{Compilation, InputSpec, NodeId, OpKind};
use tl_repo::GitRepository;
use tl_run::{CommitId, Preview};
use tl_store::Store;

fn target_paths(plan: &tl_api::Plan, cfg: &tl_lang::Manifest) -> Result<(Vec<String>, String)> {
    let (paths, preset_branch) = match &plan.selection.target {
        Target::File { path, names } => {
            let paths = if names.is_empty() {
                vec![path.clone()]
            } else {
                names.iter().map(|n| format!("{path}:{n}")).collect()
            };
            (paths, None)
        }
        Target::Preset(name) => {
            let preset = cfg.run.get(name).ok_or_else(|| invalid(format!("unknown run preset {name}")))?;
            (preset.targets.clone(), preset.branch.clone())
        }
    };
    let branch = plan
        .branch
        .clone()
        .or(preset_branch)
        .or_else(|| plan.local_branch.clone())
        .unwrap_or_else(|| cfg.project.branch.clone());
    if !tl_lang::valid_reference(&branch) || branch.starts_with("failed/") {
        return Err(invalid("expected a valid data branch"));
    }
    Ok((paths, branch))
}

/// Collect all upstream `external` (`InputSpec::Editable`) root `NodeId`s in
/// the dependency closure of `target_paths`.
pub(super) fn upstream_external_roots(compilation: &Compilation, paths: &[String]) -> Set<NodeId> {
    let mut stack = Vec::new();
    let tables = &compilation.names.tables;
    let whole = |port: &tl_graph::PortRef| -> Vec<NodeId> {
        port.columns.values().chain([&port.row]).map(|input| input.node.clone()).collect()
    };
    for path in paths {
        if let Some(port) = tables.get(path) {
            stack.extend(whole(port));
        } else if let Some(column) = compilation.names.target(path) {
            // The rows of its table decide which values a column has.
            let table = path.rsplit_once('.').and_then(|(table, _)| tables.get(table));
            stack.extend(column.chain(table.map(|table| &table.row)).map(|input| input.node.clone()));
        } else {
            let prefix = format!("{path}:");
            stack.extend(
                tables.iter().filter(|(name, _)| name.starts_with(&prefix)).flat_map(|(_, port)| whole(port)),
            );
        }
    }
    let mut visited = Set::new();
    let mut externals = Set::new();
    while let Some(id) = stack.pop() {
        if !visited.insert(id.clone()) {
            continue;
        }
        let Some(node) = compilation.graph.nodes.get(&id) else {
            continue;
        };
        if matches!(node.kind, OpKind::Input(InputSpec::Editable)) {
            externals.insert(id);
        }
        for input in node.inputs.values() {
            stack.push(input.node.clone());
        }
    }
    externals
}

type ExternalSnapshot = (Option<CommitId>, String, Map<NodeId, Option<Hash>>);
type InitialCompile = (Arc<Compilation>, Vec<String>, String, Option<String>);

pub(super) fn snapshot_external_hashes<S>(
    store: &Store<S>,
    branch: &str,
    roots: &Set<NodeId>,
) -> Result<ExternalSnapshot> {
    let snap = store.history().read_at(branch, None, false)?;
    let Some(cid) = snap.base().destination.clone() else {
        return Ok((None, String::new(), Map::new()));
    };
    let git_sha = snap.base().manifest.git.git_sha.clone();
    let tables = store.history().read_tables(&snap, roots)?;
    let mut hashes = Map::new();
    for id in roots {
        let content = tables.get(&(id.clone(), String::new())).map(|t| t.root.content.clone());
        hashes.insert(id.clone(), content);
    }
    Ok((Some(cid), git_sha, hashes))
}

pub(super) fn compile_initial(
    streaming: &StreamingState,
    directory: &Path,
    plan: &tl_api::Plan,
    syntax: &tl_leaf::PythonSyntax,
) -> Result<InitialCompile> {
    let repo = GitRepository::open(directory)?;
    let source = repo.at_preview(&plan.source)?;
    let cfg = tl_lang::project_manifest(&source, plan.user_branch.as_deref())?;
    let (paths, branch) = target_paths(plan, &cfg)?;
    let sha = match &plan.source {
        Preview::Commit(rev) => Some(rev.as_str().to_owned()),
        Preview::Tree(_) => None,
    };
    if let Some(ref s) = sha
        && let Some(cached) = streaming.cached_compilation(s)
    {
        return Ok((cached, paths, branch, sha));
    }
    let compiled = preview::compile(&repo, source, &cfg, plan.locked, Some(syntax.clone()), &plan.overrides)?;
    let arc = Arc::new(compiled.current);
    if let Some(ref s) = sha {
        streaming.store_compilation(s.clone(), arc.clone());
    }
    Ok((arc, paths, branch, sha))
}

/// The checkout as the next run will read it. A bare repository has none.
pub(super) struct Checkout {
    pub source: Preview,
    pub local: bool,
}

impl Checkout {
    /// Read the checkout again. A code edit can add tables to `watched`.
    /// Returns whether nothing has changed.
    pub async fn refresh<S: Send + Sync + 'static>(
        &mut self,
        runner: &Project<S>,
        plan: &tl_api::Plan,
        (paths, watched): (&[String], &mut Set<NodeId>),
    ) -> Result<bool> {
        let (streaming, syntax) = (runner.streaming.clone(), runner.syntax.clone());
        let (directory, store) = (runner.repository.clone(), runner.store_directory.clone());
        let (seen, mut plan) = (self.source.clone(), plan.clone());
        let read = move || {
            let source = GitRepository::open(&directory)?.proposed(&store)?;
            if source == seen {
                return Ok((source, None));
            }
            plan.source = source.clone();
            // The run itself reports code that does not compile.
            let compiled = compile_initial(&streaming, &directory, &plan, &syntax).ok();
            Ok::<_, tl_core::Error>((source, compiled))
        };
        let (source, compiled) = tokio::task::spawn_blocking(read).await.map_err(runtime)??;
        if let Some((compiled, ..)) = compiled {
            *watched = upstream_external_roots(&compiled, paths);
        }
        Ok(std::mem::replace(&mut self.source, source) == self.source)
    }
}
