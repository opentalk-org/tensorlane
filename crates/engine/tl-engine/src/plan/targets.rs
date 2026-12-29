//! Names of targets and inputs, as people write them.
use tl_core::{Error, Map, Result, Set};
use tl_graph::{Compilation, InputSpec, NodeId, OpKind, SourceMap, TargetPort};
use tl_plan::{CacheStatement, PlanRequest, parse_cache, restore_versions};
use tl_run::CommitId;
use tl_types::{Commit, TargetKey};

use super::head::{Resolved, is_commit_id};
use crate::access::Access;
use crate::engine::LocalEngine;

/// Targets that have a name, and those that only have a key.
pub(crate) struct Targets {
    pub paths: Vec<String>,
    pub keys: Vec<TargetPort>,
}

/// Without targets, everything that a file defines.
pub(crate) fn select(names: &SourceMap, targets: &[TargetKey]) -> Targets {
    let mut found = Targets { paths: Vec::new(), keys: Vec::new() };
    if targets.is_empty() {
        let tables = names.tables.iter().filter(|(_, table)| !table.ephemeral);
        let own = |path: &String| {
            names.definitions.get(path).is_none_or(|(file, _)| path.starts_with(&format!("{file}:")))
        };
        let files: Set<_> = tables
            .map(|(path, _)| path)
            .filter(|path| own(path))
            .filter_map(|path| path.split_once(':'))
            .filter(|(_, table)| !table.contains('.'))
            .map(|(file, _)| file.to_owned())
            .collect();
        found.paths.extend(files);
    }
    for target in targets {
        match name(names, target) {
            Some(path) => found.paths.push(path),
            None => found.keys.push(TargetPort { node: target.node.clone(), port: target.port.clone() }),
        }
    }
    found
}

/// The shortest name of a table, or else of a column that has a table of its own.
pub(crate) fn name(names: &SourceMap, target: &TargetKey) -> Option<String> {
    let own = |input: &tl_graph::InputRef| TargetKey::from(input.target()) == *target;
    let tables = names.tables.iter().filter(|(_, table)| own(&table.row)).map(|(path, _)| path.clone());
    tables.min_by_key(String::len).or_else(|| {
        let columns = names.tables.iter().flat_map(|(path, table)| {
            table
                .columns
                .iter()
                .filter(|(_, input)| own(input))
                .map(move |(column, _)| format!("{path}.{column}"))
        });
        columns.min_by_key(String::len)
    })
}

/// How messages and system tables call an operation.
pub(crate) fn label(names: &SourceMap, id: &NodeId, ports: impl Iterator<Item = String>) -> String {
    let mut keys = ports.map(|port| super::head::key(id, &port));
    keys.find_map(|key| name(names, &key)).unwrap_or_else(|| id.0.clone())
}

/// Whether a cache program compares with the code of the last run.
pub(crate) fn compares(cache: Option<&str>) -> Result<bool> {
    let statements = cache.map(parse_cache).transpose()?.unwrap_or_default();
    Ok(statements.iter().any(|statement| matches!(statement, CacheStatement::Keep { .. })))
}

impl LocalEngine {
    /// Replace each `@ref` by the table that the reference names now.
    pub(crate) async fn bind_references(
        &self,
        access: &Access<'_>,
        request: PlanRequest,
        names: SourceMap,
    ) -> Result<Compilation> {
        let mut versions = Map::<NodeId, (TargetPort, CommitId)>::new();
        for (reference, inputs) in request.selected_versions()?.references {
            // From here on the source names commits, which belong to no branch.
            let Resolved { id: commit_id, commit, .. } = self.resolve_for(access, &reference).await?;
            for (id, source) in inputs {
                let port = archived(&commit, &names, &id, &source).ok_or_else(|| {
                    Error::VersionGone(format!("this table does not exist at @{reference}"))
                })?;
                versions.insert(id, (port, commit_id.clone()));
            }
        }
        request.bind_versions(names, versions)
    }

    /// Do the same for the source of an earlier run. What a branch or tag was then is not on record, so only
    /// commit IDs still say what that run read. Names of everything behind other references stay open.
    pub(crate) async fn restore_references(&self, compilation: Compilation) -> Result<Compilation> {
        let mut pins = Map::new();
        for (site, id) in compilation.names.historical.keys().enumerate() {
            let Some(OpKind::Input(InputSpec::Version { source, reference })) =
                compilation.graph.nodes.get(id).map(|node| &node.kind)
            else {
                continue;
            };
            if !is_commit_id(reference) {
                continue;
            }
            let Some(commit) = self.find_commit(reference).await? else { continue };
            if let Some(port) = archived(&commit, &compilation.names, id, source) {
                pins.insert(site as u64, (port, reference.clone()));
            }
        }
        restore_versions(compilation, &pins)
    }
}

/// The table of a commit that a reference in a source means.
fn archived(commit: &Commit, names: &SourceMap, id: &NodeId, source: &TargetPort) -> Option<TargetPort> {
    let known = names.historical.get(id).into_iter().flatten();
    let found = known.filter_map(|name| commit.names.get(name)).next();
    let found = found.cloned().unwrap_or_else(|| TargetKey::from(source));
    let exists = commit.tables.contains_key(&found) && found.port == source.port;
    exists.then_some(TargetPort { node: found.node, port: found.port })
}

pub(crate) fn has_versions(compilation: &Compilation) -> bool {
    let version = |kind: &OpKind| matches!(kind, OpKind::Input(InputSpec::Version { .. }));
    compilation.graph.nodes.values().any(|node| version(&node.kind))
}
