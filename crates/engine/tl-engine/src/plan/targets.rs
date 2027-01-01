//! Names of targets and inputs, as people write them.
use std::cmp::Reverse;

use tl_core::{Error, Map, Result, Set, invalid};
use tl_graph::{Compilation, InputRef, InputSpec, NodeId, OpKind, PortRef, SourceMap, TargetPort};
use tl_plan::{CacheStatement, PlanRequest, parse_cache, restore_versions};
use tl_run::CommitId;
use tl_types::{Commit, TargetKey};

use super::head::{Resolved, is_commit_id};
use crate::access::Access;
use crate::engine::LocalEngine;
use crate::sql::names_column;

/// Everything behind a table or column: its rows, and the columns that an `extend` keeps elsewhere.
fn backing(names: &SourceMap, path: &str) -> Set<TargetKey> {
    names.target(path).into_iter().flatten().map(|input| TargetKey::from(input.target())).collect()
}

/// Whether a table over temporary rows keeps this column in a table of its own.
fn keeps(table: &PortRef, column: &str, input: &InputRef) -> bool {
    !table.temp.contains(column) && input.node != table.row.node
}

/// Whether a run can be asked for this name. Temporary rows have none, and neither do their columns that nobody keeps.
fn runnable(names: &SourceMap, path: &str) -> bool {
    if let Some(table) = names.tables.get(path) {
        return !table.ephemeral;
    }
    let column = path.rsplit_once('.').and_then(|(table, column)| {
        let table = names.tables.get(table)?;
        Some(!table.ephemeral || keeps(table, column, table.columns.get(column)?))
    });
    column.unwrap_or(true)
}

/// What `file.tlane:table`, `file.tlane:table.column` or `file.tlane` names. A table stands for its rows and all of
/// its columns that are kept, a column for the table that has its values, and a file for everything in it that is
/// kept, which can be a column over temporary rows. A name comes once for each target behind it.
pub fn resolve(names: &SourceMap, item: &str) -> Result<Vec<(String, TargetKey)>> {
    let all = |name: &str| backing(names, name).into_iter().map(|target| (name.to_owned(), target)).collect();
    if let Some(input) = names.target(item).and_then(|mut inputs| inputs.next()) {
        // Only the commit tells which columns the table of an older version has, and a target cannot say which one
        // is meant. A column with a table of its own is looked up there like any other.
        let row = item.rsplit_once('.').and_then(|(table, _)| Some(&names.tables.get(table)?.row.node));
        let within = !names.tables.contains_key(item) && row == Some(&input.node);
        if within && names.historical.contains_key(&input.node) {
            return Err(invalid(format!(
                "{item} is a column of an older version, whose tables run as a whole"
            )));
        }
        return Ok(all(item));
    }
    let file = format!("{item}:");
    let tables =
        names.tables.iter().filter(|(name, _)| name.starts_with(&file) && !names.unresolved.contains(*name));
    let found = tables.flat_map(|(name, table)| -> Vec<_> {
        if !table.ephemeral {
            return all(name);
        }
        let columns = table.columns.iter().filter(|(column, input)| keeps(table, column, input));
        columns.map(|(column, input)| (format!("{name}.{column}"), TargetKey::from(input.target()))).collect()
    });
    let found: Vec<_> = found.collect();
    if found.is_empty() {
        return Err(Error::NotFound(format!("the source defines no {item}")));
    }
    Ok(found)
}

/// Targets that have a name, and those that only have a key.
pub(crate) struct Targets {
    pub paths: Vec<String>,
    pub keys: Vec<TargetPort>,
}

/// Without targets, everything that a file defines. `limit` has the only names that the caller may use, if there is
/// a limit.
pub(crate) fn select(names: &SourceMap, targets: &[TargetKey], limit: Option<&Set<String>>) -> Targets {
    let mut found = Targets { paths: Vec::new(), keys: Vec::new() };
    if targets.is_empty() {
        let kept = |table: &PortRef| {
            !table.ephemeral || table.columns.iter().any(|(column, input)| keeps(table, column, input))
        };
        let tables = names.tables.iter().filter(|(_, table)| kept(table));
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
    // A name must not bring in what nobody asked for, such as the columns that another table adds to the same rows.
    // Those that stand for the most say best what was asked for. Several can stand for the same, such as a table and
    // a column in it, and then the caller asked for one that it may use.
    let asked: Set<_> = targets.iter().cloned().collect();
    let columns = limit.into_iter().flatten().filter(|item| !names.tables.contains_key(*item));
    let within = names.tables.keys().chain(columns).filter_map(|path| {
        let own = backing(names, path);
        let foreign = limit.is_some_and(|items| !items.contains(path));
        let fits = runnable(names, path) && !own.is_empty() && own.is_subset(&asked);
        fits.then_some((foreign, Reverse(own.len()), path.len(), path, own))
    });
    let mut within: Vec<_> = within.collect();
    within.sort();
    let mut covered = Set::new();
    for target in targets {
        if covered.contains(target) {
            continue;
        }
        if let Some((.., path, own)) = within.iter().find(|(.., own)| own.contains(target)) {
            found.paths.push((*path).clone());
            covered.extend(own.iter().cloned());
        } else if let Some(path) =
            column_names(names, target).filter(|path| runnable(names, path)).min_by_key(String::len)
        {
            found.paths.push(path);
            covered.insert(target.clone());
        } else {
            found.keys.push(TargetPort { node: target.node.clone(), port: target.port.clone() });
            covered.insert(target.clone());
        }
    }
    found
}

/// The shortest name of a table, or else of a column that has a table of its own.
pub(crate) fn name(names: &SourceMap, target: &TargetKey) -> Option<String> {
    let own = |table: &PortRef| TargetKey::from(table.row.target()) == *target;
    let tables = names.tables.iter().filter(|(_, table)| own(table)).map(|(path, _)| path.clone());
    tables.min_by_key(String::len).or_else(|| column_names(names, target).min_by_key(String::len))
}

/// Names of the columns with values from this table.
fn column_names(names: &SourceMap, target: &TargetKey) -> impl Iterator<Item = String> {
    names.tables.iter().flat_map(move |(path, table)| {
        let own = table.columns.iter().filter(move |(_, input)| TargetKey::from(input.target()) == *target);
        own.map(move |(column, _)| format!("{path}.{column}"))
    })
}

/// `name` of everything in a source, for whoever asks about most of it.
pub(super) struct Names(Map<TargetKey, String>);

impl Names {
    pub fn new(names: &SourceMap) -> Self {
        let (mut tables, mut columns) = (Map::new(), Map::new());
        let shortest = |known: &mut Map<TargetKey, String>, target: TargetKey, name: String| {
            let known = known.entry(target).or_insert_with(|| name.clone());
            if name.len() < known.len() {
                *known = name;
            }
        };
        for (path, table) in &names.tables {
            shortest(&mut tables, table.row.target().into(), path.clone());
            for (column, input) in &table.columns {
                shortest(&mut columns, input.target().into(), format!("{path}.{column}"));
            }
        }
        columns.extend(tables);
        Self(columns)
    }

    pub fn get(&self, target: &TargetKey) -> Option<&String> {
        self.0.get(target)
    }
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
            versions.extend(self.referenced(access, &names, &reference, &inputs).await?);
        }
        request.bind_versions(names, versions)
    }

    /// The tables that a reference names now, for each place in the source that reads them.
    pub(super) async fn referenced(
        &self,
        access: &Access<'_>,
        names: &SourceMap,
        reference: &str,
        inputs: &[(NodeId, TargetPort)],
    ) -> Result<Map<NodeId, (TargetPort, CommitId)>> {
        // From here on the source names commits, which belong to no branch.
        let Resolved { id: commit_id, commit, .. } = self.resolve_for(access, reference).await?;
        let mut versions = Map::new();
        for (id, source) in inputs {
            let port = archived(&commit, names, id, source);
            // Whether the table exists is already an answer.
            access.reads_version(port.iter().flat_map(|port| table_names(&commit, port)))?;
            let port =
                port.ok_or_else(|| Error::VersionGone(format!("this table does not exist at @{reference}")))?;
            versions.insert(id.clone(), (port, commit_id.clone()));
        }
        Ok(versions)
    }

    /// Do the same as `bind_references` for the source of an earlier run. What a branch or tag was then is not on
    /// record, so only commit IDs still say what that run read. Names of everything behind other references stay open.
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

/// The tables that show a stored result in a commit. A column that is kept elsewhere belongs to its table, unless that
/// only borrows it from another one.
fn table_names(commit: &Commit, port: &TargetPort) -> Vec<String> {
    let target = TargetKey { node: port.node.clone(), port: port.port.clone() };
    let named = commit.names.iter().filter(|(_, of)| **of == target).map(|(name, _)| name);
    let (columns, tables): (Vec<_>, Vec<_>) = named.partition(|name| names_column(commit, name));
    if tables.is_empty() {
        return columns.iter().filter_map(|name| Some(name.rsplit_once('.')?.0.to_owned())).collect();
    }
    tables.into_iter().cloned().collect()
}

pub(crate) fn has_versions(compilation: &Compilation) -> bool {
    let version = |kind: &OpKind| matches!(kind, OpKind::Input(InputSpec::Version { .. }));
    compilation.graph.nodes.values().any(|node| version(&node.kind))
}
