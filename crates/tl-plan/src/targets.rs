//! Translate source selectors into anonymous ports before planning. The source
//! map is only a lookup index and is never embedded in the resulting plan.
use crate::CacheRule;
use tl_core::{Error, Map, Result, Set, repo_path};
use tl_graph::{
    ComputeShape, DesiredGraph, InputRef, NodeId, OpKind, OpNode, PortRef, SourceMap, TargetPort,
};

mod cache;
mod statements;

pub use cache::cache_rules;

fn error(msg: impl Into<String>) -> Error {
    Error::Planning(msg.into())
}

fn file(name: &str) -> Result<()> {
    repo_path(name)?;
    if !name.ends_with(".tlane") || name.contains(['*', '?']) {
        return Err(error("expected a repository-relative .tlane file"));
    }
    Ok(())
}

fn projected(table: &PortRef) -> impl Iterator<Item = TargetPort> + '_ {
    std::iter::once(table.row.target())
        .chain(table.columns.iter().filter(|(name, _)| !table.temp.contains(*name)).map(|(_, r)| r.target()))
}

fn named(graph: &DesiredGraph, map: &SourceMap, path: &str) -> Result<Vec<TargetPort>> {
    let Some((module, item)) = path.split_once(':') else {
        return Err(error("expected file.tlane:table"));
    };
    file(module)?;
    if item.is_empty() || item.contains([':', '*', '?']) {
        return Err(error("expected an explicit table name"));
    }
    if let Some(table) = map.tables.get(path) {
        return Ok(projected(table).collect());
    }
    if let Some((prefix, column)) = path.rsplit_once('.')
        && prefix.contains(':')
        && let Some(input) = map.tables.get(prefix).and_then(|t| t.columns.get(column))
    {
        return Ok(vec![input.target()]);
    }
    if let Some((prefix, port)) = path.strip_suffix(']').and_then(|s| s.rsplit_once('['))
        && !port.is_empty()
        && let Some(t) = map.tables.get(prefix)
        && t.row.port.is_none()
        && graph.nodes.get(&t.row.node).is_some_and(|node| node.outputs.contains_key(port))
    {
        return Ok(vec![TargetPort { node: t.row.node.clone(), port: Some(port.into()) }]);
    }
    Err(error(format!("unknown table, port or column {path}")))
}

// Determine sinks relative to a file, so an imported sub-pipeline can also
// be run on its own. Imported namespaces and loop fields are not new roots.
fn terminal(graph: &DesiredGraph, map: &SourceMap, module: &str) -> Result<Vec<TargetPort>> {
    file(module)?;
    let prefix = format!("{module}:");
    let tables: Vec<_> = map
        .tables
        .iter()
        .filter(|(path, t)| {
            !t.ephemeral
                && path.strip_prefix(&prefix).is_some_and(|n| !n.contains(['.', '[']))
                && map.definitions.get(*path).is_none_or(|(owner, _)| owner == module)
        })
        .map(|(_, t)| t)
        .collect();
    let roots: Vec<_> = tables.iter().flat_map(|t| projected(t)).collect();
    if roots.is_empty() {
        return Err(error(format!("no terminal tables in {module}")));
    }
    let mut consumed = Set::new();
    for id in crate::planning::closure(graph, &roots)? {
        for input in graph.nodes[&id].inputs.values() {
            consumed.insert((input.node.clone(), input.port.clone()));
            consumed.insert((input.node.clone(), None));
        }
    }
    Ok(tables
        .into_iter()
        .filter(|t| projected(t).any(|p| !consumed.contains(&(p.node, p.port))))
        .flat_map(projected)
        .collect())
}

/// Resolve explicit `file.tlane` and `file.tlane:var` selectors. Expand a table
/// to the row domain and each non-temp projected column, deduplicating aliases.
pub fn resolve_targets(graph: &DesiredGraph, map: &SourceMap, paths: &[String]) -> Result<Vec<TargetPort>> {
    let mut out = Vec::new();
    let mut seen = Set::new();
    for path in paths {
        let selections =
            if path.contains(':') { named(graph, map, path)? } else { terminal(graph, map, path)? };
        if selections.is_empty() {
            return Err(error(format!("no targets selected by {path}")));
        }
        for t in selections {
            let Some(n) = graph.nodes.get(&t.node) else {
                return Err(error(format!("missing target {path}")));
            };
            if t.port.as_ref().is_some_and(|p| !n.outputs.contains_key(p)) {
                return Err(error(format!("unknown port at {path}")));
            }
            if seen.insert((t.node.clone(), t.port.clone())) {
                out.push(t);
            }
        }
    }
    if out.is_empty() {
        return Err(error("an explicit .tlane target is required"));
    }
    Ok(out)
}
