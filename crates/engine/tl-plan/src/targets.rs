//! Translate source selectors into anonymous ports before planning. The source
//! map is only a lookup index and is never embedded in the resulting plan.
use crate::CacheRule;
use tl_core::{Error, Map, Result, Set, repo_path};
use tl_graph::{
    ComputeShape, DesiredGraph, InputRef, InputSpec, NodeId, OpKind, OpNode, PortRef, SourceMap, TargetPort,
};

mod cache;
pub(super) mod statements;

pub(super) use cache::cache_rules;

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

fn stored(graph: &DesiredGraph, input: &InputRef) -> bool {
    graph.nodes.get(&input.node).is_none_or(|node| node.persist.durable())
}

/// The parts of a table that a run stores. The rows of a temporary table are
/// not, but a `store` or `disk` column computed over them is.
fn projected<'a>(graph: &DesiredGraph, table: &'a PortRef) -> impl Iterator<Item = &'a InputRef> {
    let columns = table.columns.iter().filter(|(name, _)| !table.temp.contains(*name)).map(|(_, r)| r);
    let stored = move |r: &&InputRef| !table.ephemeral || r.node != table.row.node && stored(graph, r);
    std::iter::once(&table.row).chain(columns).filter(stored)
}

/// A loop that returns several tables has no rows of its own.
fn returned<'a>(
    graph: &DesiredGraph,
    map: &'a SourceMap,
    path: &str,
    table: &'a PortRef,
) -> Vec<&'a PortRef> {
    let several = table.row.port.is_none()
        && graph
            .nodes
            .get(&table.row.node)
            .is_some_and(|node| matches!(node.kind, OpKind::Loop { .. }) && !node.outputs.contains_key(""));
    if !several {
        return vec![table];
    }
    let prefix = format!("{path}.");
    let own = map.tables.range(prefix.clone()..).take_while(|(name, _)| name.starts_with(&prefix));
    own.map(|(_, t)| t).filter(|t| t.row.node == table.row.node).collect()
}

fn table_origins(t: &PortRef, origins: &mut Set<String>) {
    t.collect_origins(origins, t.column_origins.keys().filter(|n| !t.temp.contains(*n)).map(String::as_str));
}

fn named<'a>(
    graph: &DesiredGraph,
    map: &'a SourceMap,
    path: &str,
    origins: &mut Set<String>,
) -> Result<Vec<&'a InputRef>> {
    let Some((module, item)) = path.split_once(':') else {
        return Err(error("expected file.tlane:table"));
    };
    file(module)?;
    if item.is_empty() || item.contains([':', '*', '?', '[', ']']) {
        return Err(error("expected an explicit table name"));
    }
    let mut refs: Vec<_> =
        map.target(path).ok_or_else(|| error(format!("unknown table or column {path}")))?.collect();
    if let Some(t) = map.tables.get(path) {
        table_origins(t, origins);
        if t.row.port.is_none() && t.columns.is_empty() {
            refs = returned(graph, map, path, t).into_iter().flat_map(|t| projected(graph, t)).collect();
        }
    } else if let Some((parent, name)) = path.rsplit_once('.') {
        let table = &map.tables[parent];
        table.collect_origins(origins, [name]);
        // A computed historical field has a separate pin. Its row domain
        // must remain addressable even when selected as the sole target.
        if map.historical.contains_key(&table.row.node) && table.columns[name].node != table.row.node {
            refs.push(&table.row);
        }
    }
    Ok(refs)
}

// Determine sinks relative to a file, so an imported sub-pipeline can also
// be run on its own. Imported namespaces and loop fields are not new roots.
fn terminal<'a>(
    graph: &DesiredGraph,
    map: &'a SourceMap,
    module: &str,
    origins: &mut Set<String>,
) -> Result<Vec<&'a InputRef>> {
    file(module)?;
    let prefix = format!("{module}:");
    let tables: Vec<_> = map
        .tables
        .range(prefix.clone()..)
        .take_while(|(path, _)| path.starts_with(&prefix))
        .filter(|(path, t)| {
            projected(graph, t).next().is_some()
                && path.strip_prefix(&prefix).is_some_and(|n| !n.contains('.'))
                && map.definitions.get(*path).is_none_or(|(owner, _)| owner == module)
        })
        .flat_map(|(path, t)| returned(graph, map, path, t))
        // Every public projection is either terminal or feeds another
        // terminal. Collect access requirements before collapsing equal
        // nodes, since consuming one alias can hide an independent sink.
        .inspect(|t| table_origins(t, origins))
        .collect();
    let roots: Vec<_> = tables.iter().flat_map(|t| projected(graph, t)).map(InputRef::target).collect();
    if roots.is_empty() {
        return Err(error(format!("no terminal tables in {module}")));
    }
    let mut consumed = Set::new();
    for id in crate::planning::closure(graph, &roots)? {
        for input in graph.nodes[&id].inputs.values() {
            consumed.insert((&input.node, input.port.as_ref()));
            consumed.insert((&input.node, None));
        }
    }
    Ok(tables
        .into_iter()
        .filter(|t| projected(graph, t).any(|p| !consumed.contains(&(&p.node, p.port.as_ref()))))
        .flat_map(|t| projected(graph, t))
        .collect())
}

/// Resolve explicit `file.tlane` and `file.tlane:var` selectors. Expand a table
/// to the row domain and each non-temp projected column, deduplicating aliases.
pub(super) fn resolve_targets(
    graph: &DesiredGraph,
    map: &SourceMap,
    paths: &[String],
    origins: &mut Set<String>,
    columns: &mut Map<NodeId, Set<usize>>,
) -> Result<Vec<TargetPort>> {
    let mut out = Vec::new();
    let mut seen = Set::new();
    for path in paths {
        if map.tables.get(path).is_some_and(|table| table.ephemeral) {
            return Err(error(format!(
                "{path} has temporary rows and cannot be run, declare it with store let"
            )));
        }
        let selections = if path.contains(':') {
            named(graph, map, path, origins)?
        } else {
            terminal(graph, map, path, origins)?
        };
        if selections.is_empty() {
            return Err(error(format!("no targets selected by {path}")));
        }
        if path.contains(':')
            && !map.tables.contains_key(path)
            && !selections.iter().all(|r| stored(graph, r))
        {
            return Err(error(format!("{path} is temporary and cannot be run, declare it with store")));
        }
        for t in selections {
            let Some(n) = graph.nodes.get(&t.node) else {
                return Err(error(format!("missing target {path}")));
            };
            if t.port.as_ref().is_some_and(|p| !n.outputs.contains_key(p)) {
                return Err(error(format!("unknown port at {path}")));
            }
            if let Some(i) = t.column
                && matches!(n.kind, OpKind::Input(InputSpec::Version { .. }))
            {
                columns.entry(t.node.clone()).or_default().insert(i);
            }
            if seen.insert((&t.node, &t.port)) {
                out.push(t.target());
            }
        }
    }
    if out.is_empty() {
        return Err(error("an explicit .tlane target is required"));
    }
    Ok(out)
}
