//! Resolve only the mounted occurrences selected by this proposal. Stop at
//! each imported node so its producers need no additional data grants.
use super::{DependencyStore, Error, Map, Result, Set, Store, invalid};
use std::ops::ControlFlow;
use tl_catalog::{Origin, ResolvedNode, ResolvedTable};
use tl_graph::{ComputeShape, InputRef, NodeId, OpKind, PortRef, SourceMap};
use tl_plan::PlanRequest;
use tl_store::PlanningBase;

mod actors;
mod own;
pub(super) use actors::select;

pub(super) type Required = Map<String, (String, Option<String>)>;

pub(super) fn collect(required: &mut Required, prefix: &str, cfg: &tl_lang::Manifest, pins: &tl_lang::Lock) {
    for (alias, dep) in &cfg.deps {
        let remote = match &dep.store {
            None | Some(DependencyStore::Enabled(false)) => continue,
            Some(DependencyStore::Named(mode)) if mode == "fallback" => continue,
            Some(DependencyStore::Named(mode)) if mode.contains(':') => Some(mode.clone()),
            _ => None,
        };
        required.insert(format!("{prefix}@{alias}/"), (pins.deps[alias].sha.to_ascii_lowercase(), remote));
    }
}

/// Bind each selected mount to its snapshot. Returns a mount whose tables have
/// no predictable identity before their copy exists, such as filtered ones. All
/// needed downloads are then in `base`, and no plan is possible without them.
pub(super) fn bind<S>(
    store: &Store<S>,
    required: &Required,
    names: &SourceMap,
    plan: &PlanRequest,
    base: &mut PlanningBase,
    copies: &mut Map<String, String>,
    lookups: &Set<(NodeId, String)>,
) -> Result<Option<String>> {
    let selected = plan.origins.iter().filter(|m| required.contains_key(*m)).collect::<Vec<_>>();
    if selected.is_empty() {
        return Ok(None);
    }
    let missing =
        |m: &str| Error::VersionGone(format!("missing required snapshot for {}", m.trim_end_matches('/')));
    let mut unpredicted = None;
    let mut imported = Map::new();
    let mut mounted = Set::new();
    for (path, t) in &names.tables {
        if selected.iter().any(|m| path.starts_with(m.as_str())) {
            mounted.insert(t.row.node.clone());
            mounted.extend(stored(t).map(|(_, r)| r.node.clone()));
        }
    }
    for id in own::nodes(store, required, (names, &selected), &mounted, copies)? {
        mounted.remove(&id);
    }
    let mut pending = plan.targets.iter().map(|t| t.node.clone()).collect::<Set<_>>();
    pending.extend(lookups.iter().map(|(id, _)| id.clone()));
    let mut visited = Set::new();
    while let Some(id) = pending.pop_first() {
        if visited.insert(id.clone()) && !mounted.contains(&id) {
            let node = plan.graph.nodes.get(&id).ok_or(Error::PlanStale)?;
            pending.extend(node.inputs.values().map(|i| i.node.clone()));
        }
    }
    let visited = visited.intersection(&mounted).cloned().collect::<Set<_>>();
    for &mount in &selected {
        let (sha, remote) = &required[mount];
        if sha.is_empty() {
            return Err(missing(mount));
        }
        let paths = names
            .tables
            .iter()
            .filter_map(|(name, t)| {
                let path = name.strip_prefix(mount)?;
                let mut nodes = stored(t).map(|(_, r)| &r.node).chain([&t.row.node]);
                (!path.starts_with('@') && !t.ephemeral && nodes.any(|id| visited.contains(id)))
                    .then(|| path.to_owned())
            })
            .collect::<Set<_>>();
        if paths.is_empty() && copies.keys().any(|parent| parent != mount && mount.starts_with(parent)) {
            continue;
        }
        let prior = copies.get(mount);
        if plan.retry.is_some() && prior.is_none() {
            return Err(Error::PlanStale);
        }
        let (copy, origin, tables) = store
            .history()
            .dependency(sha, remote.as_deref(), prior, &paths, &mut base.downloads)?
            .ok_or_else(|| missing(mount))?;
        let copied = copy.is_some();
        if let Some(copy) = copy {
            copies.insert(mount.clone(), copy);
        }
        let mut matched = Set::new();
        let mut needed = Set::new();
        for path in &paths {
            let table = &names.tables[&format!("{mount}{path}")];
            let row = &table.row;
            let port = row.port.clone().unwrap_or_default();
            let nodes = stored(table).map(|(_, r)| &r.node).chain([&row.node]);
            needed.extend(nodes.filter(|id| visited.contains(*id)).cloned());
            if !visited.contains(&row.node) {
                continue;
            }
            let Some(t) = tables.get(path) else { continue };
            let outputs = &plan.graph.nodes[&row.node].outputs;
            if table.schema != t.schema
                || outputs.get(&port) != Some(&t.schema)
                || table
                    .schema
                    .iter()
                    .enumerate()
                    .any(|(i, f)| table.columns.get(&f.name) != Some(&row.at(i)))
            {
                continue;
            }
            import(base, &origin, &row.node, port, t.clone())?;
            matched.insert(row.node.clone());
        }
        if copied && matched != needed {
            let open = needed.difference(&matched).cloned().collect();
            let bound = outputs(store, &origin, (mount, names, plan), &tables, base, &open)?;
            matched.extend(bound);
        }
        if matched != needed || matched.is_empty() {
            if copied {
                let hides = |path: &&String| {
                    let table = &names.tables[&format!("{mount}{path}")];
                    let mut nodes = stored(table).map(|(_, r)| &r.node).chain([&table.row.node]);
                    tables.contains_key(*path) && nodes.any(|id| needed.contains(id) && !matched.contains(id))
                };
                return Err(match paths.iter().find(hides) {
                    // An operation is shared as a whole.
                    Some(path) => Error::VersionGone(format!(
                        "{mount}{path} leaves out columns of its operation, give that operation a name of its own there"
                    )),
                    None => missing(mount),
                });
            }
            unpredicted = Some(mount.trim_end_matches('/').to_owned());
        }
        imported.extend(matched.into_iter().map(|id| (id, copied)));
    }
    for id in share_spreads(store, plan, base, &imported)? {
        let known = |mount: &&&String| {
            names
                .tables
                .range((**mount).clone()..)
                .take_while(|(name, _)| name.starts_with(mount.as_str()))
                .any(|(_, table)| table.row.node == id || stored(table).any(|(_, r)| r.node == id))
        };
        unpredicted = selected.iter().find(known).map(|mount| mount.trim_end_matches('/').to_owned());
    }
    share_domains(store, plan, base, &imported)?;
    // A mount without a copy brings the states of its actors with the tables.
    let states = match actors::resolve(store, required, names, plan, base, &imported)? {
        ControlFlow::Break(mount) => return Ok(Some(mount)),
        ControlFlow::Continue(states) => states,
    };
    if unpredicted.is_some() {
        return Ok(unpredicted);
    }
    store.history().import_nodes(base)?;
    states.bind(store, base)?;
    Ok(None)
}

/// The columns that an upstream commit keeps for a table.
fn stored(table: &PortRef) -> impl Iterator<Item = (&String, &InputRef)> {
    table.columns.iter().filter(|(name, _)| !table.ephemeral && !table.temp.contains(*name))
}

fn import(
    base: &mut PlanningBase,
    origin: &tl_run::Origin,
    id: &NodeId,
    port: String,
    table: ResolvedTable,
) -> Result<()> {
    let node = base.imports.entry(id.clone()).or_insert_with(|| ResolvedNode {
        origin: Some(Origin { store: origin.store.clone(), commit: origin.commit.clone() }),
        ..Default::default()
    });
    let expected = node.origin.as_ref().ok_or(Error::PlanStale)?;
    let root = table.root.clone();
    if expected.store != origin.store
        || expected.commit != origin.commit
        || node.tables.insert(port, table).is_some_and(|old| old.root != root)
    {
        return Err(invalid("conflicting required snapshots for one logical input"));
    }
    Ok(())
}

/// The table whose rows, or some of them, a row-aligned result has one by one,
/// however many such operations are between them.
fn driver<'a>(plan: &'a PlanRequest, id: &'a NodeId) -> (&'a NodeId, &'a Option<String>) {
    let mut found = (id, &None);
    while let Some(node) = plan.graph.nodes.get(found.0) {
        let slot = match &node.kind {
            OpKind::Compute { shape: ComputeShape::Map1To1, .. } if !node.routes_alternatives() => "row",
            OpKind::Sql(spec) if spec.aligned || spec.filtered() => "$in0",
            _ => break,
        };
        let Some(input) = node.inputs.get(slot) else { break };
        found = (&input.node, &input.port);
    }
    found
}

/// The writers of a spread whose rows it has one by one, or `None` for
/// another operation. Projections of one writer count as that writer.
fn writers<'a>(plan: &'a PlanRequest, id: &NodeId) -> Option<Vec<(&'a NodeId, &'a Option<String>)>> {
    let node = plan.graph.nodes.get(id).filter(|node| matches!(node.kind, OpKind::Union))?;
    let count = node.inputs.values().filter(|input| input.column.is_none()).count();
    let rows = |i: usize| {
        let mut at = node.inputs.get(&i.to_string())?;
        while let Some(node) = plan.graph.nodes.get(&at.node)
            && let Some(input) = node.projection_slot().and_then(|slot| node.inputs.get(slot))
        {
            at = input;
        }
        Some((&at.node, &at.port))
    };
    (0..count).map(rows).collect()
}

/// A call over an upstream spread runs once per writer. The spread of those
/// results gets its domain from the copies of the writers, so the copy of the
/// upstream spread takes the same one. Returns spreads that need real copies
/// for that, where these are only predicted.
fn share_spreads<S>(
    store: &Store<S>,
    plan: &PlanRequest,
    base: &mut PlanningBase,
    imported: &Map<NodeId, bool>,
) -> Result<Vec<NodeId>> {
    let nodes = plan.graph.nodes.keys().filter(|id| !imported.contains_key(*id));
    let split: Set<_> = nodes.filter_map(|id| writers(plan, id)).collect();
    let mut open: Vec<_> = imported
        .iter()
        .filter_map(|(id, copied)| Some((id, *copied, writers(plan, id)?)))
        .filter(|(_, _, writers)| split.contains(writers))
        .collect();
    let mut predicted = Vec::new();
    // A writer can be such a spread itself and comes first then.
    while !open.is_empty() {
        let names = open.iter().map(|(id, ..)| (*id).clone()).collect::<Set<_>>();
        let (later, now): (Vec<_>, Vec<_>) = open
            .into_iter()
            .partition(|(_, _, writers)| writers.iter().any(|(writer, _)| names.contains(*writer)));
        if now.is_empty() {
            return Err(Error::PlanStale);
        }
        for (id, copied, writers) in now {
            let root = |(node, port): &(&NodeId, &Option<String>)| {
                base.imports.get(*node)?.tables.get(port.as_deref().unwrap_or_default())?.root.clone()
            };
            // A writer that this project does not read here has no copy.
            let Some(roots) = writers.iter().map(root).collect::<Option<Vec<_>>>() else { continue };
            if !copied || writers.iter().any(|(node, _)| imported.get(*node) != Some(&true)) {
                predicted.push(id.clone());
                continue;
            }
            let shared = store.history().dependency_spread(&roots)?;
            let node = base.imports.get_mut(id).ok_or(Error::PlanStale)?;
            let origin = node.origin.clone().ok_or(Error::PlanStale)?;
            for table in node.tables.values_mut() {
                let own = table.root.as_ref().ok_or(Error::PlanStale)?;
                if own.domain != shared.domain && own.shape == shared.shape && own.blocks == shared.blocks {
                    table.root = Some(store.history().join_dependency(&origin, own, &shared, true)?);
                }
            }
        }
        open = later;
    }
    Ok(predicted)
}

/// Results over one table are read side by side, which needs one domain. The
/// copies of an upstream commit were made one table at a time.
fn share_domains<S>(
    store: &Store<S>,
    plan: &PlanRequest,
    base: &mut PlanningBase,
    imported: &Map<NodeId, bool>,
) -> Result<()> {
    let mut groups: Map<_, Vec<&NodeId>> = Map::new();
    for id in imported.keys() {
        let origin = base.imports.get(id).and_then(|node| node.origin.as_ref()).ok_or(Error::PlanStale)?;
        let key = (origin.store.clone(), origin.commit.clone(), driver(plan, id));
        groups.entry(key).or_default().push(id);
    }
    for ((_, _, (source, port)), members) in groups {
        let root = |id: &NodeId, port: &str| base.imports.get(id)?.tables.get(port)?.root.clone();
        // Without the source itself, the result that has the most of its rows.
        let most = || {
            let roots = members.iter().filter_map(|id| base.imports.get(id)?.tables.values().next());
            roots.filter_map(|table| table.root.clone()).max_by_key(|root| root.rows)
        };
        let Some(shared) = root(source, port.as_deref().unwrap_or_default()).or_else(most) else { continue };
        for id in members.into_iter().filter(|id| *id != source) {
            let node = base.imports.get_mut(id).ok_or(Error::PlanStale)?;
            let origin = node.origin.clone().ok_or(Error::PlanStale)?;
            for table in node.tables.values_mut() {
                let own = table.root.as_ref().ok_or(Error::PlanStale)?;
                let whole = own.shape == shared.shape && own.blocks == shared.blocks;
                if own.domain != shared.domain && (whole || imported[id]) {
                    let joined = store.history().join_dependency(&origin, own, &shared, imported[id])?;
                    table.root = Some(joined);
                }
            }
        }
    }
    Ok(())
}

/// Bind the operations in `open` that no table shows alone: one behind a
/// `pick`, or an `extend` column. Returns those found.
fn outputs<S>(
    store: &Store<S>,
    origin: &tl_run::Origin,
    (mount, names, plan): (&str, &SourceMap, &PlanRequest),
    tables: &Map<String, ResolvedTable>,
    base: &mut PlanningBase,
    open: &Set<NodeId>,
) -> Result<Set<NodeId>> {
    let mut found = Set::new();
    // The rows come first: derived columns share them.
    for derived in [false, true] {
        for (path, copy) in tables {
            let table = &names.tables[&format!("{mount}{path}")];
            let mut ports = stored(table).map(|(_, r)| (&r.node, &r.port)).collect::<Set<_>>();
            ports.retain(|port| (*port != (&table.row.node, &table.row.port)) == derived);
            for (id, port) in ports.into_iter().filter(|(id, _)| open.contains(*id)) {
                let name = port.clone().unwrap_or_default();
                if base.imports.get(id).is_some_and(|node| node.tables.contains_key(&name)) {
                    continue;
                }
                let schema = plan.graph.nodes[id].outputs.get(&name).ok_or(Error::PlanStale)?;
                let position = |(i, field): (usize, &tl_graph::Field)| {
                    let source = InputRef { node: id.clone(), port: port.clone(), column: Some(i) };
                    let (shown, _) = stored(table).find(|(_, r)| **r == source)?;
                    copy.schema
                        .iter()
                        .position(|f| f.name == *shown && f.ty == field.ty && f.key == field.key)
                };
                let columns: Option<Vec<usize>> = schema.iter().enumerate().map(position).collect();
                let Some(columns) = columns else { continue };
                let row = table.row.port.as_deref().unwrap_or_default();
                let parent = base.imports.get(&table.row.node).and_then(|node| node.tables.get(row));
                let parent = parent.filter(|_| derived).and_then(|table| table.root.clone());
                let source = Origin { store: origin.store.clone(), commit: origin.commit.clone() };
                let output =
                    store.history().dependency_output(&source, copy, schema, &columns, parent.as_ref())?;
                import(base, origin, id, name, output)?;
                found.insert(id.clone());
            }
        }
    }
    Ok(found)
}
