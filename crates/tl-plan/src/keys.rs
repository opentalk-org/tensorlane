//! Branch-local equivalences. The requested code remains on each executable
//! compute node. Only the identity used to look up its data is canonicalized.
use crate::{CacheRule, PlanReport, PlanRequest};
use tl_catalog::{BaseSnapshot, KeepMap};
use tl_core::{Error, Hash, Map, Result, Set};
use tl_graph::{
    ComputeShape, DesiredGraph, InputRef, InputSpec, NodeId, OpKind, OpNode, SourceMap, TargetPort,
    can_widen, lineage, same_outputs,
};

fn planning(reason: impl Into<String>) -> Error {
    Error::Planning(reason.into())
}

/// Follow a historical chain, bounding the walk even for a corrupt manifest.
pub(super) fn canonical(hash: &Hash, keep: &KeepMap) -> Result<Hash> {
    let mut root = hash;
    let mut visited = 0;
    while let Some(next) = keep.get(root) {
        if next == root {
            break;
        }
        if visited == keep.len() {
            return Err(planning("cyclic KEEP aliases"));
        }
        visited += 1;
        root = next;
    }
    Ok(root.clone())
}

/// Fully compress chains before processing UNKEEP. Removing a single alias
/// must not accidentally break another alias that used to point through it.
fn flatten(keep: &KeepMap) -> Result<KeepMap> {
    let mut output = KeepMap::new();
    for hash in keep.keys() {
        let mut path = Vec::new();
        let mut root = hash;
        while let Some(parent) = keep.get(root) {
            if parent == root {
                break;
            }
            if let Some(known) = output.get(root) {
                root = known;
                break;
            }
            if path.len() == keep.len() {
                return Err(planning("cyclic KEEP aliases"));
            }
            path.push(root.clone());
            root = parent;
        }
        let representative = root.clone();
        for alias in path {
            output.insert(alias, representative.clone());
        }
    }
    Ok(output)
}

fn find<'a>(graph: &'a DesiredGraph, id: &NodeId) -> Option<&'a OpNode> {
    graph.nodes.get(id).or_else(|| {
        graph.nodes.values().find_map(|node| match &node.kind {
            OpKind::Loop { body, .. } => find(body, id),
            _ => None,
        })
    })
}

fn binding(
    req: &PlanRequest,
    base: &BaseSnapshot<'_>,
    node: &NodeId,
    old: &NodeId,
    wildcard: bool,
) -> Result<Option<(Hash, Hash)>> {
    let desired = find(&req.graph, node).ok_or_else(|| planning(format!("unknown KEEP node {node}")))?;
    let previous = base.nodes.get(old).ok_or_else(|| planning(format!("KEEP has no base node {old}")))?;
    let prior = base.ops.get(old).unwrap_or(&previous.canonical_op_hash);
    if wildcard && *prior == desired.op_hash {
        return Ok(None);
    }
    if !matches!(
        desired.kind,
        OpKind::Compute {
            shape: ComputeShape::Map1To1
                | ComputeShape::Expand1ToN
                | ComputeShape::Source
                | ComputeShape::Once
                | ComputeShape::ManyToMany,
            ..
        }
    ) {
        return Err(planning("KEEP requires a Once, 1->1, 1->N, Source, or N->M compute op"));
    }
    if desired.outputs.len() != previous.tables.len()
        || !previous.tables.iter().all(|(port, table)| {
            desired.outputs.get(port).is_some_and(|schema| can_widen(&table.schema, schema))
        })
    {
        return Err(Error::Schema("incompatible KEEP output schema".into()));
    }
    let previous_hash =
        if previous.canonical_op_hash.is_empty() { prior } else { &previous.canonical_op_hash };
    if previous_hash.is_empty() {
        return Err(planning("missing base operation identity"));
    }
    Ok(Some((desired.op_hash.clone(), canonical(previous_hash, base.keep_map)?)))
}

pub(super) fn apply_keep(
    req: &PlanRequest,
    base: &BaseSnapshot<'_>,
    report: &mut PlanReport,
) -> Result<KeepMap> {
    let mut keep = flatten(base.keep_map)?;
    for rule in &req.cache {
        match rule {
            CacheRule::Keep { node, base: old, wildcard } => match binding(req, base, node, old, *wildcard) {
                Ok(Some((hash, prior))) => {
                    let root = canonical(&prior, &keep)?;
                    if hash != root {
                        keep.insert(hash, root);
                    }
                }
                Ok(None) => {}
                Err(e) if *wildcard => report.warnings.push(format!("KEEP skipped {node}: {e}")),
                Err(e) => return Err(e),
            },
            CacheRule::Unkeep(hash) => {
                keep.remove(hash);
            }
            CacheRule::Refresh(..) | CacheRule::Unrefresh(..) | CacheRule::UnrefreshAll => {}
        }
    }
    flatten(&keep)
}

type IdMap = Map<NodeId, NodeId>;

/// Selectors use source IDs. Persisted versions use the archived canonical IDs,
/// including any aliases on producers upstream of the selected operation.
pub(super) fn bind_prior(rules: &mut [CacheRule], graph: &DesiredGraph, keep: &KeepMap) -> Result<()> {
    if keep.is_empty() || !rules.iter().any(|r| matches!(r, CacheRule::Keep { .. })) {
        return Ok(());
    }
    let (_, ids) = canonicalize(graph, keep)?;
    for rule in rules {
        if let CacheRule::Keep { base, .. } = rule
            && let Some(id) = ids.get(base)
        {
            base.clone_from(id);
        }
    }
    Ok(())
}

fn remap(input: &mut InputRef, ids: &IdMap) -> Result<()> {
    input.node =
        ids.get(&input.node).cloned().ok_or_else(|| planning(format!("unknown input {}", input.node)))?;
    Ok(())
}

pub(super) fn canonicalize(graph: &DesiredGraph, keep: &KeepMap) -> Result<(DesiredGraph, IdMap)> {
    let mut ids = IdMap::new();
    let output = rewrite(graph, &flatten(keep)?, &mut ids, None, &Set::new())?;
    Ok((output, ids))
}

pub(super) fn selected(
    request: &PlanRequest,
    keep: &KeepMap,
    selected: &Set<NodeId>,
) -> Result<(DesiredGraph, IdMap)> {
    let mut ids = IdMap::new();
    let mut output = rewrite(&request.graph, keep, &mut ids, Some(selected), &Set::new())?;
    // Two selected sites can converge under KEEP. Resolve an explicit refresh
    // against its original site before its selector loses that distinction.
    let mut executions = Map::new();
    for rule in &request.cache {
        let CacheRule::Refresh(site, _) = rule else { continue };
        if !selected.contains(site) {
            return Err(planning("refresh outside selected work"));
        }
        let current = &request.graph.nodes[site];
        let id = &ids[site];
        if !matches!(current.kind, OpKind::Compute { .. }) {
            continue;
        }
        if executions.insert(id, &current.op_hash).is_some_and(|op| *op != current.op_hash) {
            return Err(planning("conflicting refresh executables for the same KEEP identity"));
        }
        let node = output.nodes.get_mut(id).ok_or_else(|| planning("unknown refresh target"))?;
        if node.op_hash != current.op_hash {
            if !same_outputs(&node.outputs, &current.outputs) {
                return Err(Error::Schema("incompatible refresh outputs after KEEP".into()));
            }
            node.op_hash.clone_from(&current.op_hash);
            node.kind.clone_from(&current.kind);
            node.hints.clone_from(&current.hints);
            node.actors.clone_from(&current.actors);
        }
    }
    Ok((output, ids))
}

pub(super) fn rewrite(
    graph: &DesiredGraph,
    keep: &KeepMap,
    ids: &mut IdMap,
    selected: Option<&Set<NodeId>>,
    inactive: &Set<NodeId>,
) -> Result<DesiredGraph> {
    let mut dormant = Map::new();
    let mut output = DesiredGraph { nodes: Map::new(), actors: graph.actors.clone() };
    if graph.nodes.is_empty() {
        return Ok(output);
    }
    let targets =
        graph.nodes.keys().map(|id| TargetPort { node: id.clone(), port: None }).collect::<Vec<_>>();
    for old in crate::planning::rekey_order(graph, &targets)? {
        let mut node = graph.nodes[&old].clone();
        for input in node.inputs.values_mut() {
            remap(input, ids)?;
        }
        match &mut node.kind {
            OpKind::Loop { body, stop_cond, max_iters, bindings } => {
                **body = rewrite(body, keep, ids, None, &Set::new())?;
                for input in bindings.inputs_mut() {
                    remap(input, ids)?;
                }
                node.inputs = bindings.captures(body);
                node.op_hash = bindings.hash(*max_iters, stop_cond.as_deref());
            }
            OpKind::Input(InputSpec::Version { source, reference }) => {
                if let Some(mapped) = ids.get(&source.node) {
                    source.node = mapped.clone();
                    node.op_hash = source.version_hash(reference);
                }
            }
            _ => {}
        }
        let hash = keep.get(&node.op_hash).unwrap_or(&node.op_hash);
        node.id = lineage(hash, &node.inputs);
        ids.insert(old.clone(), node.id.clone());
        // Preserve sibling identities for publication without letting an unselected
        // implementation replace the code chosen for a refreshed slice.
        if selected.is_some_and(|active| !active.contains(&old)) {
            continue;
        }
        // Preserve unresolved siblings for rebinding, but they cannot
        // supply executable code, tuning or retention for a selected port.
        if inactive.contains(&old) {
            dormant.insert(node.id.clone(), node);
        } else if let Some(existing) = output.nodes.get_mut(&node.id) {
            merge(existing, node, keep)?;
        } else {
            output.nodes.insert(node.id.clone(), node);
        }
    }
    for (id, node) in dormant {
        output.nodes.entry(id).or_insert(node);
    }
    Ok(output)
}

// Prefer the current implementation for refreshed slices when a KEEP
// target converges with a still-present historical producer.
fn merge(existing: &mut OpNode, mut node: OpNode, keep: &KeepMap) -> Result<()> {
    if let (
        OpKind::Input(InputSpec::PinnedVersion { commit: a, sites: left, .. }),
        OpKind::Input(InputSpec::PinnedVersion { commit: b, sites: right, .. }),
    ) = (&mut existing.kind, &mut node.kind)
    {
        if a != b {
            return Err(Error::PlanStale);
        }
        left.append(right);
    } else if matches!(node.kind, OpKind::Input(InputSpec::PinnedVersion { .. }))
        || (keep.contains_key(&node.op_hash) && !keep.contains_key(&existing.op_hash))
    {
        std::mem::swap(existing, &mut node);
    }
    let widened = keep.contains_key(&existing.op_hash)
        && node.outputs.len() == existing.outputs.len()
        && node
            .outputs
            .iter()
            .all(|(port, old)| existing.outputs.get(port).is_some_and(|new| can_widen(old, new)));
    if !widened && !same_outputs(&node.outputs, &existing.outputs) {
        return Err(Error::Schema("conflicting outputs after KEEP".into()));
    }
    existing.persist = existing.persist.max(node.persist);
    Ok(())
}

pub(super) fn rekey_source_map(graph: &DesiredGraph, map: &mut SourceMap, keep: &KeepMap) -> Result<()> {
    let (_, ids) = canonicalize(graph, keep)?;
    let mut updated = map.clone();
    remap_names(&mut updated, &ids)?;
    *map = updated;
    Ok(())
}

pub(super) fn remap_names(updated: &mut SourceMap, ids: &IdMap) -> Result<()> {
    for table in updated.tables.values_mut() {
        remap(&mut table.row, ids)?;
        for column in table.columns.values_mut() {
            remap(column, ids)?;
        }
    }
    for (id, names) in std::mem::take(&mut updated.historical) {
        let mapped = ids.get(&id).ok_or_else(|| planning(format!("unknown historical binding {id}")))?;
        updated.historical.entry(mapped.clone()).or_default().extend(names);
    }
    for nodes in updated.ops.values_mut() {
        *nodes = nodes
            .iter()
            .map(|id| ids.get(id).cloned().ok_or_else(|| planning(format!("unknown op node {id}"))))
            .collect::<Result<_>>()?;
    }
    Ok(())
}
