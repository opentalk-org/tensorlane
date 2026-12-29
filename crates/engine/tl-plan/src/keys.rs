//! Branch-local equivalences. The requested code remains on each executable
//! compute node. Only the identity used to look up its data is canonicalized.
use crate::{BaseSnapshot, CacheRule, PlanReport, PlanRequest};
use tl_core::{Error, Hash, Map, Result, Set};
use tl_graph::{
    Compilation, ComputeShape, DesiredGraph, InputRef, InputSpec, NodeId, OpKind, OpNode, PersistMode,
    SourceMap, TargetPort, can_widen, lineage, same_outputs,
};
use tl_types::KeepMap;

mod names;
mod sites;

pub(super) use names::remap_names;

fn planning(reason: impl Into<String>) -> Error {
    Error::Planning(reason.into())
}

/// Follow a historical chain, bounding the walk even for a corrupt commit.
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

fn keepable(node: &OpNode) -> Result<()> {
    if !matches!(
        node.kind,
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
    Ok(())
}

fn collect_keep<'a>(graph: &'a DesiredGraph, keep: &KeepMap, matched: &mut Set<&'a str>) -> Result<()> {
    for node in graph.nodes.values() {
        if let Some(hash) = keep.get(&node.op_hash) {
            keepable(node)?;
            if hash.len() != 64 || !hash.bytes().all(|c| c.is_ascii_hexdigit()) {
                return Err(planning("invalid retained operation hash"));
            }
            matched.insert(node.op_hash.as_str());
        }
        if let OpKind::Loop { body, .. } = &node.kind {
            collect_keep(body, keep, matched)?;
        }
    }
    Ok(())
}

/// A receiver has the pinned program but no authority to accept aliases for
/// unseen future operations. Only remap eligible sites in this graph.
pub fn transfer_graph(mut program: Compilation, keep: &KeepMap) -> Result<Compilation> {
    if keep.is_empty() {
        return Ok(program);
    }
    let mut matched = Set::new();
    collect_keep(&program.graph, keep, &mut matched)?;
    if matched.len() != keep.len() || flatten(keep)? != *keep {
        return Err(planning("unresolved KEEP in pushed snapshot"));
    }
    program.graph = rekey_source_map(&program.graph, &mut program.names, keep)?;
    Ok(program)
}

fn binding(
    req: &PlanRequest,
    base: &BaseSnapshot<'_>,
    node: &NodeId,
    old: &NodeId,
    wildcard: bool,
) -> Result<Option<(Hash, Hash)>> {
    let desired =
        sites::find(&req.graph, node).ok_or_else(|| planning(format!("unknown KEEP node {node}")))?;
    let previous = base.nodes.get(old).ok_or_else(|| planning(format!("KEEP has no base node {old}")))?;
    let prior = base.ops.get(old).unwrap_or(&previous.canonical_op_hash);
    if wildcard && *prior == desired.op_hash {
        return Ok(None);
    }
    keepable(desired)?;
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
                    if hash == root {
                        continue;
                    }
                    if sites::occupied(&req.graph, base, &hash)? {
                        let reason = "KEEP would replace the results another call already has for this code";
                        if *wildcard {
                            report.warnings.push(format!("KEEP skipped {node}: {reason}"));
                            continue;
                        }
                        report.refused = Some(reason.into());
                    }
                    keep.insert(hash, root);
                }
                Ok(None) => {}
                Err(e) if *wildcard => report.warnings.push(format!("KEEP skipped {node}: {e}")),
                Err(e) => return Err(e),
            },
            CacheRule::Unkeep(hash) => {
                keep.remove(hash);
            }
            CacheRule::Refresh(..)
            | CacheRule::Unrefresh(..)
            | CacheRule::Port { .. }
            | CacheRule::UnrefreshAll => {}
        }
    }
    flatten(&keep)
}

type IdMap = Map<NodeId, NodeId>;

/// Selectors use source IDs. Persisted versions use the archived canonical IDs,
/// including any aliases on producers upstream of the selected operation.
pub(super) fn bind_prior(rules: &mut [CacheRule], prior: &Compilation, keep: &KeepMap) -> Result<()> {
    if !rules.iter().any(|r| matches!(r, CacheRule::Keep { .. })) {
        return Ok(());
    }
    if keep.is_empty() {
        // With no rewrite, even a downstream KEEP could otherwise name
        // a consumer of a temporary occurrence in the archived program.
        return prior
            .names
            .historical
            .keys()
            .try_for_each(|id| check_version(prior.graph.nodes.get(id).ok_or(Error::PlanStale)?));
    }
    let (_, ids) = canonicalize(&prior.graph, keep)?;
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
        let (CacheRule::Refresh(site, _) | CacheRule::Port { node: site, undo: false, .. }) = rule else {
            continue;
        };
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
            let merged = std::mem::replace(&mut node.hints, current.hints.clone());
            node.hints.remove("persist");
            keep_storage(node, node.persist, merged.get("persist"));
            node.actors.clone_from(&current.actors);
        }
    }
    Ok((output, ids))
}

// Check before changing the source ID. Recomputing a hash against today's
// alias would silently give a proposal slot the identity of a stored value.
pub(super) fn check_version(node: &OpNode) -> Result<()> {
    if let OpKind::Input(InputSpec::Version { source, reference }) = &node.kind
        && node.op_hash != source.version_hash(reference)
    {
        return Err(Error::PlanStale);
    }
    Ok(())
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
        check_version(&node)?;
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
                if let Some(mapped) = ids.get(&source.node)
                    && mapped != &source.node
                {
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
    keep_storage(existing, node.persist, node.hints.get("persist"));
    Ok(())
}

/// Merge the storage tier of an equal operation. An explicit tier also keeps
/// the operation in demand, so it moves together with its hint.
fn keep_storage(node: &mut OpNode, persist: PersistMode, hint: Option<&String>) {
    if persist < node.persist {
        return;
    }
    if let Some(hint) = hint {
        node.hints.insert("persist".into(), hint.clone());
    } else if persist > node.persist {
        node.hints.remove("persist");
    }
    node.persist = persist;
}

pub(super) fn rekey_source_map(
    graph: &DesiredGraph,
    map: &mut SourceMap,
    keep: &KeepMap,
) -> Result<DesiredGraph> {
    let (resolved, ids) = canonicalize(graph, keep)?;
    let mut updated = map.clone();
    remap_names(&mut updated, &ids)?;
    *map = updated;
    Ok(resolved)
}
