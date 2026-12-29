//! Derive the selected graph and a single metadata probe. The continuation
//! borrows the pinned base until finalization. It contains no store handle.
use crate::facts::Projection;
use crate::plan::unit_key;
use crate::{
    BaseSnapshot, CacheRule, DerivedKeys, ExternalSource, PlanReport, PlanRequest, ProbeSpec, ResolvedNode,
    keys, work,
};
use tl_core::{Error, Map, Result, Set, invalid};
use tl_graph::{
    ComputeShape, Delivery, DesiredGraph, InputSpec, NodeId, OpKind, OpNode, PersistMode, TargetPort,
};
use tl_types::KeepMap;

mod admit;
mod decision;
mod decisions;
mod deltas;
mod domains;
mod estimates;
mod fingerprint;
mod grouped;
mod propagation;
mod ranges;
mod retention;
mod reuse;
mod schedule;
mod sparse;
mod streams;
pub(crate) use admit::{admit, predict};
pub(super) use propagation::{Propagation, complete};
pub(crate) use reuse::ReuseRules;
mod versions;
pub(super) use schedule::schedule;

/// Traverse the selected ports iteratively. A generated chain can be much
/// deeper than the caller's stack. Feedback edges live inside the loop node.
pub(super) fn closure(graph: &DesiredGraph, targets: &[TargetPort]) -> Result<Vec<NodeId>> {
    visit(graph, targets, false, &Map::new())
}
pub(crate) fn rekey_order(graph: &DesiredGraph, targets: &[TargetPort]) -> Result<Vec<NodeId>> {
    visit(graph, targets, true, &Map::new())
}

fn visit(
    graph: &DesiredGraph,
    targets: &[TargetPort],
    rewrite: bool,
    imports: &Map<NodeId, &ResolvedNode>,
) -> Result<Vec<NodeId>> {
    if targets.is_empty() {
        return Err(Error::Planning("an explicit target is required".into()));
    }
    let mut order = vec![];
    let mut pending = Vec::new();
    let mut open = Set::new();
    let mut done = Set::new();
    for t in targets {
        let n = graph.nodes.get(&t.node).ok_or_else(|| invalid("unknown target node"))?;
        if let Some(p) = &t.port
            && !n.outputs.contains_key(p)
        {
            return Err(invalid(format!("unknown port {p}")));
        }
        pending.push((&n.id, false));
    }
    while let Some((id, visited)) = pending.pop() {
        if done.contains(id) {
            continue;
        }
        if visited {
            open.remove(id);
            done.insert(id);
            order.push(id.clone());
        } else {
            if !open.insert(id) {
                return Err(invalid("cycle outside loop"));
            }
            let n = graph.nodes.get(id).ok_or_else(|| invalid("missing input node"))?;
            pending.push((id, true));
            if imports.contains_key(id) {
                continue;
            }
            pending.extend(
                n.inputs
                    .values()
                    .filter(|r| !rewrite || graph.nodes.contains_key(&r.node))
                    .map(|r| (&r.node, false)),
            );
            if rewrite
                && let OpKind::Input(InputSpec::Version { source, .. }) = &n.kind
                && graph.nodes.contains_key(&source.node)
            {
                pending.push((&source.node, false));
            }
        }
    }
    Ok(order)
}
pub(super) fn prepare<'a>(
    request: &PlanRequest,
    base: &BaseSnapshot<'a>,
    keep: KeepMap,
    report: PlanReport,
) -> Result<(DerivedKeys<'a>, ProbeSpec)> {
    let mut imports = Map::new();
    for (id, prior) in base.imports.into_iter().flatten() {
        if !request.graph.nodes.contains_key(id) {
            return Err(invalid("unknown dependency node"));
        }
        imports.insert(id.clone(), prior);
    }
    let mut targets = request.targets.clone();
    let mut order = visit(&request.graph, &targets, false, &imports)?;
    // Without aliases the compiler's IDs are already canonical. A branch
    // with KEEP must rekey siblings for publication, but only selected code
    // and selected dependency snapshots may enter the executable graph.
    let rewritten = if keep.is_empty() {
        None
    } else {
        let selected: Set<_> = order.iter().cloned().collect();
        imports.retain(|id, _| selected.contains(id));
        Some(keys::selected(request, &keep, &selected)?)
    };
    let mut cache = request.cache.clone();
    let (graph, active) = if let Some((graph, ids)) = &rewritten {
        let active = request.graph.nodes.keys().map(|id| ids[id].clone()).collect();
        let mut pinned = Map::new();
        for (id, prior) in imports {
            if pinned.insert(ids[&id].clone(), prior).is_some() {
                return Err(invalid("conflicting read-only versions after KEEP"));
            }
        }
        imports = pinned;
        for target in &mut targets {
            target.node.clone_from(&ids[&target.node]);
        }
        for rule in &mut cache {
            if let CacheRule::Refresh(id, _)
            | CacheRule::Unrefresh(id, _)
            | CacheRule::Port { node: id, .. } = rule
            {
                *id = ids.get(id).ok_or_else(|| invalid("unknown refresh target"))?.clone();
            }
        }
        order = visit(graph, &targets, false, &imports)?;
        (graph, active)
    } else {
        let active = request
            .graph
            .nodes
            .iter()
            .map(|(id, node)| {
                keys::check_version(node)?;
                Ok(id.clone())
            })
            .collect::<Result<_>>()?;
        (&request.graph, active)
    };
    // Iteration instances derive from the selected (and rekeyed) loop body.
    let nodes = base.nodes;
    let known = |id: &NodeId| nodes.contains_key(id) || crate::loops::retried(request, id);
    let decided = |id: &NodeId| crate::loops::decision(nodes.get(id));
    let records = crate::loops::Records { known: &known, decided: &decided };
    let unrolled = crate::loops::unroll(graph, &order, &records, &|id| imports.contains_key(id))?;
    order = unrolled.order;
    let mut active: Set<NodeId> = active;
    active.extend(unrolled.nodes.keys().cloned());
    let mut probe = ProbeSpec {
        nodes: order.iter().cloned().collect(),
        targets: targets.clone(),
        retry: request.retry.as_ref().map(|retry| retry.run_id.clone()),
        ..Default::default()
    };
    if probe.retry.is_some() {
        probe.retry_ops.extend(unrolled.probes.clone());
    }
    imports.retain(|id, _| probe.nodes.contains(id));
    // Probe and copy selected operations once in ID order. Keep dependency
    // order separately for propagation and scheduling.
    let nodes = if probe.nodes.len() == graph.nodes.len() && unrolled.nodes.is_empty() {
        graph.nodes.clone()
    } else {
        let node = |id: &NodeId| graph.nodes.get(id).or_else(|| unrolled.nodes.get(id)).cloned();
        probe
            .nodes
            .iter()
            .map(|id| Ok((id.clone(), node(id).ok_or(Error::PlanStale)?)))
            .collect::<Result<_>>()?
    };
    let mut selected = DesiredGraph { nodes, actors: Map::new() };
    for (id, node) in &mut selected.nodes {
        if let Some(prior) = imports.get(id) {
            let reads = |port: &str| {
                let inputs = graph.nodes.values().flat_map(|node| node.inputs.values());
                let mut used = inputs.map(|input| (&input.node, &input.port));
                used.any(|used| used == (id, &Some(port.to_owned())))
                    || targets.iter().any(|t| t.node == *id && t.port.as_deref() == Some(port))
            };
            versions::check_import(node, prior, reads)?;
            node.kind = OpKind::Input(InputSpec::Editable);
            node.inputs.clear();
            node.actors.clear();
        }
        let old = imports.get(id).copied().or_else(|| base.nodes.get(id));
        if probe.retry.is_some() {
            probe.retry_ops.insert(id.clone(), node.op_hash.clone());
        }
        if let Some(record) = probe_node(&mut probe, node, old)? {
            probe.units.insert(id.clone(), unit_key(id, record));
        }
        for (source, columns) in Projection::groupings(node).into_iter().flatten() {
            probe.groupings.entry(source.clone()).or_default().insert(columns);
        }
        for input in node.inputs.values() {
            if let Some(column) = input.column {
                probe
                    .columns
                    .entry(input.node.clone())
                    .or_default()
                    .entry(input.port.clone().unwrap_or_default())
                    .or_default()
                    .insert(column);
            }
        }
        for actor in work::required_actors(node) {
            let spec = graph.actors.get(&actor).ok_or_else(|| invalid("missing actor"))?;
            selected.actors.entry(actor).or_insert_with(|| spec.clone());
        }
    }

    for rule in &cache {
        if let CacheRule::Refresh(id, _) | CacheRule::Unrefresh(id, _) | CacheRule::Port { node: id, .. } =
            rule
        {
            if !probe.nodes.contains(id) {
                return Err(invalid("refresh outside selected work"));
            }
            if imports.contains_key(id) || probe.versions.contains_key(id) {
                return Err(invalid("cannot refresh a read-only input"));
            }
        }
    }
    // Apply physical requirements after selection and KEEP have merged aliases.
    // Unselected consumers must not change the cost of the selected pipeline.
    let feedback = crate::loops::read_later(&selected, &unrolled.loops)?;
    let exported = crate::loops::exported(&unrolled.loops);
    constrain_storage(&mut selected, &mut targets.iter().map(|t| &t.node).chain(&feedback).chain(exported));
    persist_feedback(&mut selected, feedback.iter());
    persist_unread(&mut selected);
    let req = PlanRequest {
        version_columns: Map::new(),
        graph: selected,
        origins: Set::new(),
        targets,
        cache,
        retry: request.retry.clone(),
        branch: request.branch.clone(),
        from_ref: request.from_ref.clone(),
        bound_commit: request.bound_commit.clone(),
        expected_plan_hash: request.expected_plan_hash.clone(),
    };
    let binding = fingerprint::request(&req, base, &probe, &imports);
    probe.binding.clone_from(&binding);
    let keys = DerivedKeys {
        binding,
        imports,
        req,
        base: *base,
        active,
        order,
        keep,
        report,
        loops: unrolled.loops,
    };
    Ok((keys, probe))
}

/// A resumed loop starts from its feedback, nothing reads the feedback of the
/// last iteration, and an iteration can join the plan after its sources have
/// sealed. `temp` cannot hold there.
fn persist_feedback<'a>(graph: &mut DesiredGraph, sources: impl Iterator<Item = &'a NodeId>) {
    for id in sources {
        if let Some(node) = graph.nodes.get_mut(id)
            && node.persist == PersistMode::Ephemeral
        {
            node.persist = PersistMode::Stored;
        }
    }
}

/// A `temp` table streams to an operation that runs beside it. A loop's own
/// stage never reads that stream, and a loop runs also the tables of its body
/// that nothing reads.
fn persist_unread(graph: &mut DesiredGraph) {
    let (mut streamed, mut captured) = (Set::new(), Set::new());
    for node in graph.nodes.values() {
        let readers = if matches!(node.kind, OpKind::Loop { .. }) { &mut captured } else { &mut streamed };
        readers.extend(node.inputs.values().map(|input| input.node.clone()));
    }
    for (id, node) in &mut graph.nodes {
        if node.persist == PersistMode::Ephemeral && (captured.contains(id) || !streamed.contains(id)) {
            node.persist = PersistMode::Stored;
        }
    }
}

/// Only a single, ordinary consumer may leave an intermediate eligible for
/// a runtime cost decision. Several slots on the same call count once.
fn constrain_storage(graph: &mut DesiredGraph, targets: &mut dyn Iterator<Item = &NodeId>) {
    let mut candidates = Map::new();
    for (id, node) in &mut graph.nodes {
        if let OpKind::Loop { body, bindings, .. } = &mut node.kind {
            constrain_storage(body, &mut bindings.inputs_mut().map(|r| &r.node));
            persist_feedback(body, bindings.states().chain(bindings.stop_inputs.values()).map(|r| &r.node));
            persist_unread(body);
        }
        if node.persist == PersistMode::Auto {
            candidates.insert(id.clone(), None);
        }
    }
    if candidates.is_empty() {
        return;
    }
    for id in targets {
        candidates.remove(id);
    }
    for (consumer, node) in graph.nodes.values().enumerate() {
        for (slot, input) in &node.inputs {
            let Some(first) = candidates.get_mut(&input.node) else { continue };
            if matches!(node.kind, OpKind::Sql(_) | OpKind::Loop { .. })
                || node.input_delivery(slot) == Some(Delivery::Latest)
                || first.replace(consumer).is_some_and(|prior| prior != consumer)
            {
                candidates.remove(&input.node);
            }
        }
    }
    for (id, node) in &mut graph.nodes {
        if node.persist == PersistMode::Auto
            && (candidates.get(id).is_none_or(Option::is_none)
                || node.actors.iter().any(|a| graph.actors.get(a).is_none_or(|actor| !actor.deterministic))
                || !matches!(node.kind, OpKind::Compute { shape: ComputeShape::Map1To1, .. }))
        {
            node.persist = PersistMode::Stored;
        }
    }
}

fn probe_node<'a>(
    probe: &mut ProbeSpec,
    node: &OpNode,
    prior: Option<&'a ResolvedNode>,
) -> Result<Option<&'a ResolvedNode>> {
    match &node.kind {
        OpKind::Input(
            InputSpec::Version { source, reference }
            | InputSpec::PinnedVersion { source, commit: reference, .. },
        ) => {
            probe.versions.insert(node.id.clone(), (source.clone(), reference.clone()));
            return Ok(None);
        }
        OpKind::Input(InputSpec::Editable) if prior.is_none() => {
            let schema = node.outputs.get("").ok_or_else(|| invalid("missing editable schema"))?;
            probe.editable.insert(node.id.clone(), schema.clone());
        }
        OpKind::Input(InputSpec::External { format, uri }) => {
            let schema = node.outputs.get("").ok_or_else(|| invalid("missing file schema"))?;
            let source = ExternalSource {
                format: format.clone(),
                uri: uri.clone(),
                schema_hash: tl_graph::schema_hash(schema),
            };
            probe.external.insert(node.id.clone(), source);
        }
        _ => {}
    }
    let Some(old) = prior else { return Ok(None) };
    if matches!(node.kind, OpKind::Input(InputSpec::Editable | InputSpec::External { .. }))
        && let (Some(table), Some(schema)) = (old.tables.get(""), node.outputs.get(""))
        && !schema.is_empty()
        && !tl_graph::can_widen(&table.schema, schema)
    {
        // A file is read again in its new types. Only edits are stored rows.
        if matches!(node.kind, OpKind::Input(InputSpec::External { .. })) {
            return Ok(None);
        }
        return Err(Error::Schema("incompatible input schema".into()));
    }
    Ok(Some(old))
}
