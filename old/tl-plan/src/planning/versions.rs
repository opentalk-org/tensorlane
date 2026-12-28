//! Bind immutable sources and compute projected input identities independently
//! from the decision to schedule work.
use tl_catalog::{
    Completion, InputSnapshots, Observations, ProbeResult, ResolvedNode, ResolvedTable, TableRoot,
};
use tl_core::{Error, Hash, Map, Result, invalid};
use tl_graph::can_widen;
use tl_graph::{Delivery, InputOrder, InputSpec, NodeId, OpKind, OpNode, TargetPort};

/// Check a dependency's `node` and leave out outputs that the upstream commit
/// does not name. A loop has one for each of its bindings, also for those it
/// does not return. `reads` tells which outputs this project uses.
pub(super) fn check_import(
    node: &mut OpNode,
    prior: &ResolvedNode,
    reads: impl Fn(&str) -> bool,
) -> Result<()> {
    if !prior.origin.as_ref().is_some_and(|o| !o.commit.is_empty() && !o.store.0.is_empty()) {
        return Err(invalid("dependency requires a pinned store and commit"));
    }
    if matches!(node.kind, OpKind::Loop { .. }) {
        node.outputs.retain(|port, _| prior.tables.contains_key(port) || reads(port));
    }
    for (port, schema) in &node.outputs {
        let table = prior.tables.get(port).ok_or_else(|| invalid("incomplete dependency port"))?;
        if !can_widen(&table.schema, schema) {
            return Err(Error::Schema("incompatible dependency schema".into()));
        }
    }
    if matches!(prior.state, tl_catalog::NodePlanState::Partial(_)) {
        return Err(invalid("incomplete dependency output"));
    }
    Ok(())
}

/// A mutable source has at most one authority. A historical projection
/// or foreign root must instead arrive with its own immutable proof.
pub(super) fn source(
    node: &OpNode,
    probe: &ProbeResult,
    inputs: &InputSnapshots,
    imported: bool,
) -> Result<Option<TableRoot>> {
    let pinned = probe.sources.get(&node.id);
    let supplied = inputs.get(&node.id);
    if pinned.is_none() && supplied.is_none() {
        return Ok(None);
    }
    if pinned.is_some() && supplied.is_some()
        || imported
        || !matches!(node.kind, OpKind::Input(InputSpec::Editable | InputSpec::External { .. }))
    {
        return Err(invalid("conflicting source versions"));
    }
    Ok(pinned.or(supplied).cloned())
}

pub(super) fn imported(node: &OpNode, prior: &ResolvedNode, probe: &ProbeResult) -> Result<ResolvedNode> {
    let gone = || Error::VersionGone(node.id.0.clone());
    let proof = probe.certificates.get(&node.id).ok_or_else(gone)?;
    if !proof.sealed()
        || prior.execution.as_ref() != Some(&proof.execution)
        || proof.dependencies != prior.snapshot_hash
        || proof.ports.keys().ne(node.outputs.keys())
    {
        return Err(gone());
    }
    let origin = prior.origin.as_ref().ok_or_else(gone)?;
    for (port, schema) in &node.outputs {
        let root = &proof.ports[port];
        if !proof.available.contains(port)
            || !root.valid(schema.len())
            || prior.tables[port].root.as_ref() != Some(root)
        {
            return Err(gone());
        }
    }
    Ok(ResolvedNode {
        snapshot_hash: origin.snapshot(&node.id, &proof.ports),
        origin: prior.origin.clone(),
        execution: prior.execution.clone(),
        actors: prior.actors.clone(),
        overrides: proof.overrides,
        tables: prior.tables.clone(),
        ..Default::default()
    })
}

/// The seal covers all siblings. Only the selected root needs to be resident.
pub(super) fn historical(
    node: &OpNode,
    source: &TargetPort,
    reference: &str,
    probe: &ProbeResult,
) -> Result<ResolvedNode> {
    let gone = || Error::VersionGone(reference.into());
    let version = probe.versions.get(&node.id).ok_or_else(gone)?;
    if let OpKind::Input(InputSpec::PinnedVersion { commit, .. }) = &node.kind
        && version.commit != *commit
    {
        return Err(Error::PlanStale);
    }
    let proof = &version.proof;
    let port = source.port.as_deref().unwrap_or_default();
    if version.commit.is_empty()
        || !proof.sealed()
        || proof.checked_epoch != probe.epoch
        || !proof.available.contains(port)
        || proof.ports.keys().ne(version.schemas.keys())
        || proof.ports.iter().any(|(port, root)| !root.valid(version.schemas[port].len()))
    {
        return Err(gone());
    }
    let prior = &version.schemas[port];
    let root = &proof.ports[port];
    let schema = node.outputs.get("").ok_or_else(|| invalid("missing version output"))?;
    if !schema.is_empty() && !can_widen(prior, schema) {
        return Err(Error::Schema("incompatible versioned input schema".into()));
    }
    let table = ResolvedTable {
        ready: proof.coverage.ready.clone(),
        root: Some(root.clone()),
        schema: schema.clone(),
    };
    Ok(ResolvedNode {
        version: Some(tl_catalog::HistoricalInput {
            source: source.clone(),
            reference: reference.to_owned(),
            commit: version.commit.clone(),
            sites: match &node.kind {
                OpKind::Input(InputSpec::PinnedVersion { sites, .. }) => sites.clone(),
                _ => Default::default(),
            },
        }),
        snapshot_hash: root.content.clone(),
        execution: Some(proof.execution.clone()),
        overrides: proof.overrides,
        tables: Map::from([(String::new(), table)]),
        ..Default::default()
    })
}

pub(super) use tl_catalog::Projection;

pub(super) fn dependencies<'a>(
    node: &OpNode,
    lookup: impl FnMut(&str, &NodeId, &str) -> Option<Projection<'a>>,
    observed: Option<&Observations>,
) -> Result<Hash> {
    Projection::fingerprint(
        &node.id,
        Projection::ordered_domains(node),
        Projection::slots(node),
        lookup,
        observed,
    )
}

/// Missing facts are pending, not equivalent to an observed empty sequence.
pub(super) fn pending(node: &OpNode, facts: Option<&Observations>) -> Result<bool> {
    let needs_order = matches!(&node.kind, OpKind::Compute { call, .. } if call.order == InputOrder::Ready);
    let sampled =
        |slot: &str| slot.starts_with("side:") && node.input_delivery(slot) == Some(Delivery::Latest);
    if let Some(facts) = facts
        && (facts.order.as_ref().is_some_and(|h| !needs_order || h.is_empty())
            || facts.samples.iter().any(|(slot, version)| {
                !sampled(slot) || !node.inputs.contains_key(slot) || version.is_empty()
            }))
    {
        return Err(invalid("invalid replay facts for invocation"));
    }
    let missing_order = needs_order && facts.and_then(|f| f.order.as_ref()).is_none();
    let missing_sample =
        node.inputs.keys().any(|slot| sampled(slot) && facts.is_none_or(|f| !f.samples.contains_key(slot)));
    Ok(missing_order || missing_sample)
}

pub(super) fn covers_base(
    proof: &tl_catalog::Completion,
    old: Option<&ResolvedNode>,
    required: Option<&tl_core::Set<&str>>,
) -> bool {
    let ok = match required {
        Some(ports) if !ports.is_empty() => ports.iter().all(|p| proof.available.contains(*p)),
        _ => proof.available.len() == proof.ports.len(),
    };
    ok && old.is_none_or(|o| {
        o.snapshot_hash == proof.dependencies && o.execution.as_ref().is_none_or(|id| id == &proof.execution)
    })
}

pub(super) fn rolls_back(mask: &tl_work::MaskSpec) -> bool {
    matches!(mask, tl_work::MaskSpec::PushdownSql(a) if a.iter().any(tl_work::SliceAction::undo))
}

/// Whether single parents of a refreshed result can be undone. Any other
/// result is replaced, and restored, as a whole.
pub(super) fn undone_by_rows(node: &OpNode) -> bool {
    node.actors.is_empty() && (node.one_row_scope() || node.stream_driver() == Some("row"))
}

/// The result before a whole REFRESH, which an UNREFRESH brings back.
pub(super) fn replaced<'a>(probe: &'a ProbeResult, node: &OpNode) -> Option<&'a Completion> {
    probe.replaced.get(&node.id).filter(|before| before.matches(node))
}

pub(super) fn present(node: &OpNode, result: &Completion) -> Result<()> {
    if result.available.len() != result.ports.len() {
        return Err(Error::VersionGone(node.id.0.clone()));
    }
    Ok(())
}

/// An edit of a refreshed table can also be applied to its originals when
/// each parent has exactly one row in a single output.
pub(super) fn carries_original(node: &OpNode) -> bool {
    matches!(node.kind, OpKind::Compute { shape: tl_graph::ComputeShape::Map1To1, .. })
        && node.outputs.len() == 1
        && node.outputs.contains_key("")
        && !node.one_row_scope()
        && !node.routes_alternatives()
}

/// Keep a refresh mask only while its pinned starting view belongs to
/// the released inputs. Otherwise every parent executes anyway, so the
/// selection adds nothing. Originals computed from other inputs are no
/// longer valid results, so an UNREFRESH recomputes them as well.
pub(super) fn rebase(
    mask: &tl_work::MaskSpec,
    prior: Option<&tl_catalog::Completion>,
    snapshot: &str,
) -> Option<tl_work::MaskSpec> {
    let refresh = matches!(mask, tl_work::MaskSpec::PushdownSql(_));
    (refresh && prior.is_none_or(|p| p.dependencies != snapshot)).then_some(tl_work::MaskSpec::None)
}

/// A producer-only run can replace a selection before an append. Check the
/// exact prefix *the consumer observed*, including its column projections.
pub(super) fn append_tail<'a>(
    node: &OpNode,
    parents: &super::decisions::Decisions<'a>,
    prior: &tl_catalog::Completion,
) -> Option<&'a tl_work::WorkIndex> {
    if node.selection_slot().is_none() || prior.overrides && !carries_original(node) {
        return None;
    }
    let tail = parents[&super::sparse::driver(node)?.node].append?;
    let old = dependencies(
        node,
        |slot, id, port| {
            let parent = &parents[id];
            if slot.starts_with("side:") || node.side_slot(slot) {
                return matches!(node.input_delivery(slot), Some(Delivery::Broadcast | Delivery::Value))
                    .then(|| parent.projection(port));
            }
            if parent.append != Some(tail) {
                return None;
            }
            let previous = parent.previous?;
            let root = parent.before.or(previous.tables.get(port)?.root.as_ref());
            Some(Projection { ready: None, snapshot: &previous.snapshot_hash, root })
        },
        None,
    )
    .ok()?;
    (old == prior.dependencies).then_some(tail)
}

pub(super) fn scope_matches<'a>(
    node: &OpNode,
    proof: &Completion,
    root: impl Fn(&NodeId, &str) -> Option<&'a TableRoot>,
) -> bool {
    let slots = node.inputs.iter().map(|(slot, input)| (slot.as_str(), input));
    tl_catalog::ParentCoverage::of(node).matches(proof, slots, root)
}
