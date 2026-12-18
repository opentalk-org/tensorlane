//! Bind immutable sources and compute projected input identities independently
//! from the decision to schedule work.
use tl_catalog::{InputSnapshots, Observations, ProbeResult, ResolvedNode, ResolvedTable, TableRoot};
use tl_core::{Error, Hash, Map, Result, digest, invalid};
use tl_graph::can_widen;
use tl_graph::{Delivery, InputOrder, InputSpec, NodeId, OpKind, OpNode, TargetPort};

pub(super) fn check_import(node: &OpNode, prior: &ResolvedNode) -> Result<()> {
    if !prior.origin.as_ref().is_some_and(|o| !o.commit.is_empty() && !o.store.0.is_empty()) {
        return Err(invalid("dependency requires a pinned store and commit"));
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
    let mut hashes = vec![node.id.0.as_str()];
    for (port, schema) in &node.outputs {
        let root = &proof.ports[port];
        if !proof.available.contains(port)
            || !root.valid(schema.len())
            || prior.tables[port].root.as_ref() != Some(root)
        {
            return Err(gone());
        }
        hashes.extend([port.as_str(), root.content.as_str()]);
    }
    Ok(ResolvedNode {
        snapshot_hash: digest("import", hashes),
        origin: prior.origin.clone(),
        execution: prior.execution.clone(),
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
    let table = ResolvedTable { root: Some(root.clone()), schema: schema.clone() };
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
    Projection::fingerprint(&node.id, Projection::slots(node), lookup, observed)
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
