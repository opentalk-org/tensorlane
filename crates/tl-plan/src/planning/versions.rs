//! Bind immutable sources and compute projected input identities independently
//! from the decision to schedule work.
use crate::keys::can_widen;
use std::borrow::Cow;
use tl_catalog::{Observations, ProbeResult, ResolvedNode, ResolvedTable, TableRoot};
use tl_core::{Error, Hash, Map, Result, digest, invalid};
use tl_graph::{Delivery, InputOrder, NodeId, OpKind, OpNode, TargetPort};
use tl_work::ChunkVersion;

pub(crate) fn snapshot_hash(id: &NodeId, chunks: &[ChunkVersion]) -> Hash {
    let start = std::iter::once(Cow::Borrowed(id.0.as_bytes()));
    let parts = chunks.iter().flat_map(|c| {
        [
            Cow::Borrowed(c.hash.as_bytes()),
            Cow::Owned(c.rows.to_le_bytes().to_vec()),
            Cow::Owned(c.writer.as_ref().map(|w| format!("writer:{w}").into_bytes()).unwrap_or_default()),
            Cow::Owned(digest("selection", [&c.selection]).into_bytes()),
            Cow::Borrowed(c.mask.as_ref().map_or("", |m| m.0.as_str()).as_bytes()),
            Cow::Borrowed(c.overlay.as_ref().map_or("", |o| o.mask.0.as_str()).as_bytes()),
            Cow::Borrowed(c.overlay.as_ref().map_or("", |o| o.delta.0.as_str()).as_bytes()),
        ]
    });
    digest("snapshot", start.chain(parts))
}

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
        snapshot_hash: root.content.clone(),
        execution: Some(proof.execution.clone()),
        overrides: proof.overrides,
        tables: Map::from([(String::new(), table)]),
        ..Default::default()
    })
}

pub(super) fn inline(id: &NodeId, rows: u64) -> TableRoot {
    let chunk = ChunkVersion { hash: id.0.clone(), rows, ..Default::default() };
    let content = snapshot_hash(id, &[chunk]);
    TableRoot { domain: content.clone(), content, columns: vec![], rows, blocks: 1 }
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
