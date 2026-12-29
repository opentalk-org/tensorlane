//! Position indexes belong to a row domain. A consumer can inherit them
//! only when substituting the prior roots reproduces its exact old inputs.
use super::versions::{self, scope_matches};
use crate::facts::{Projection, proof};
use crate::{Accumulated, GroupProjection, ProbeResult, work};
use tl_core::{Error, Map, Result};
use tl_graph::{
    ComputeShape, Delivery, InputOrder, InputRef, InvocationScope, NodeId, OpKind, OpNode, PortId,
};
use tl_types::{CompletionProof, MaskSpec, TableChanges, TableHandle, WorkIndex};

fn links(change: &TableChanges, before: &TableHandle, after: &TableHandle) -> bool {
    change.previous == before.content
        && change.current == after.content
        && change.previous != change.current
        && proof::valid_index(&change.selection)
        && change.selection.rows > 0
        && change.selection.rows <= after.rows
}

pub(super) fn check(
    change: &TableChanges,
    before: &TableHandle,
    after: &TableHandle,
    epoch: u64,
) -> Result<()> {
    if !links(change, before, after) || !proof::same_rows(before, after) {
        return Err(Error::PlanStale);
    }
    for (fields, index) in &change.columns {
        if fields.is_empty()
            || fields.windows(2).any(|p| p[0] >= p[1])
            || fields
                .iter()
                .any(|&col| before.columns.get(col).zip(after.columns.get(col)).is_none_or(|(a, b)| a == b))
            || !proof::valid_index(index)
            || index.generation != epoch
            || index.generation != change.selection.generation
            || index.root == change.selection.root
            || index.units > index.rows
            || index.rows >= change.selection.rows
            || index.units > change.selection.units
        {
            return Err(Error::PlanStale);
        }
    }
    Ok(())
}

/// Only observer masks and aligned results can attest to an unchanged
/// membership prefix. Every new block is complete. Any remaining positions
/// must belong to at least one old block, with a row per selected unit.
fn growth(before: &TableHandle, after: &TableHandle, index: &WorkIndex) -> bool {
    if before.domain == after.domain || before.rows >= after.rows || before.blocks >= after.blocks {
        return false;
    }
    let rows = after.rows - before.rows;
    let blocks = after.blocks - before.blocks;
    let Some(old_rows) = index.rows.checked_sub(rows) else { return false };
    let Some(old_blocks) = index.units.checked_sub(blocks) else { return false };
    blocks <= rows
        && old_rows <= before.rows
        && old_blocks <= before.blocks
        && old_blocks <= old_rows
        && (old_rows == 0) == (old_blocks == 0)
}

/// Verified changes since the versions that earlier results read.
pub(super) struct Indexes<'a> {
    pub epoch: u64,
    pub accumulated: &'a Map<NodeId, Accumulated>,
    pub accumulated_buckets: &'a Map<NodeId, Accumulated>,
    pub buckets: &'a Map<NodeId, Map<Vec<usize>, WorkIndex>>,
    pub projected_buckets: &'a Map<NodeId, Map<GroupProjection, WorkIndex>>,
}

impl<'a> From<&'a ProbeResult> for Indexes<'a> {
    fn from(probe: &'a ProbeResult) -> Self {
        Self {
            epoch: probe.epoch,
            accumulated: &probe.accumulated,
            accumulated_buckets: &probe.accumulated_buckets,
            buckets: &probe.buckets,
            projected_buckets: &probe.projected_buckets,
        }
    }
}

type Input<'a> = (&'a TableHandle, Option<(&'a WorkIndex, &'a TableHandle)>);

/// Use the same field projection for edited sources and newly sealed
/// parents. A missing narrower index retains the verified aggregate mask.
pub(super) fn projected<'a>(
    node: &OpNode,
    id: &NodeId,
    port: &str,
    input: Input<'a>,
    change: Option<&'a TableChanges>,
) -> Input<'a> {
    let (root, Some((union, before))) = input else { return input };
    let Some(change) = change.filter(|c| !c.columns.is_empty()) else { return input };
    let mut fields = Projection::port_fields(node, id, port);
    fields.retain(|&col| before.columns.get(col) != root.columns.get(col));
    let mask = change.columns.get(&fields).unwrap_or(union);
    (root, (!fields.is_empty()).then_some((mask, before)))
}

fn source_port<'a>(node: &'a OpNode, source: &NodeId) -> &'a str {
    node.inputs
        .iter()
        .find(|(slot, r)| !slot.contains('.') && &r.node == source)
        .and_then(|(_, r)| r.port.as_deref())
        .unwrap_or_default()
}

pub(super) fn driver(node: &OpNode) -> Option<&InputRef> {
    let slot = match &node.kind {
        OpKind::Compute { shape: ComputeShape::Map1To1 | ComputeShape::Expand1ToN, call, .. }
            if call.scope == InvocationScope::Row && call.order == InputOrder::Input =>
        {
            "row"
        }
        _ => node.selection_slot()?,
    };
    node.inputs.get(slot)
}

pub(super) fn aligned<'a>(
    node: &OpNode,
    prior: &CompletionProof,
    lookup: impl Fn(&NodeId, &str) -> Option<Input<'a>>,
) -> Option<WorkIndex> {
    if node.selection_slot().is_none() || prior.overrides && !versions::carries_original(node) {
        return None;
    }
    let row = driver(node)?;
    let (domain, change) = lookup(&row.node, row.port.as_deref().unwrap_or_default())?;
    let previous_domain = change.map_or(domain, |(_, old)| old);
    if !scope_matches(node, prior, |_, _| Some(previous_domain)) {
        return None;
    }
    let mut selected = None;
    let previous = versions::dependencies(
        node,
        |slot, id, port| {
            let (current, delta) = lookup(id, port)?;
            // A side input must still match exactly. Its positions never
            // select driving rows, even when both refer to the same table.
            if slot.starts_with("side:")
                || matches!(
                    node.input_delivery(slot),
                    Some(Delivery::Broadcast | Delivery::Value | Delivery::Latest)
                )
            {
                return Some(Projection { ready: None, snapshot: &current.content, root: Some(current) });
            }
            if current.domain != domain.domain || current.rows != domain.rows {
                return None;
            }
            let root = match delta {
                None => current,
                Some((index, old)) => {
                    // Independent masks need a verified union. Picking either
                    // one would drop positions changed on the other edge.
                    if selected.is_some_and(|other| other != index) {
                        return None;
                    }
                    selected = Some(index);
                    old
                }
            };
            Some(Projection { ready: None, snapshot: &root.content, root: Some(root) })
        },
        None,
    )
    .ok()?;
    (previous == prior.dependencies).then_some(selected?).cloned()
}

/// Exact output masks can narrow the input mask. Without them, the positions
/// recomputed by an aligned map bound the changed output positions.
pub(super) fn outputs(
    node: &OpNode,
    mask: &MaskSpec,
    prior: Option<&CompletionProof>,
    proof: &CompletionProof,
    mut changes: Map<PortId, TableChanges>,
) -> Result<Map<PortId, TableChanges>> {
    for (port, change) in &changes {
        let before = prior.and_then(|p| p.ports.get(port)).ok_or(Error::PlanStale)?;
        let after = &proof.ports[port];
        if !work::changes_rows(node)
            && let MaskSpec::Pages(input) = mask
        {
            if change.selection.rows > input.rows || change.selection.units > input.units {
                return Err(Error::PlanStale);
            }
            if before.domain != after.domain {
                if !change.columns.is_empty()
                    || !links(change, before, after)
                    || change.selection.generation != proof.checked_epoch
                    || !growth(before, after, input)
                    || !growth(before, after, &change.selection)
                {
                    return Err(Error::PlanStale);
                }
                continue;
            }
        }
        check(change, before, after, proof.checked_epoch)?;
    }
    if let (Some(old), MaskSpec::Pages(index)) = (prior, mask)
        && !work::changes_rows(node)
    {
        for (port, after) in &proof.ports {
            let before = &old.ports[port];
            if (proof::same_rows(before, after) || growth(before, after, index))
                && before.content != after.content
                && index.rows > 0
                && index.rows <= after.rows
            {
                changes.entry(port.clone()).or_insert_with(|| TableChanges {
                    previous: before.content.clone(),
                    current: after.content.clone(),
                    selection: index.clone(),
                    columns: Map::new(),
                });
            }
        }
    }
    Ok(changes)
}

/// The changed positions of a result that an earlier attempt of this run
/// accepted. They hold only against the seed's result that it patched.
pub(super) fn accepted(node: &OpNode, probe: &ProbeResult) -> Result<Map<PortId, TableChanges>> {
    let id = &node.id;
    let found = (|| {
        let patched = probe.patched.get(id)?;
        let prior = probe.certificates.get(id).filter(|p| p.execution == patched.before)?;
        Some((patched, prior, probe.accepted.get(id)?))
    })();
    let Some((patched, prior, proof)) = found else { return Ok(Map::new()) };
    let mask = patched.mask.clone().map_or(MaskSpec::None, MaskSpec::Pages);
    outputs(node, &mask, Some(prior), proof, patched.changes.clone())
}

pub(super) fn select<'a>(
    node: &OpNode,
    prior: &CompletionProof,
    indexes: &Indexes<'a>,
    lookup: impl Fn(&NodeId, &str) -> Option<Input<'a>>,
    change: impl Fn(&NodeId, &str) -> Option<&'a TableChanges>,
) -> Option<WorkIndex> {
    let Some(sources) = Projection::groupings(node) else {
        let current = aligned(node, prior, |id, port| {
            Some(projected(node, id, port, lookup(id, port)?, change(id, port)))
        });
        if current.is_some() {
            return current;
        }
        let (source, before, mask) = indexes.accumulated.get(&node.id)?;
        if !proof::valid_index(mask) || mask.generation != indexes.epoch || mask.rows == 0 {
            return None;
        }
        // The store retained changes across several edits. Use them only
        // if substituting the original source reproduces this consumer's proof.
        return aligned(node, prior, |id, port| {
            let (root, delta) = lookup(id, port)?;
            if id != source {
                return Some((root, delta));
            }
            let aligned = root.domain == before.domain && root.rows == before.rows && mask.rows <= root.rows;
            if !aligned && !growth(before, root, mask) {
                return None;
            }
            Some((root, Some((mask, before))))
        });
    };
    if node.value_slots().any(|slot| node.input_delivery(slot) == Some(Delivery::Latest)) {
        return None;
    }
    let valid_index = |current: &TableHandle, old: &TableHandle, index: &WorkIndex, membership: bool| {
        proof::valid_index(index)
            && index.generation == indexes.epoch
            && (proof::same_rows(old, current) || membership && old.domain != current.domain)
            && index.rows == index.units
    };
    let matches_old = |olds: &Map<(&NodeId, &str), &TableHandle>| {
        versions::dependencies(
            node,
            |slot, id, port| {
                let root = if !node.side_slot(slot)
                    && let Some(old) = olds.get(&(id, port))
                {
                    old
                } else {
                    lookup(id, port)?.0
                };
                Some(Projection { ready: None, root: Some(root), snapshot: &root.content })
            },
            None,
        )
        .is_ok_and(|hash| prior.dependencies == hash)
    };
    let mut changed: Vec<((&NodeId, &str), &TableHandle, &WorkIndex)> = Vec::new();
    for (source, columns) in sources {
        let port = source_port(node, source);
        let Some((current, delta)) = lookup(source, port) else { continue };
        if let Some((id, old, index)) = indexes.accumulated_buckets.get(&node.id)
            && id == source
            && valid_index(current, old, index, true)
        {
            let one = Map::from([((source, port), old)]);
            if matches_old(&one) {
                return Some(index.clone());
            }
            changed.push(((source, port), old, index));
            continue;
        }
        let Some(union) = indexes.buckets.get(source).and_then(|m| m.get(&columns)) else { continue };
        let fields = Projection::port_fields(node, source, port);
        let index = indexes
            .projected_buckets
            .get(source)
            .and_then(|sets| sets.get(&(columns, fields)))
            .unwrap_or(union);
        let Some((_, old)) = delta else { continue };
        if valid_index(current, old, index, false) {
            let one = Map::from([((source, port), old)]);
            if matches_old(&one) {
                return Some(index.clone());
            }
            changed.push(((source, port), old, index));
        }
    }
    // Multi-domain cogroup edit: reuse only when every changed domain shares
    // one verified union WorkIndex (opaque roots cannot be unioned in tl-plan).
    let (_, _, first) = changed.first()?;
    if changed.len() > 1 && changed.iter().all(|(_, _, idx)| *idx == *first) {
        let olds: Map<_, _> = changed.iter().map(|&(k, old, _)| (k, old)).collect();
        return matches_old(&olds).then(|| (*first).clone());
    }
    None
}
