//! Position indexes belong to a row domain. A consumer can inherit them
//! only when substituting the prior roots reproduces its exact old inputs.
use super::decisions::scope_matches;
use super::versions::{self, Projection};
use crate::work;
use tl_catalog::{Changes, Completion, TableRoot};
use tl_core::{Error, Map, Result};
use tl_graph::{ComputeShape, Delivery, InputOrder, InvocationScope, NodeId, OpKind, OpNode, PortId};
use tl_work::{MaskSpec, WorkIndex};

fn links(change: &Changes, before: &TableRoot, after: &TableRoot) -> bool {
    change.previous == before.content
        && change.current == after.content
        && change.previous != change.current
        && change.selection.valid()
        && change.selection.rows > 0
        && change.selection.rows <= after.rows
}

pub(super) fn check(change: &Changes, before: &TableRoot, after: &TableRoot, epoch: u64) -> Result<()> {
    if !links(change, before, after) || before.domain != after.domain || before.rows != after.rows {
        return Err(Error::PlanStale);
    }
    for (fields, index) in &change.columns {
        if fields.is_empty()
            || fields.windows(2).any(|p| p[0] >= p[1])
            || fields
                .iter()
                .any(|&col| before.columns.get(col).zip(after.columns.get(col)).is_none_or(|(a, b)| a == b))
            || !index.valid()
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
fn growth(before: &TableRoot, after: &TableRoot, index: &WorkIndex) -> bool {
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

type Input<'a> = (&'a TableRoot, Option<(&'a WorkIndex, &'a TableRoot)>);

/// Use the same field projection for edited sources and newly sealed
/// parents. A missing narrower index retains the verified aggregate mask.
pub(super) fn projected<'a>(
    node: &OpNode,
    id: &NodeId,
    input: Input<'a>,
    change: Option<&'a Changes>,
) -> Input<'a> {
    let (root, Some((union, before))) = input else { return input };
    let Some(change) = change.filter(|c| !c.columns.is_empty()) else { return input };
    let mut fields = Projection::fields(node, id);
    fields.retain(|&col| before.columns.get(col) != root.columns.get(col));
    let mask = change.columns.get(&fields).unwrap_or(union);
    (root, (!fields.is_empty()).then_some((mask, before)))
}

pub(super) fn driver(node: &OpNode) -> Option<&tl_graph::InputRef> {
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
    prior: &Completion,
    lookup: impl Fn(&NodeId, &str) -> Option<Input<'a>>,
) -> Option<WorkIndex> {
    let row = driver(node)?;
    let (domain, change) = lookup(&row.node, row.port.as_deref().unwrap_or_default())?;
    let previous_domain = change.map_or(domain, |(_, old)| old);
    if matches!(&node.kind, OpKind::Sql(s) if s.filtered())
        && (previous_domain.domain != domain.domain || previous_domain.rows != domain.rows)
    {
        return None;
    }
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
                return Some(Projection { snapshot: &current.content, root: Some(current) });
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
            Some(Projection { snapshot: &root.content, root: Some(root) })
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
    prior: Option<&Completion>,
    proof: &Completion,
    mut changes: Map<PortId, Changes>,
) -> Result<Map<PortId, Changes>> {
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
            let aligned = before.domain == after.domain && before.rows == after.rows;
            let tail =
                before.rows.checked_add(index.rows) == Some(after.rows) && growth(before, after, index);
            if (aligned || tail)
                && before.content != after.content
                && index.rows > 0
                && index.rows <= after.rows
            {
                changes.entry(port.clone()).or_insert_with(|| Changes {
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

pub(super) fn select<'a>(
    node: &OpNode,
    prior: &Completion,
    probe: &'a tl_catalog::ProbeResult,
    lookup: impl Fn(&NodeId, &str) -> Option<Input<'a>>,
) -> Option<WorkIndex> {
    let Some((source, columns)) = Projection::grouping(node) else {
        let current = aligned(node, prior, |id, port| {
            Some(projected(node, id, lookup(id, port)?, probe.changes.get(id)))
        });
        if current.is_some() {
            return current;
        }
        let (source, before, mask) = probe.accumulated.get(&node.id)?;
        if !mask.valid() || mask.generation != probe.epoch || mask.rows == 0 {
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
    if node.has_side_inputs() {
        return None;
    }
    let (current, delta) = lookup(source, "")?;
    let matches = |old: &TableRoot, index: &WorkIndex| {
        if !index.valid()
            || index.generation != probe.epoch
            || old.domain != current.domain
            || old.rows != current.rows
            || index.rows != index.units
        {
            return false;
        }
        let hash = versions::dependencies(
            node,
            |_, id, port| {
                (id == source && port.is_empty())
                    .then_some(Projection { root: Some(old), snapshot: &old.content })
            },
            None,
        );
        hash.is_ok_and(|hash| prior.dependencies == hash)
    };
    if let Some((id, old, index)) = probe.accumulated_buckets.get(&node.id)
        && id == source
        && matches(old, index)
    {
        return Some(index.clone());
    }
    let union = probe.buckets.get(source)?.get(&columns)?;
    let index = probe
        .projected_buckets
        .get(source)
        .and_then(|sets| sets.get(&(columns, Projection::fields(node, source))))
        .unwrap_or(union);
    matches(delta?.1, index).then(|| index.clone())
}
