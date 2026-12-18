//! Position indexes belong to a row domain. A consumer can inherit them
//! only when substituting the prior roots reproduces its exact old inputs.
use super::decisions::scope_matches;
use super::versions::{self, Projection};
use crate::work;
use tl_catalog::{Changes, Completion, TableRoot};
use tl_core::{Error, Map, Result};
use tl_graph::{ComputeShape, Delivery, InputOrder, InvocationScope, NodeId, OpKind, OpNode, PortId};
use tl_work::{MaskSpec, WorkIndex};

pub(super) fn check(change: &Changes, before: &TableRoot, after: &TableRoot) -> Result<()> {
    if change.previous != before.content
        || change.current != after.content
        || change.previous == change.current
        || !change.selection.valid()
        || change.selection.rows == 0
        || change.selection.rows > after.rows
        || before.domain != after.domain
        || before.rows != after.rows
    {
        return Err(Error::PlanStale);
    }
    Ok(())
}

type Input<'a> = (&'a TableRoot, Option<(&'a WorkIndex, &'a TableRoot)>);

pub(super) fn aligned<'a>(
    node: &OpNode,
    prior: &Completion,
    lookup: impl Fn(&NodeId, &str) -> Option<Input<'a>>,
) -> Option<WorkIndex> {
    let OpKind::Compute { shape: ComputeShape::Map1To1 | ComputeShape::Expand1ToN, call, .. } = &node.kind
    else {
        return None;
    };
    if call.scope != InvocationScope::Row || call.order != InputOrder::Input {
        return None;
    }
    let row = node.inputs.get("row")?;
    let (domain, _) = lookup(&row.node, row.port.as_deref().unwrap_or_default())?;
    if !scope_matches(node, prior, |_, _| Some(domain)) {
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
    changes: &Map<PortId, Changes>,
) -> Result<Map<PortId, WorkIndex>> {
    let mut result = Map::new();
    for (port, change) in changes {
        let before = prior.and_then(|p| p.ports.get(port)).ok_or(Error::PlanStale)?;
        check(change, before, &proof.ports[port])?;
        if !work::changes_rows(node)
            && let MaskSpec::Pages(input) = mask
            && change.selection.rows > input.rows
        {
            return Err(Error::PlanStale);
        }
        result.insert(port.clone(), change.selection.clone());
    }
    if let (Some(old), MaskSpec::Pages(index)) = (prior, mask)
        && !work::changes_rows(node)
    {
        for (port, after) in &proof.ports {
            let before = &old.ports[port];
            if before.domain == after.domain
                && before.rows == after.rows
                && before.content != after.content
                && index.rows > 0
                && index.rows <= after.rows
            {
                result.entry(port.clone()).or_insert_with(|| index.clone());
            }
        }
    }
    Ok(result)
}

pub(super) fn select<'a>(
    node: &OpNode,
    prior: &Completion,
    probe: &tl_catalog::ProbeResult,
    lookup: impl Fn(&NodeId, &str) -> Option<Input<'a>>,
) -> Option<WorkIndex> {
    let Some((source, columns)) = Projection::grouping(node) else { return aligned(node, prior, lookup) };
    let index = probe.buckets.get(source)?.get(&columns)?;
    if !index.valid() || index.generation != probe.epoch || node.has_side_inputs() {
        return None;
    }
    let prior_hash = versions::dependencies(
        node,
        |_, id, port| {
            if id != source {
                return None;
            }
            let (_, old) = lookup(id, port)?.1?;
            Some(Projection { root: Some(old), snapshot: &old.content })
        },
        None,
    )
    .ok()?;
    (prior.dependencies == prior_hash).then(|| index.clone())
}
