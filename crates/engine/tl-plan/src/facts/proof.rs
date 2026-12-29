//! Structural checks that results are complete. Authenticating the referenced
//! pages belongs to the storage kernel.
use tl_core::Hash;
use tl_graph::{ComputeShape, InputRef, InvocationScope, LoopStage, NodeId, OpKind, OpNode, OutputDelivery};
use tl_types::{CompletionProof, Coverage, TableHandle, WorkIndex};

/// Whether a version is known well enough to plan from, for `width` columns.
pub(crate) fn valid_table(table: &TableHandle, width: usize) -> bool {
    !table.content.is_empty()
        && !table.domain.is_empty()
        && table.row_ids.as_ref().is_none_or(|ids| !ids.is_empty())
        && (table.rows == 0 || table.blocks > 0)
        && (table.columns.is_empty()
            || (table.columns.len() == width && table.columns.iter().all(|h| !h.is_empty())))
}

/// A map or SQL projection must inherit its driver's IDs. Different
/// tuple ports can be positionally aligned while carrying distinct IDs.
pub(crate) fn same_rows(a: &TableHandle, b: &TableHandle) -> bool {
    a.rows == b.rows && a.domain == b.domain && a.row_ids == b.row_ids
}

pub(crate) fn valid_index(index: &WorkIndex) -> bool {
    !index.root.is_empty() && index.units > 0 && index.generation > 0
}

fn routing(op: &OpNode, routes: Option<&Hash>) -> bool {
    match routes {
        Some(root) => op.routes_alternatives() && !root.is_empty(),
        None => !op.routes_alternatives(),
    }
}

fn covered(coverage: &Coverage) -> bool {
    !coverage.root.is_empty() && !coverage.order.is_empty() && coverage.completed == coverage.scopes
}

fn covers(coverage: &Coverage, op: &OpNode, mut rows: impl Iterator<Item = u64>) -> bool {
    if !covered(coverage) || !routing(op, coverage.routes.as_ref()) || op.outputs.is_empty() {
        return false;
    }
    // A stop decision is an ordinary output of zero or one rows.
    if op.loop_stage() == Some(LoopStage::Until) {
        return rows.all(|r| r <= 1);
    }
    if let OpKind::Loop { max_iters, stop_cond, .. } = &op.kind {
        // A loop's scopes count sealed iterations, independent of export sizes.
        let Ok(n) = u32::try_from(coverage.scopes) else { return false };
        return n > 0
            && match stop_cond {
                Some(_) => max_iters.is_none_or(|bound| n <= bound),
                None => *max_iters == Some(n),
            };
    }
    let OpKind::Compute { call, .. } = &op.kind else { return true };
    if matches!(call.scope, InvocationScope::Once | InvocationScope::Global) && coverage.scopes != 1 {
        return false;
    }
    if coverage.scopes == 0 {
        return rows.all(|r| r == 0);
    }
    if call.output == OutputDelivery::Independent {
        return true;
    }
    let count = if op.routes_alternatives() {
        let Some(sum) = rows.try_fold(0_u64, u64::checked_add) else { return false };
        sum
    } else {
        let Some(first) = rows.next() else { return false };
        if rows.any(|r| r != first) {
            return false;
        }
        first
    };
    call.output != OutputDelivery::Single || count == coverage.scopes
}

/// Historical results retain the proof for all siblings even when only
/// the selected port's data remains available.
pub(crate) fn sealed(proof: &CompletionProof) -> bool {
    !proof.execution.is_empty()
        && !proof.dependencies.is_empty()
        && !proof.ports.is_empty()
        && covered(&proof.coverage)
        && proof.available.iter().all(|port| proof.ports.contains_key(port))
}

pub(crate) fn proves(proof: &CompletionProof, op: &OpNode) -> bool {
    if !sealed(proof)
        || proof.ports.keys().ne(op.outputs.keys())
        || proof.ports.iter().any(|(port, root)| !valid_table(root, op.outputs[port].len()))
        || !covers(&proof.coverage, op, proof.ports.values().map(|r| r.rows))
    {
        return false;
    }
    let OpKind::Compute { call, .. } = &op.kind else { return true };
    if let InvocationScope::Ranks { count, .. } = call.scope
        && proof.coverage.scopes != u64::from(count)
    {
        return false;
    }
    let mut roots = proof.ports.values();
    let Some(first) = roots.next() else { return false };
    op.routes_alternatives()
        || call.output == OutputDelivery::Independent
        || roots.all(|r| r.domain == first.domain)
}

/// Checks that need the parents' tables as well as a sealed output.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ParentCoverage {
    Rows { aligned: bool },
    Windows(u32),
    Projection,
    Spread,
    Independent,
}

impl ParentCoverage {
    pub(crate) fn of(node: &OpNode) -> Self {
        match &node.kind {
            OpKind::Sql(spec) if spec.aligned => Self::Projection,
            OpKind::Union => Self::Spread,
            OpKind::Compute { call, shape, .. } => match call.scope {
                InvocationScope::Row if node.inputs.contains_key("row") => Self::Rows {
                    aligned: *shape == ComputeShape::Map1To1
                        && !node.routes_alternatives()
                        && call.output == OutputDelivery::Single,
                },
                InvocationScope::Window { keys: 0, count } if node.inputs.contains_key("group:0") => {
                    Self::Windows(count)
                }
                _ => Self::Independent,
            },
            _ => Self::Independent,
        }
    }

    pub(crate) fn matches<'a, 'b>(
        &self,
        proof: &CompletionProof,
        mut inputs: impl Iterator<Item = (&'a str, &'a InputRef)>,
        root: impl Fn(&NodeId, &str) -> Option<&'b TableHandle>,
    ) -> bool {
        let resolve = |input: &InputRef| root(&input.node, input.port.as_deref().unwrap_or_default());
        let mut parent = |name| inputs.find(|(slot, _)| *slot == name).and_then(|(_, input)| resolve(input));
        match self {
            Self::Independent => true,
            Self::Rows { aligned } => parent("row").is_some_and(|input| {
                proof.coverage.scopes == input.rows
                    && (!aligned || proof.ports.values().all(|port| same_rows(port, input)))
            }),
            Self::Windows(count) => parent("group:0").is_some_and(|input| {
                *count != 0 && proof.coverage.scopes == input.rows.div_ceil(u64::from(*count))
            }),
            Self::Projection => parent("$in0").is_some_and(|input| {
                proof.coverage.scopes == input.rows && proof.ports.values().all(|port| same_rows(port, input))
            }),
            Self::Spread => {
                // Each numbered writer contributes its rows, even repeated writers.
                let mut writers = inputs.filter(|(slot, _)| !slot.contains('.'));
                let rows = writers.try_fold(0_u64, |sum, (_, input)| sum.checked_add(resolve(input)?.rows));
                rows.is_some_and(|n| proof.ports.values().all(|port| port.rows == n))
            }
        }
    }
}
