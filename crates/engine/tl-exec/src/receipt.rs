//! What one completed unit delivered. A receipt is checked against its
//! operation before anyone may treat the result as complete.
use crate::unit::{UnitRef, routing};
use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map};
use tl_graph::{InvocationScope, NodeId, OpKind, OpNode, OutputDelivery, PortId, Schema, TargetPort};
use tl_run::ArtifactId;
use tl_types::Coverage;

/// The port and unit that a stored result belongs to.
pub struct Destination {
    pub output: TargetPort,
    pub unit: UnitRef,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortReceipt {
    pub rows: u64,
    pub artifact: ArtifactId,
    /// Ordered child ranges, including successful empty parents.
    pub offsets: Hash,
    pub blobs: Option<Hash>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnitReceipt {
    pub node: NodeId,
    pub unit: UnitRef,
    pub execution: Hash,
    pub dependencies: Hash,
    pub attempt: u64,
    pub coverage: Coverage,
    pub ports: Map<PortId, PortReceipt>,
}

/// Whether the coverage is sealed and explains the rows of every port.
fn covers(coverage: &Coverage, op: &OpNode, mut rows: impl Iterator<Item = u64>) -> bool {
    let sealed = !coverage.root.is_empty()
        && !coverage.order.is_empty()
        && coverage.completed == coverage.scopes
        && routing(op, coverage.routes.as_ref());
    if !sealed || op.outputs.is_empty() {
        return false;
    }
    // A stop decision is an ordinary output of zero or one rows.
    if let OpKind::Loop { max_iters, stop_cond, .. } = &op.kind
        && op.loop_stage().is_none()
    {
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

impl PortReceipt {
    /// A nonempty port that can contain blob references carries the root of
    /// its block links. A zero-row port has no blocks to link.
    pub fn needs_blob_root(schema: &Schema, rows: u64) -> bool {
        rows > 0 && schema.iter().any(|field| field.ty.contains_blob())
    }
}

impl UnitReceipt {
    /// The receipt covers one assigned logical range across all outputs.
    pub fn matches(&self, op: &OpNode, attempt: u64) -> bool {
        if self.node != op.id
            || self.attempt != attempt
            || self.execution.is_empty()
            || self.dependencies.is_empty()
            || !self.unit.matches(op)
            || self.ports.keys().ne(op.outputs.keys())
            || !covers(&self.coverage, op, self.ports.values().map(|p| p.rows))
        {
            return false;
        }
        let aligned = !op.routes_alternatives()
            && matches!(&op.kind, OpKind::Compute { call, .. } if call.output != OutputDelivery::Independent);
        let Some(first) = self.ports.values().next() else { return false };
        self.ports.iter().all(|(port, p)| {
            !p.artifact.0.is_empty()
                && !p.offsets.is_empty()
                && p.blobs.is_some() == PortReceipt::needs_blob_root(&op.outputs[port], p.rows)
                && p.blobs.as_ref().is_none_or(|root| !root.is_empty())
                && (!aligned || p.offsets == first.offsets)
        })
    }
}
