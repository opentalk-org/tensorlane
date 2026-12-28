//! Structural checks shared by the planner and the lease boundary. Authenticating
//! the referenced pages, including every individual parent, belongs to the store.
use crate::{CheckpointRef, Coverage, Cursor, PortReceipt, UnitReceipt, WorkIndex};
use tl_core::Map;
use tl_graph::{InvocationScope, OpKind, OpNode, OutputDelivery, Schema};

impl WorkIndex {
    pub fn valid(&self) -> bool {
        !self.root.is_empty() && self.units > 0 && self.generation > 0
    }
}

fn routing(op: &OpNode, routes: Option<&String>) -> bool {
    match routes {
        Some(root) => op.routes_alternatives() && !root.is_empty(),
        None => !op.routes_alternatives(),
    }
}

impl Coverage {
    pub fn sealed(&self) -> bool {
        !self.root.is_empty() && !self.order.is_empty() && self.completed == self.scopes
    }

    pub fn matches(&self, op: &OpNode, mut rows: impl Iterator<Item = u64>) -> bool {
        if !self.sealed() || !routing(op, self.routes.as_ref()) || op.outputs.is_empty() {
            return false;
        }
        // A stop decision is an ordinary output of zero or one rows.
        if let OpKind::Loop { max_iters, stop_cond, .. } = &op.kind
            && op.loop_stage().is_none()
        {
            // A loop's scopes count sealed iterations, independent of export sizes.
            let Ok(n) = u32::try_from(self.scopes) else { return false };
            return n > 0
                && match stop_cond {
                    Some(_) => max_iters.is_none_or(|bound| n <= bound),
                    None => *max_iters == Some(n),
                };
        }
        let OpKind::Compute { call, .. } = &op.kind else { return true };
        if matches!(call.scope, InvocationScope::Once | InvocationScope::Global) && self.scopes != 1 {
            return false;
        }
        if self.scopes == 0 {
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
        call.output != OutputDelivery::Single || count == self.scopes
    }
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
            || !self.coverage.matches(op, self.ports.values().map(|p| p.rows))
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

impl CheckpointRef {
    pub fn matches(&self, op: &OpNode, attempt: u64) -> bool {
        self.attempt == attempt
            && self.sequence > 0
            && self.executable == op.op_hash
            && !self.state.0.is_empty()
            && !self.context.is_empty()
            && !self.input_digest.is_empty()
            && routing(op, self.routing.as_ref())
            && self.consumed.keys().eq(op.inputs.keys())
            && self.emitted.keys().eq(op.outputs.keys())
            && self.consumed.values().chain(self.emitted.values()).all(|c| !c.digest.is_empty())
    }

    pub fn advances(&self, old: &Self) -> bool {
        self.sequence > old.sequence
            && self.attempt >= old.attempt
            && self.executable == old.executable
            && self.input_digest == old.input_digest
            && progresses(&old.consumed, &self.consumed)
            && progresses(&old.emitted, &self.emitted)
            && (self.routing == old.routing
                || self.emitted.iter().any(|(port, c)| c.position > old.emitted[port].position))
    }
}

fn progresses(prior: &Map<String, Cursor>, next: &Map<String, Cursor>) -> bool {
    prior.len() == next.len()
        && prior.iter().all(|(slot, a)| {
            next.get(slot).is_some_and(|b| {
                if a.closed {
                    a == b
                } else {
                    b.position > a.position || (b.position == a.position && b.digest == a.digest)
                }
            })
        })
}

impl crate::UnitKey {
    pub fn matches(&self, op: &OpNode) -> bool {
        if self.key().is_empty() {
            return false;
        }
        let OpKind::Compute { call, .. } = &op.kind else { return matches!(self, Self::Chunk(_)) };
        match call.scope {
            InvocationScope::Once | InvocationScope::Global => matches!(self, Self::Global),
            InvocationScope::Row => matches!(self, Self::Chunk(_)),
            InvocationScope::Keyed { keys } => keys > 0 && matches!(self, Self::Bucket(_)),
            InvocationScope::Window { count, .. } | InvocationScope::Ranks { count, .. } => {
                count > 0 && matches!(self, Self::Bucket(_))
            }
        }
    }

    /// Scope-local checkpoint key. Each operation has one kind of unit.
    pub fn key(&self) -> &str {
        match self {
            Self::Global => "global",
            Self::Chunk(key) | Self::Bucket(key) => key,
        }
    }
}

impl crate::Destination {
    pub fn matches(&self, receipt: &UnitReceipt) -> bool {
        self.output.node == receipt.node
            && self.output.port.as_deref() != Some("")
            && receipt.ports.contains_key(self.output.port.as_deref().unwrap_or_default())
            && self.unit == receipt.unit
    }
}
