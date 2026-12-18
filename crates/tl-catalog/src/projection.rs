use crate::{Observations, TableRoot};
use tl_core::{Hash, Result, digest, invalid};
use tl_graph::{Delivery, InputOrder, InputRef, InvocationScope, NodeId, OpKind, OpNode};

/// Dependency hashes are consumer-specific. A domain slot includes the order
/// and membership, while an argument or key slot also sees its own values.
pub struct Projection<'a> {
    pub snapshot: &'a str,
    pub root: Option<&'a TableRoot>,
}

impl<'a> Projection<'a> {
    /// The preceding sealed execution commits to the complete state timeline,
    /// even when the actor returned a constant for every input.
    pub fn state(execution: &'a str) -> Self {
        Self { snapshot: execution, root: None }
    }

    pub fn sealed(parent: &'a crate::ResolvedNode, slot: &str, port: &str) -> Option<Self> {
        if slot == tl_graph::ACTOR_STATE {
            return Some(Self::state(parent.execution.as_deref()?));
        }
        let root = parent.tables.get(port)?.root.as_ref()?;
        Some(Self { snapshot: &parent.snapshot_hash, root: Some(root) })
    }

    /// Ordinals read by an aligned call from one editable source. Row-domain
    /// slots have no value dependency. The key must be independent of argument order.
    pub fn fields(node: &OpNode, source: &NodeId) -> Vec<usize> {
        let mut fields = node
            .inputs
            .values()
            .filter(|input| &input.node == source && input.port.is_none())
            .filter_map(|input| input.column)
            .collect::<Vec<_>>();
        fields.sort_unstable();
        fields.dedup();
        fields
    }

    // A single changed row domain permits a compact old/new key union. Multiple
    // domains need a verified union of the changes before we can narrow the work.
    pub fn grouping(node: &OpNode) -> Option<(&NodeId, Vec<usize>)> {
        let OpKind::Compute { call, .. } = &node.kind else { return None };
        let InvocationScope::Keyed { keys } = call.scope else { return None };
        let domain = call.participants().next()?;
        if call.participants().any(|d| d != domain) {
            return None;
        }
        let source = &node.inputs.get(domain)?.node;
        let mut columns = Vec::new();
        for index in 0..keys {
            let slot = tl_graph::CallSpec::group_slot(domain, index as usize);
            let input = node.inputs.get(&slot)?;
            if &input.node != source || input.port.is_some() {
                return None;
            }
            columns.push(input.column?);
        }
        Some((source, columns))
    }

    /// Bind only the slot facts needed to reproduce a dependency fingerprint.
    pub fn slots(node: &OpNode) -> impl ExactSizeIterator<Item = (&str, &InputRef, bool)> {
        node.inputs.iter().map(|(slot, input)| {
            // Relational plans without proven column dependencies (in particular
            // observable system fields) must conservatively depend on the table.
            let whole = match &node.kind {
                OpKind::Loop { .. } => true,
                OpKind::Sql(sql) => sql.columns.is_empty() || sql.system_inputs.contains(slot),
                _ => false,
            };
            (slot.as_str(), input, whole)
        })
    }

    /// The planner and publication verifier must hash identical ordered facts.
    pub fn fingerprint<'b>(
        id: &NodeId,
        slots: impl ExactSizeIterator<Item = (&'b str, &'b InputRef, bool)>,
        mut lookup: impl FnMut(&str, &NodeId, &str) -> Option<Projection<'a>>,
        observed: Option<&Observations>,
    ) -> Result<Hash> {
        let mut parts = Vec::with_capacity(1 + 3 * slots.len());
        parts.push(id.0.as_str());
        for (slot, input, whole) in slots {
            let port = input.port.as_deref().unwrap_or_default();
            let data = lookup(slot, &input.node, port).ok_or_else(|| invalid("unknown input port"))?;
            if slot == tl_graph::ACTOR_STATE
                && (data.root.is_some()
                    || data.snapshot.is_empty()
                    || input.column.is_some()
                    || input.port.is_some())
            {
                return Err(invalid("invalid actor state dependency"));
            }
            parts.push(slot);
            let Some(root) = data.root else {
                parts.push(data.snapshot);
                continue;
            };
            if root.columns.is_empty() || whole {
                parts.push(&root.content);
                continue;
            }
            parts.push(&root.domain);
            if let Some(column) = input.column {
                parts.push(
                    root.columns.get(column).ok_or_else(|| invalid("missing projected column version"))?,
                );
            }
        }
        if let Some(facts) = observed {
            for (file, hash) in &facts.files {
                parts.extend(["file", &file.0, hash]);
            }
            if let Some(order) = &facts.order {
                parts.extend(["order", order]);
            }
            for (slot, sample) in &facts.samples {
                parts.extend(["sample", slot, sample]);
            }
        }
        Ok(digest("dependencies", parts))
    }
}

impl Observations {
    /// A closed stream admits a compact replay description. Every producer
    /// has already sealed its ordered input, so ready delivery is the identity
    /// permutation and the last live row is fixed across all invocations.
    /// These descriptors are relative to the projected versions in the same
    /// fingerprint. Neither descriptor can stand in for an input version.
    pub fn closed(node: &OpNode) -> Option<Self> {
        let OpKind::Compute { call, .. } = &node.kind else { return None };
        let mut facts = Self::default();
        if call.order == InputOrder::Ready {
            facts.order = Some(digest("closed-input-order-v1", [&node.id.0]));
        }
        for slot in node.inputs.keys().filter(|s| s.starts_with("side:")) {
            if node.input_delivery(slot) == Some(Delivery::Latest) {
                let sample = digest("closed-last-live-row-v1", [&node.id.0, slot]);
                facts.samples.insert(slot.clone(), sample);
            }
        }
        (facts.order.is_some() || !facts.samples.is_empty()).then_some(facts)
    }
}
