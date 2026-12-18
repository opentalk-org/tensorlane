use crate::{Observations, TableRoot};
use tl_core::{Hash, Result, digest, invalid};
use tl_graph::{InputRef, InvocationScope, NodeId, OpKind, OpNode};

/// Dependency hashes are consumer-specific. A domain slot includes the order
/// and membership, while an argument or key slot also sees its own values.
pub struct Projection<'a> {
    pub snapshot: &'a str,
    pub root: Option<&'a TableRoot>,
}

impl<'a> Projection<'a> {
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
