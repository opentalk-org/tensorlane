use crate::{Observations, TableRoot};
use tl_core::{Hash, Result, digest, invalid};
use tl_graph::{Delivery, InputOrder, InputRef, InvocationScope, NodeId, OpKind, OpNode};

/// Dependency hashes are consumer-specific. A domain slot includes the order
/// and membership, while an argument or key slot also sees its own values.
pub struct Projection<'a> {
    pub snapshot: &'a str,
    pub root: Option<&'a TableRoot>,
    pub ready: Option<&'a Hash>,
}

impl<'a> Projection<'a> {
    /// The preceding sealed execution commits to the complete state timeline,
    /// even when the actor returned a constant for every input.
    pub fn state(execution: &'a str) -> Self {
        Self { snapshot: execution, root: None, ready: None }
    }

    pub fn sealed(parent: &'a crate::ResolvedNode, slot: &str, port: &str) -> Option<Self> {
        if tl_graph::is_actor_slot(slot) {
            return Some(Self::state(parent.actors.as_deref().or(parent.execution.as_deref())?));
        }
        let table = parent.tables.get(port)?;
        Some(Self {
            snapshot: &parent.snapshot_hash,
            root: Some(table.root.as_ref()?),
            ready: table.ready.as_ref(),
        })
    }

    /// Ordinals read by an aligned call from one editable source (port `""`).
    pub fn fields(node: &OpNode, source: &NodeId) -> Vec<usize> {
        Self::port_fields(node, source, "")
    }

    /// Ordinals read by an aligned call from one producer port. Row-domain
    /// slots have no value dependency. The key must be independent of argument order.
    pub fn port_fields(node: &OpNode, source: &NodeId, port: &str) -> Vec<usize> {
        let mut fields = node
            .inputs
            .values()
            .filter(|input| &input.node == source && input.port.as_deref().unwrap_or_default() == port)
            .filter_map(|input| input.column)
            .collect::<Vec<_>>();
        fields.sort_unstable();
        fields.dedup();
        fields
    }

    /// One ordered set of key ordinals for each direct input domain.
    /// Allows multi-port producers when all slots on that source use the same
    /// port, and allows argument columns from `extend` computed columns.
    pub fn groupings(node: &OpNode) -> Option<tl_core::Map<&NodeId, Vec<usize>>> {
        let OpKind::Compute { call, .. } = &node.kind else { return None };
        let InvocationScope::Keyed { keys } = call.scope else { return None };
        let mut sources = tl_core::Map::new();
        for domain in call.participants().collect::<tl_core::Set<_>>() {
            let row = node.inputs.get(domain)?;
            if sources.contains_key(&row.node) {
                return None;
            }
            let mut columns = Vec::new();
            for index in 0..keys {
                let slot = tl_graph::CallSpec::group_slot(domain, index as usize);
                let input = node.inputs.get(&slot)?;
                if input.node != row.node || input.port != row.port {
                    return None;
                }
                columns.push(input.column?);
            }
            sources.insert(&row.node, columns);
        }
        for arg in call.args.values() {
            if let tl_graph::Arg::Input { value, domain, delivery: Delivery::Iterator | Delivery::List } = arg
            {
                let row = node.inputs.get(domain)?;
                for slot in value.slots() {
                    let field = node.inputs.get(slot)?;
                    if field.node == row.node && field.port != row.port {
                        return None;
                    }
                    field.column?;
                }
            }
        }
        (!sources.is_empty()).then_some(sources)
    }

    /// Bind only the slot facts needed to reproduce a dependency fingerprint.
    pub fn slots(node: &OpNode) -> impl ExactSizeIterator<Item = (&str, &InputRef, bool)> {
        fn sql_whole(sql: &tl_graph::SqlSpec, slot: &str) -> bool {
            if sql.columns.is_empty() {
                return true;
            }
            if !sql.system_inputs.contains(slot) {
                return false;
            }
            // `_id` and `_pos` are fully committed by `root.domain` (and
            // `root.row_ids` when present); provenance/runtime fields need content.
            !sql.provenance.is_empty()
                || sql.volatile
                || sql
                    .query
                    .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                    .any(|tok| matches!(tok, "_job" | "_parent" | "_call" | "_cursor" | "_source"))
        }
        fn loop_whole(body: &tl_graph::DesiredGraph, input: &InputRef) -> bool {
            body.nodes.values().any(|child| {
                child.inputs.iter().any(|(slot, child_input)| {
                    let child_whole = match &child.kind {
                        OpKind::Sql(sql) => sql_whole(sql, slot),
                        _ => false,
                    };
                    child_whole
                        && child_input.node == input.node
                        && child_input.port == input.port
                        && (child_input.column.is_none() || child_input.column == input.column)
                })
            })
        }
        node.inputs.iter().map(|(slot, input)| {
            // Relational plans without proven column dependencies (in particular
            // observable provenance fields) must conservatively depend on the table.
            let whole = match &node.kind {
                OpKind::Loop { body, .. } => loop_whole(body, input),
                OpKind::Sql(sql) => sql_whole(sql, slot),
                _ => false,
            };
            (slot.as_str(), input, whole)
        })
    }

    /// Bind argument order to the proof, preserving the original lineage
    /// for historical reads and stable row identities. A loop seals the
    /// effects of all calls inside its body as one computation.
    pub fn ordered_domains(node: &OpNode) -> bool {
        match &node.kind {
            OpKind::Compute { call, .. } => call.domain_order().is_some(),
            OpKind::Loop { body, .. } => body.nodes.values().any(Self::ordered_domains),
            _ => false,
        }
    }

    /// The planner and publication verifier must hash identical ordered facts.
    pub fn fingerprint<'b>(
        id: &NodeId,
        ordered_domains: bool,
        slots: impl ExactSizeIterator<Item = (&'b str, &'b InputRef, bool)>,
        mut lookup: impl FnMut(&str, &NodeId, &str) -> Option<Projection<'a>>,
        observed: Option<&Observations>,
    ) -> Result<Hash> {
        let mut parts = Vec::with_capacity(1 + 3 * slots.len());
        parts.push(id.0.as_str());
        for (slot, input, whole) in slots {
            let port = input.port.as_deref().unwrap_or_default();
            let data = lookup(slot, &input.node, port).ok_or_else(|| invalid("unknown input port"))?;
            if tl_graph::is_actor_slot(slot)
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
            // One clock per driving domain. Side projections and input-order
            // consumers remain independent of the completion permutation.
            if observed.is_some_and(|record| record.order.is_some())
                && slot.starts_with("group:")
                && !slot.contains('.')
                && let Some(trace) = data.ready
            {
                parts.extend(["completion-order", trace]);
            }
            if root.columns.is_empty() || whole {
                parts.push(&root.content);
                continue;
            }
            parts.push(&root.domain);
            if let Some(ids) = &root.row_ids {
                parts.extend(["port-row-ids", ids]);
            }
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
        let tag = if ordered_domains { "dependencies-ordered-domains-v1" } else { "dependencies" };
        Ok(digest(tag, parts))
    }
}

impl Observations {
    /// The driving domain binds its sealed completion trace in fingerprint.
    /// Without a trace it is already canonical. Latest reads a closed side
    /// input, so the last live row is fixed across all invocations.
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

impl crate::Origin {
    /// A mounted snapshot never serves as evidence of local execution.
    pub fn snapshot(&self, id: &NodeId, ports: &tl_core::Map<String, TableRoot>) -> Hash {
        let header = [&self.store.0, &self.commit, &id.0];
        digest("import", header.into_iter().chain(ports.iter().flat_map(|(p, r)| [p, &r.content])))
    }
}
