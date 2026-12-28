use super::{DesiredGraph, Hash, InputRef, LineageId, LoopBindings, Map, SlotKey, digest};

/// Display-only information from inspecting the pinned source tree.
#[derive(Clone, Debug, Default)]
pub struct OpSource {
    pub code_hash: Hash,
    pub packages: super::Set<String>,
    pub reaches: Vec<String>,
    pub doc: Option<String>,
}

pub(super) fn lineage(op: &str, inputs: &Map<SlotKey, InputRef>) -> LineageId {
    let mut parts = vec![op.to_owned()];
    for (slot, input) in inputs {
        parts.extend([
            slot.clone(),
            input.node.0.clone(),
            input.port.clone().unwrap_or_default(),
            input.column.map(|n| n.to_string()).unwrap_or_default(),
        ]);
    }
    LineageId(digest("lineage", parts))
}

impl super::CallSpec {
    /// Only names enter an operation. Bindings and values stay outside the graph.
    pub fn secret_names(&self) -> tl_core::Set<&str> {
        use super::Arg;
        fn collect<'a>(arg: &'a Arg, names: &mut tl_core::Set<&'a str>) {
            match arg {
                Arg::Secret(name) => {
                    names.insert(name);
                }
                Arg::List(items) | Arg::Tuple(items) => items.iter().for_each(|arg| collect(arg, names)),
                Arg::Record(_, fields) => fields.values().for_each(|arg| collect(arg, names)),
                Arg::Input { .. } | Arg::Literal(_) | Arg::Tensor(..) => (),
            }
        }
        let mut names = tl_core::Set::new();
        for arg in self.args.values().chain(self.constructor.values()) {
            collect(arg, &mut names);
        }
        names
    }
}

impl super::OpNode {
    pub fn secret_names(&self) -> tl_core::Set<&str> {
        use super::OpKind;
        match &self.kind {
            OpKind::Compute { call, .. } => call.secret_names(),
            OpKind::Loop { body, .. } => body.nodes.values().flat_map(Self::secret_names).collect(),
            _ => Default::default(),
        }
    }

    /// The driver of a supported replacement. Filtered results record
    /// surviving positions. Expansions record every parent's child ranges.
    pub fn selection_slot(&self) -> Option<&'static str> {
        match &self.kind {
            super::OpKind::Sql(spec)
                if spec.filtered()
                    && spec.streams_rows()
                    && self
                        .outputs
                        .get("")
                        .is_some_and(|s| s.iter().all(|f| !f.key && !f.ty.contains_blob())) =>
            {
                Some("$in0")
            }
            // Every port of a tuple map patches the same page of its source.
            _ if self.splits_rows()
                && self.actors.is_empty()
                && self.outputs.values().flatten().all(|f| !f.key) =>
            {
                Some("row")
            }
            super::OpKind::Compute { call, shape, .. }
                if (*shape == super::ComputeShape::Expand1ToN
                    || *shape == super::ComputeShape::Map1To1 && self.routes_alternatives())
                    && call.scope == super::InvocationScope::Row
                    && call.order == super::InputOrder::Input
                    && self.actors.is_empty()
                    && self.outputs.values().flatten().all(|f| !f.key && !f.ty.contains_blob()) =>
            {
                Some("row")
            }
            _ => self.projection_slot(),
        }
    }

    /// An ordered, one-for-one result can patch a page of its source.
    /// Masked SQL needs a membership map, and system columns may observe
    /// absolute ordinals outside the assigned page.
    pub fn projection_slot(&self) -> Option<&'static str> {
        match &self.kind {
            super::OpKind::Sql(spec)
                if spec.aligned
                    && spec.incremental
                    && !spec.filtered()
                    && spec.columns.len() == 1
                    && spec.system_inputs.is_empty() =>
            {
                Some("$in0")
            }
            super::OpKind::Compute { shape: super::ComputeShape::Map1To1, call, .. }
                if call.scope == super::InvocationScope::Row
                    && call.order == super::InputOrder::Input
                    && self.outputs.len() == 1
                    && self.outputs.contains_key("") =>
            {
                Some("row")
            }
            _ => None,
        }
    }

    /// A tuple map: every port holds one value per input row, in its order.
    pub fn splits_rows(&self) -> bool {
        matches!(&self.kind, super::OpKind::Compute { shape: super::ComputeShape::Map1To1, call, .. }
            if call.scope == super::InvocationScope::Row && call.order == super::InputOrder::Input)
            && self.outputs.len() > 1
            && !self.routes_alternatives()
    }
}

impl LoopBindings {
    /// The rows of each state, by placeholder index.
    pub fn states(&self) -> impl Iterator<Item = &InputRef> {
        self.feedback.iter().map(|port| &self.exports[port].row)
    }
    pub fn inputs_mut(&mut self) -> impl Iterator<Item = &mut InputRef> {
        self.exports
            .values_mut()
            .flat_map(|out| std::iter::once(&mut out.row).chain(&mut out.columns))
            .chain(self.stop_inputs.values_mut())
    }
    pub fn hash(&self, max: Option<u32>, stop: Option<&str>) -> Hash {
        let mut slots = Map::new();
        for (port, output) in &self.exports {
            slots.insert(format!("row:{port}"), output.row.clone());
            for (i, column) in output.columns.iter().enumerate() {
                slots.insert(format!("col:{port}:{i}"), column.clone());
            }
        }
        for (i, port) in self.feedback.iter().enumerate() {
            slots.insert(format!("feedback:{i}:{port}"), self.exports[port].row.clone());
        }
        for (key, r) in &self.stop_inputs {
            slots.insert(format!("stop:{key}"), r.clone());
        }
        let limit = max.map(|n| n.to_string()).unwrap_or_default();
        digest("loop", [limit.as_str(), stop.unwrap_or_default(), &lineage("bindings", &slots).0])
    }
    pub fn captures(&self, body: &DesiredGraph) -> Map<SlotKey, InputRef> {
        let inputs = body.nodes.values().flat_map(|node| node.value_slots().map(|slot| &node.inputs[slot]));
        let exports = self.exports.values().flat_map(|out| std::iter::once(&out.row).chain(&out.columns));
        let mut unique = Map::new();
        for r in inputs.chain(exports).chain(self.stop_inputs.values()) {
            if !body.nodes.contains_key(&r.node) {
                unique.insert((&r.node, &r.port, r.column), r);
            }
        }
        let mut slots: Map<_, _> =
            unique.into_values().enumerate().map(|(i, r)| (i.to_string(), r.clone())).collect();
        // Keep the execution dependency even when a value projection of
        // the same parent is already captured.
        for node in body.nodes.values() {
            for (slot, parent) in &node.inputs {
                if !body.nodes.contains_key(&parent.node)
                    && let Some(id) = node.actor_input(slot)
                {
                    slots.insert(format!("$actor:{id}"), parent.clone());
                }
            }
        }
        slots
    }
}

/// Table aliases and loop outputs take precedence over a trailing column.
/// Preset checks only need to know whether a selector resolves. Leave port
/// projection lazy so they never allocate or clone all of a wide table.
pub(super) fn select<'a>(
    map: &'a super::SourceMap,
    path: &str,
) -> Option<impl Iterator<Item = &'a InputRef>> {
    let table = map.tables.get(path);
    let first = if let Some(t) = table {
        &t.row
    } else {
        let (prefix, column) = path.rsplit_once('.')?;
        map.tables.get(prefix)?.columns.get(column)?
    };
    let columns = table
        .into_iter()
        .flat_map(|t| t.columns.iter().filter(|(name, _)| !t.temp.contains(*name)).map(|(_, r)| r));
    Some(std::iter::once(first).chain(columns))
}

impl super::SourceMap {
    pub fn target(&self, path: &str) -> Option<impl Iterator<Item = &InputRef>> {
        select(self, path)
    }
}

impl super::PortRef {
    /// Add the source origins of this occurrence and just the selected fields.
    /// A column computed by extend can use a project absent from the row domain.
    pub fn collect_origins<'a>(
        &self,
        selected: &mut super::Set<String>,
        columns: impl IntoIterator<Item = &'a str>,
    ) {
        selected.extend(self.origins.iter().cloned());
        if !self.column_origins.is_empty() {
            for name in columns {
                if let Some(extra) = self.column_origins.get(name) {
                    selected.extend(extra.iter().cloned());
                }
            }
        }
    }
}

impl super::DesiredGraph {
    /// A row map can pair a filter with columns of the filter's ancestor. The
    /// store gathers those ancestor cells by the filter's surviving positions,
    /// which a live driver does not deliver. Such a map waits for the driver to
    /// seal. Inputs that share the driver's row set keep streaming.
    pub fn gathers_ancestor(&self, node: &super::OpNode) -> bool {
        use super::{Arg, Delivery, OpKind};
        let OpKind::Compute { call, .. } = &node.kind else { return false };
        let Some(driver) = node.inputs.get("row") else { return false };
        let rows = self.row_origin(&driver.node);
        call.args.values().any(|arg| match arg {
            Arg::Input { domain, value, delivery: Delivery::Row | Delivery::Batch } if domain == "row" => {
                value
                    .slots()
                    .any(|slot| node.inputs.get(slot).is_some_and(|i| self.row_origin(&i.node) != rows))
            }
            _ => false,
        })
    }

    /// Follow one-to-one, input-ordered results back to the table whose
    /// membership they share. A filter, expansion or source starts a row set.
    fn row_origin<'a>(&'a self, mut id: &'a super::NodeId) -> &'a super::NodeId {
        while let Some(node) = self.nodes.get(id)
            && let Some(slot) = node.projection_slot().or_else(|| node.splits_rows().then_some("row"))
        {
            id = &node.inputs[slot].node;
        }
        id
    }
}
