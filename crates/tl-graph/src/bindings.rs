use super::{DesiredGraph, Hash, InputRef, LineageId, LoopBindings, Map, SlotKey, digest};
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

impl super::OpNode {
    /// A sparse input can drive a projection or a row-local filter.
    /// Filtered results expose positions in their own survivor domain.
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
}

impl LoopBindings {
    pub fn inputs_mut(&mut self) -> impl Iterator<Item = &mut InputRef> {
        self.exports
            .values_mut()
            .flat_map(|out| std::iter::once(&mut out.row).chain(&mut out.columns))
            .chain(self.stop_inputs.values_mut())
            .chain(&mut self.feedback)
    }
    pub fn hash(&self, max: Option<u32>, stop: Option<&str>) -> Hash {
        let mut slots = Map::new();
        for (port, output) in &self.exports {
            slots.insert(format!("row:{port}"), output.row.clone());
            for (i, column) in output.columns.iter().enumerate() {
                slots.insert(format!("col:{port}:{i}"), column.clone());
            }
        }
        for (i, r) in self.feedback.iter().enumerate() {
            slots.insert(format!("feedback:{i}"), r.clone());
        }
        for (key, r) in &self.stop_inputs {
            slots.insert(format!("stop:{key}"), r.clone());
        }
        let limit = max.map(|n| n.to_string()).unwrap_or_default();
        digest("loop", [limit.as_str(), stop.unwrap_or_default(), &lineage("bindings", &slots).0])
    }
    pub fn captures(&self, body: &DesiredGraph) -> Map<SlotKey, InputRef> {
        let inputs = body.nodes.values().flat_map(|node| node.inputs.values());
        let exports = self.exports.values().flat_map(|out| std::iter::once(&out.row).chain(&out.columns));
        let mut unique = Map::new();
        for r in inputs.chain(exports).chain(self.stop_inputs.values()).chain(&self.feedback) {
            if !body.nodes.contains_key(&r.node) {
                unique.insert((&r.node, &r.port, r.column), r);
            }
        }
        unique.into_values().enumerate().map(|(i, r)| (i.to_string(), r.clone())).collect()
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
