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

impl LoopBindings {
    pub(super) fn binding_hash(&self, max: Option<u32>, stop: Option<&str>) -> Hash {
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
    pub(super) fn outer_inputs(&self, body: &DesiredGraph) -> Map<SlotKey, InputRef> {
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
