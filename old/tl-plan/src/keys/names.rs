//! Source names after their nodes got new identities.
use super::{IdMap, planning, remap};
use tl_core::Result;
use tl_graph::SourceMap;

pub(crate) fn remap_names(updated: &mut SourceMap, ids: &IdMap) -> Result<()> {
    for table in updated.tables.values_mut() {
        remap(&mut table.row, ids)?;
        for column in table.columns.values_mut() {
            remap(column, ids)?;
        }
    }
    for (id, names) in std::mem::take(&mut updated.historical) {
        let mapped = ids.get(&id).ok_or_else(|| planning(format!("unknown historical binding {id}")))?;
        updated.historical.entry(mapped.clone()).or_default().extend(names);
    }
    // Fn expansion chains are keyed by node. Nodes that converge keep the
    // first chain, as identical calls do at compile time.
    for (id, frames) in std::mem::take(&mut updated.expansions) {
        let mapped = ids.get(&id).ok_or_else(|| planning(format!("unknown expanded node {id}")))?;
        updated.expansions.entry(mapped.clone()).or_insert(frames);
    }
    for nodes in updated.ops.values_mut() {
        *nodes = nodes
            .iter()
            .map(|id| ids.get(id).cloned().ok_or_else(|| planning(format!("unknown op node {id}"))))
            .collect::<Result<_>>()?;
    }
    for nodes in updated.sources.values_mut() {
        *nodes = nodes.iter().filter_map(|id| ids.get(id).cloned()).collect();
    }
    // A cache rule for such a spread goes to the calls of its writers. A call
    // that left the graph since, such as one inside a loop, takes no rule.
    for (id, calls) in std::mem::take(&mut updated.spreads) {
        let calls: Option<Vec<_>> = calls.iter().map(|call| ids.get(call).cloned()).collect();
        if let (Some(id), Some(calls)) = (ids.get(&id), calls) {
            updated.spreads.insert(id.clone(), calls);
        }
    }
    Ok(())
}
