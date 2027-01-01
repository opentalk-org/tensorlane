//! Source names after their nodes got new identities.
use super::{IdMap, planning, remap};
use tl_core::{Map, Result};
use tl_graph::{SourceMap, SpreadSource, SqlScalar};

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
    // So do their statements. These only locate nodes in an editor, so one of
    // a node that left the graph is dropped and never fails a plan.
    for (id, span) in std::mem::take(&mut updated.spans) {
        if let Some(mapped) = ids.get(&id) {
            updated.spans.entry(mapped.clone()).or_insert(span);
        }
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
    // What such a spread was written as is for display only, so a call that
    // names a node that left the graph is dropped as a whole.
    for (id, sources) in std::mem::take(&mut updated.spread_sources) {
        let Some(id) = ids.get(&id) else { continue };
        for source in sources.into_iter().filter_map(|source| remap_source(source, ids)) {
            let known = updated.spread_sources.entry(id.clone()).or_default();
            if !known.contains(&source) {
                known.push(source);
            }
        }
    }
    // So is a scalar folded into a query, and its loop.
    for (id, scalars) in std::mem::take(&mut updated.sql_scalars) {
        let Some(id) = ids.get(&id) else { continue };
        for scalar in scalars.into_iter().filter_map(|scalar| remap_scalar(scalar, ids)) {
            let known = updated.sql_scalars.entry(id.clone()).or_default();
            if !known.contains(&scalar) {
                known.push(scalar);
            }
        }
    }
    // Nodes that converge under several names have none.
    let mut bindings = Map::<_, Option<String>>::new();
    for (id, name) in std::mem::take(&mut updated.bindings) {
        let Some(id) = ids.get(&id) else { continue };
        let known = bindings.entry(id.clone()).or_insert_with(|| Some(name.clone()));
        if known.as_ref() != Some(&name) {
            *known = None;
        }
    }
    updated.bindings = bindings.into_iter().filter_map(|(id, name)| Some((id, name?))).collect();
    Ok(())
}

fn remap_source(mut source: SpreadSource, ids: &IdMap) -> Option<SpreadSource> {
    let inputs = source.inputs.values_mut().map(|input| &mut input.node);
    for node in source.owner.iter_mut().chain(&mut source.views).chain(inputs) {
        node.clone_from(ids.get(node)?);
    }
    Some(source)
}

fn remap_scalar(mut scalar: SqlScalar, ids: &IdMap) -> Option<SqlScalar> {
    for node in scalar.owner.iter_mut().chain([&mut scalar.input.node]) {
        node.clone_from(ids.get(node)?);
    }
    Some(scalar)
}
