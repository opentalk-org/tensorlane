//! Finds the call a KEEP rule names and the results its alias would replace.
use super::canonicalize;
use tl_catalog::BaseSnapshot;
use tl_core::{Hash, Result};
use tl_graph::{DesiredGraph, NodeId, OpKind, OpNode};

pub(super) fn find<'a>(graph: &'a DesiredGraph, id: &NodeId) -> Option<&'a OpNode> {
    graph.nodes.get(id).or_else(|| {
        graph.nodes.values().find_map(|node| match &node.kind {
            OpKind::Loop { body, .. } => find(body, id),
            _ => None,
        })
    })
}

fn in_loop(graph: &DesiredGraph, hash: &Hash) -> bool {
    graph.nodes.values().any(|node| match &node.kind {
        OpKind::Loop { body, .. } => {
            body.nodes.values().any(|inner| inner.op_hash == *hash) || in_loop(body, hash)
        }
        _ => false,
    })
}

/// An alias covers every call with the same code and constants. Whether the
/// branch already holds results of such a call that this graph still uses.
pub(super) fn occupied(graph: &DesiredGraph, base: &BaseSnapshot<'_>, hash: &Hash) -> Result<bool> {
    let mut own = base.nodes.iter().filter(|(_, node)| node.canonical_op_hash == *hash).peekable();
    if own.peek().is_none() {
        return Ok(false);
    }
    let (current, _) = canonicalize(graph, base.keep_map)?;
    Ok(in_loop(graph, hash) || own.any(|(id, _)| current.nodes.contains_key(id)))
}
