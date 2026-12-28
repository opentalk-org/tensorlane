//! Value-keyed scope identity (docs/storage.md, `scope_value_key`).
//!
//! The dependency fingerprint binds a computation to its upstream lineage, so
//! it changes whenever anything upstream is edited, even when the consumed
//! values are equal. The value key binds the executable to those values:
//! each slot's namespace-free membership (`shape`) and projected column
//! digests. Row identities, domains and upstream node IDs never enter it, so
//! an unchanged input reached through a different lineage gives the same key.
use super::{Observations, Projection, TableRoot};
use tl_core::{Hash, Result, digest};
use tl_graph::{NodeId, OpKind, OpNode};

/// `None` when the node can observe anything beyond its consumed values:
/// actor state, row IDs (SQL system columns), live samples or completion
/// order. Also `None` when any consumed input lacks a value digest. Such a
/// node never takes the value path; it is checked by lineage only.
pub fn value_key<'a>(
    node: &OpNode,
    mut root: impl FnMut(&NodeId, &str) -> Option<&'a TableRoot>,
) -> Result<Option<Hash>> {
    let observable = match &node.kind {
        OpKind::Compute { .. } => true,
        OpKind::Sql(spec) => spec.system_inputs.is_empty() && !spec.volatile,
        _ => false,
    };
    if !observable || !node.actors.is_empty() || Observations::closed(node).is_some() {
        return Ok(None);
    }
    // Output names are display projections; types and keys are values.
    let outputs: Vec<_> = node
        .outputs
        .iter()
        .map(|(port, schema)| (port, schema.iter().map(|f| (&f.ty, f.key)).collect::<Vec<_>>()))
        .collect();
    let mut parts = vec![
        node.op_hash.clone().into_bytes(),
        format!("{outputs:?}").into_bytes(),
        vec![u8::from(Projection::ordered_domains(node))],
    ];
    for (slot, input, whole) in Projection::slots(node) {
        if tl_graph::is_actor_slot(slot) {
            return Ok(None);
        }
        let Some(table) = root(&input.node, input.port.as_deref().unwrap_or_default()) else {
            return Ok(None);
        };
        if table.shape.is_empty() || table.columns.is_empty() {
            return Ok(None);
        }
        parts.extend([slot.as_bytes().to_vec(), table.shape.clone().into_bytes()]);
        // Mirrors `Projection::fingerprint` with the namespace-free shape in
        // place of the domain: a driving slot without a column consumes only
        // membership; a whole slot consumes every column.
        if whole {
            parts.push(b"whole".to_vec());
            parts.extend(table.columns.iter().map(|c| c.clone().into_bytes()));
        } else if let Some(column) = input.column {
            let Some(value) = table.columns.get(column) else { return Ok(None) };
            parts.extend([column.to_le_bytes().to_vec(), value.clone().into_bytes()]);
        }
    }
    Ok(Some(digest("scope-value-v1", parts)))
}
