//! Resolve one selected row through the immutable execution proof. A join,
//! aggregate, edit or evicted source terminates the path. Coincident ordinal
//! positions alone never establish an edge.
use super::{QueryAccess, commit, proofs, verified};
use crate::{
    data::table,
    db::Transaction,
    pages::{self, Tree},
};
use tl_catalog::{ResolvedNode, TableRoot};
use tl_core::{Error, Hash, Map, Result};
use tl_graph::{ComputeShape, DesiredGraph, InputOrder, InvocationScope, NodeId, OpKind, TargetPort};

pub struct RowLink {
    pub parent: TargetPort,
    pub position: u64,
    pub id: String,
    pub slot: String,
    /// Zero-based index among this parent's emissions to the selected port.
    pub emission: Option<u64>,
}

type Nodes = Map<NodeId, (ResolvedNode, proofs::Certificate)>;

impl<S> QueryAccess<S> {
    /// Metadata only. The caller binds public names from the archived program
    /// and applies normal SQL authorization separately for any payload reads.
    pub fn row_lineage(
        &self,
        row: &(NodeId, String),
        block: u64,
        position: u64,
        graph: &DesiredGraph,
    ) -> Result<Vec<RowLink>> {
        let selected = self.tables.get(row).ok_or(Error::PlanStale)?;
        self.store.read(|tx, f| {
            self._snapshot.check(f)?;
            let id = self._snapshot.base.destination.as_deref().ok_or(Error::PlanStale)?;
            let nodes = verified(tx, f, &commit(tx, id)?, std::iter::once(&row.0))?;
            let mut cursor = TargetPort { node: row.0.clone(), port: Some(row.1.clone()) };
            let root = root(&nodes, &cursor)?;
            let layout = table(tx, &root.content)?;
            if root != &selected.root || layout.root != *root || !layout.contains_at(tx, block, position)? {
                return Err(Error::PlanStale);
            }
            let mut pos = position;
            let mut path = Vec::new();
            for _ in 0..12 {
                let Some(link) = parent(tx, graph, &nodes, &cursor, pos)? else { break };
                cursor = link.parent.clone();
                pos = link.position;
                path.push(link);
            }
            Ok(path)
        })
    }
}

fn root<'a>(nodes: &'a Nodes, key: &TargetPort) -> Result<&'a TableRoot> {
    let (_, cert) = nodes.get(&key.node).ok_or(Error::PlanStale)?;
    cert.proof.ports.get(key.port.as_deref().unwrap_or_default()).ok_or(Error::PlanStale)
}

fn parent(
    tx: &dyn Transaction,
    graph: &DesiredGraph,
    nodes: &Nodes,
    key: &TargetPort,
    pos: u64,
) -> Result<Option<RowLink>> {
    let (_, cert) = nodes.get(&key.node).ok_or(Error::PlanStale)?;
    let (Some(inputs), Some(op)) = (&cert.inputs, graph.nodes.get(&key.node)) else { return Ok(None) };
    // KEEP may have retained a different executable. Do not infer the
    // recorded call from a later function with a different signature.
    if cert.proof.overrides
        || cert.executed_by(&op.op_hash).is_err()
        || inputs.iter().map(|(slot, (r, _))| (slot, r)).ne(op.inputs.iter())
    {
        return Ok(None);
    }
    let source = |slot: &str| {
        let r = &inputs.get(slot).ok_or(Error::PlanStale)?.0;
        if r.column.is_some() {
            return Err(Error::PlanStale);
        }
        Ok(r.target())
    };
    let (slot, ordinal, emission) = match &op.kind {
        OpKind::Sql(s) if (s.aligned || s.filtered()) && s.columns.len() == 1 => ("$in0".into(), None, None),
        OpKind::Compute { shape, call, .. }
            if call.scope == InvocationScope::Row && call.order == InputOrder::Input =>
        {
            if *shape == ComputeShape::Map1To1 && !op.routes_alternatives() {
                ("row".into(), None, None)
            } else if matches!(shape, ComputeShape::Map1To1 | ComputeShape::Expand1ToN) {
                let port = key.port.as_deref().unwrap_or_default();
                let scopes = root(nodes, &source("row")?)?.rows;
                let Some((index, emitted)) = expansion(tx, cert, port, scopes, pos)? else { return Ok(None) };
                ("row".into(), Some(index), Some(emitted))
            } else {
                return Ok(None);
            }
        }
        OpKind::Union => {
            // Same numeric input order as the union reader. Repeated inputs
            // are separate occurrences, even with identical content roots.
            let mut remaining = pos;
            let mut selected = None;
            for i in 0..inputs.values().filter(|(r, _)| r.column.is_none()).count() {
                let slot = i.to_string();
                let rows = root(nodes, &source(&slot)?)?.rows;
                if remaining < rows {
                    selected = Some((slot, Some(remaining), None));
                    break;
                }
                remaining -= rows;
            }
            selected.ok_or(Error::PlanStale)?
        }
        _ => return Ok(None),
    };
    let parent = source(&slot)?;
    let (_, prev) = nodes.get(&parent.node).ok_or(Error::PlanStale)?;
    if !prev.proof.available.contains(parent.port.as_deref().unwrap_or_default()) {
        return Ok(None);
    }
    let before = root(nodes, &parent)?;
    let upstream = table(tx, &before.content)?;
    let after = root(nodes, key)?;
    let current = table(tx, &after.content)?;
    if upstream.root != *before || current.root != *after {
        return Err(Error::PlanStale);
    }
    let position = if let Some(i) = ordinal {
        if !current.dense() || pos >= after.rows {
            return Err(Error::PlanStale);
        }
        let Some(p) = upstream.position_at(tx, i)? else { return Ok(None) };
        p
    } else {
        pos
    };
    let id = upstream.inspected_id(tx, position)?;
    if ordinal.is_none() && current.inspected_id(tx, pos)? != id {
        return Ok(None);
    }
    Ok(Some(RowLink { parent, position, id, slot, emission }))
}

fn expansion(
    tx: &dyn Transaction,
    cert: &proofs::Certificate,
    port: &str,
    scopes: u64,
    pos: u64,
) -> Result<Option<(u64, u64)>> {
    let c = &cert.proof.coverage;
    let base = proofs::coverage(c.scopes, &cert.proof.ports)?;
    if c.scopes != scopes || proofs::bundle_coverage(base, c.order.clone(), c.routes.clone())? != *c {
        return Ok(None);
    }
    let offsets: Map<String, Hash> = pages::load(tx, &c.order)?;
    let (kind, count, tree): (String, u64, Tree) =
        pages::load(tx, offsets.get(port).ok_or(Error::PlanStale)?)?;
    if kind != "parents" || count != scopes {
        return Err(Error::PlanStale);
    }
    parent_at(scopes, pos, |i| pages::load_bytes(tx, &tree.at(tx, i)?)).map(Some)
}

// End offsets repeat for parents with no emissions. Find the first strictly
// greater offset by page and then within the page. No per-row catalog index.
fn parent_at(scopes: u64, child: u64, mut load: impl FnMut(u64) -> Result<Vec<u8>>) -> Result<(u64, u64)> {
    const PER_PAGE: u64 = pages::MAX_PAGE as u64 / 8;
    let (mut lo, mut hi) = (0, scopes.div_ceil(PER_PAGE));
    let mut previous = 0;
    while lo < hi {
        let page = lo + (hi - lo - 1) / 2;
        let start = page * PER_PAGE;
        let data = load(page)?;
        let words = data.as_chunks::<8>();
        if !words.1.is_empty() || words.0.len() as u64 != (scopes - start).min(PER_PAGE) {
            return Err(Error::PlanStale);
        }
        let ends = words.0;
        let end = u64::from_le_bytes(*ends.last().ok_or(Error::PlanStale)?);
        if end <= child {
            previous = end;
            lo = page + 1;
        } else if page == lo {
            let i = ends.partition_point(|v| u64::from_le_bytes(*v) <= child);
            if i > 0 {
                previous = u64::from_le_bytes(ends[i - 1]);
            }
            if i >= ends.len() || previous > child {
                return Err(Error::PlanStale);
            }
            return Ok((start + i as u64, child - previous));
        } else {
            hi = page + 1;
        }
    }
    Err(Error::PlanStale)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn resolves_empty_scopes_and_page_boundaries() {
        let n = pages::MAX_PAGE as u64 / 8;
        let scopes = n * 4 + 5;
        let mut probes = 0;
        let mut resolve = |child| {
            parent_at(scopes, child, |page| {
                probes += 1;
                let start = page * n;
                Ok((start..(start + n).min(scopes))
                    .flat_map(|i| {
                        let end = if i < n - 1 {
                            0u64
                        } else if i < n {
                            2
                        } else if i < 2 * n {
                            6
                        } else if i < 4 * n + 3 {
                            9
                        } else {
                            10
                        };
                        end.to_le_bytes()
                    })
                    .collect())
            })
        };
        for (i, pair) in [
            (n - 1, 0),
            (n - 1, 1),
            (n, 0),
            (n, 1),
            (n, 2),
            (n, 3),
            (2 * n, 0),
            (2 * n, 1),
            (2 * n, 2),
            (4 * n + 3, 0),
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(resolve(i as u64).unwrap(), pair);
        }
        assert!(resolve(10).is_err());
        assert!(probes <= 44);
        assert!(parent_at(1, 0, |_| Ok(vec![0; 7])).is_err());
        assert!(parent_at(0, 0, |_| panic!()).is_err());
    }
}
