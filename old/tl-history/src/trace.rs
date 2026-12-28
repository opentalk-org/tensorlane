//! Resolve one selected row through the immutable execution proof. A join,
//! aggregate, edit or evicted source terminates the path. Coincident ordinal
//! positions alone never establish an edge.
use crate::{
    checkpoint::actor_coverage,
    commits::Commit,
    reads::{proofs, query::QueryAccess, verified_nodes},
};
use tl_catalog::{ResolvedNode, TableRoot};
use tl_core::{Error, Hash, Map, Result};
use tl_db::Transaction;
use tl_graph::{ComputeShape, DesiredGraph, InputOrder, InvocationScope, NodeId, OpKind, TargetPort};
use tl_owner::Tree;
use tl_table::Table;
use tl_work::RowParents;

pub struct RowLink {
    pub parent: TargetPort,
    pub position: u64,
    pub id: String,
    pub slot: String,
    /// Zero-based index among this parent's emissions to the selected port.
    pub emission: Option<u64>,
}

type Writer = (u64, TargetPort, Option<String>, Option<String>);
type Nodes = Map<NodeId, (ResolvedNode, proofs::Certificate)>;

mod provenance;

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
            let nodes = verified_nodes(tx, f, &Commit::load(tx, id)?, std::iter::once(&row.0))?;
            let mut cursor = TargetPort { node: row.0.clone(), port: Some(row.1.clone()) };
            let root = root(&nodes, &cursor)?;
            let layout = Table::open(tx, &root.content)?;
            if root != &selected.root || layout.root != *root {
                return Err(Error::PlanStale);
            }
            if !layout.contains_at(tx, block, position)? {
                return Err(Error::NotFound(format!("the table has no row {position}")));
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
    let upstream = Table::open(tx, &before.content)?;
    let after = root(nodes, key)?;
    let current = Table::open(tx, &after.content)?;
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
    let Some(tree) = parent_offsets(tx, cert, port, scopes)? else { return Ok(None) };
    parent_at(scopes, pos, |i| tl_owner::load_page_bytes(tx, &tree.at(tx, i)?)).map(Some)
}

fn parent_offsets(
    tx: &dyn Transaction,
    cert: &proofs::Certificate,
    port: &str,
    scopes: u64,
) -> Result<Option<Tree>> {
    let c = &cert.proof.coverage;
    let mut base = tl_table::table_coverage(c.scopes, &cert.proof.ports)?;
    if c.scopes != scopes {
        return Ok(None);
    }
    base.routes = c.routes.clone();
    let order = if tl_table::bundle_coverage(base.clone(), c.order.clone(), c.routes.clone())? == *c {
        c.order.clone()
    } else if actor_coverage(base, c.order.clone()) == *c {
        let checkpoint: tl_stream::Checkpoint = tl_owner::load_page(tx, &c.order)?;
        let Some(key) = checkpoint.offsets else { return Ok(None) };
        key
    } else {
        return Ok(None);
    };
    let offsets: Map<String, Hash> = tl_owner::load_page(tx, &order)?;
    let (kind, count, tree): (String, u64, Tree) =
        tl_owner::load_page(tx, offsets.get(port).ok_or(Error::PlanStale)?)?;
    if kind != "parents" || count != scopes {
        return Err(Error::PlanStale);
    }
    Ok(Some(tree))
}

/// Where the rows of each scope of a list result end, in scope order.
pub fn parent_ends(tx: &dyn Transaction, cert: &proofs::Certificate, port: &str) -> Result<Option<Vec<u64>>> {
    const PER_PAGE: u64 = tl_owner::MAX_PAGE as u64 / 8;
    let scopes = cert.proof.coverage.scopes;
    let Some(tree) = parent_offsets(tx, cert, port, scopes)? else { return Ok(None) };
    let mut ends = Vec::with_capacity(scopes as usize);
    for page in 0..scopes.div_ceil(PER_PAGE) {
        let data = tl_owner::load_page_bytes(tx, &tree.at(tx, page)?)?;
        ends.extend(data.as_chunks::<8>().0.iter().map(|end| u64::from_le_bytes(*end)));
    }
    if ends.len() as u64 != scopes || !ends.is_sorted() {
        return Err(Error::PlanStale);
    }
    Ok(Some(ends))
}

fn row_parents(
    tx: &dyn Transaction,
    graph: &DesiredGraph,
    nodes: &Nodes,
    key: &TargetPort,
) -> Result<RowParents> {
    let (_, cert) = nodes.get(&key.node).ok_or(Error::PlanStale)?;
    let Some(inputs) = &cert.inputs else { return Ok(RowParents::Independent) };
    let op = graph.nodes.get(&key.node).ok_or(Error::PlanStale)?;
    cert.executed_by(&op.op_hash)?;
    if cert.proof.overrides || inputs.iter().map(|(slot, (r, _))| (slot, r)).ne(op.inputs.iter()) {
        return Err(Error::PlanStale);
    }
    let source = |slot: &str| {
        let r = &inputs.get(slot).ok_or(Error::PlanStale)?.0;
        if r.column.is_some() {
            return Err(Error::PlanStale);
        }
        let target = r.target();
        let (_, previous) = nodes.get(&target.node).ok_or(Error::PlanStale)?;
        if !previous.proof.available.contains(target.port.as_deref().unwrap_or_default()) {
            return Err(Error::VersionGone("missing SQL row parent".into()));
        }
        let expected = root(nodes, &target)?;
        let t = Table::open(tx, &expected.content)?;
        if t.root != *expected {
            return Err(Error::PlanStale);
        }
        Ok(t)
    };
    let current = Table::open(tx, &root(nodes, key)?.content)?;
    let mut ids = Vec::new();
    let upstream = match &op.kind {
        OpKind::Union => {
            for i in 0..inputs.values().filter(|(r, _)| r.column.is_none()).count() {
                source(&i.to_string())?.parent_ids(tx, &mut ids)?;
            }
            if !current.dense() || ids.len() as u64 != current.root.rows {
                return Err(Error::PlanStale);
            }
            return Ok(RowParents::Union(ids));
        }
        OpKind::Sql(s) if (s.aligned || s.filtered()) && s.columns.len() == 1 => source("$in0")?,
        OpKind::Compute { shape, call, .. }
            if call.scope == InvocationScope::Row && call.order == InputOrder::Input =>
        {
            let parent = source("row")?;
            if *shape == ComputeShape::Expand1ToN
                || (*shape == ComputeShape::Map1To1 && op.routes_alternatives())
            {
                parent.parent_ids(tx, &mut ids)?;
                let port = key.port.as_deref().unwrap_or_default();
                let tree = parent_offsets(tx, cert, port, parent.root.rows)?.ok_or(Error::PlanStale)?;
                // At most 4,096 parents fit one offset page.
                let mut ranges = Vec::new();
                let mut end = 0;
                if !ids.is_empty() {
                    let data = tl_owner::load_page_bytes(tx, &tree.at(tx, 0)?)?;
                    if data.len() != ids.len() * 8 {
                        return Err(Error::PlanStale);
                    }
                    for (word, id) in data.as_chunks::<8>().0.iter().zip(ids) {
                        let next = u64::from_le_bytes(*word);
                        if next < end {
                            return Err(Error::PlanStale);
                        }
                        if next > end {
                            ranges.push((next, id));
                        }
                        end = next;
                    }
                }
                if !current.dense() || end != current.root.rows {
                    return Err(Error::PlanStale);
                }
                return Ok(RowParents::Emitted(ranges));
            }
            parent
        }
        _ => return Ok(RowParents::Independent),
    };
    if !current.inherits_ids(&upstream) {
        return Err(Error::PlanStale);
    }
    Ok(RowParents::Inherited)
}

// End offsets repeat for parents with no emissions. Find the first strictly
// greater offset by page and then within the page. No per-row catalog index.
fn parent_at(scopes: u64, child: u64, mut load: impl FnMut(u64) -> Result<Vec<u8>>) -> Result<(u64, u64)> {
    const PER_PAGE: u64 = tl_owner::MAX_PAGE as u64 / 8;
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
#[path = "tests/trace.rs"]
mod tests;
