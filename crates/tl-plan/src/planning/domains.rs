//! Count driving domains once, independent of the number of projected cells.
//! The plan carries an ordered root per domain. Only inline literals already
//! resident in the graph can bypass range resolution.
use super::decisions::Decision;
use crate::work;
use tl_catalog::{ResolvedGraph, TableRoot};
use tl_core::{Hash, Map, Result, Set, invalid};
use tl_graph::{ComputeShape, InputRef, InputSpec, NodeId, OpKind, OpNode};
use tl_work::{ChunkVersion, MaskSpec, WorkKind, WorkVolume};

#[derive(Clone, Default)]
struct Layout {
    roots: Vec<Hash>,
    blocks: u64,
    rows: u64,
    literal: Option<Hash>,
}

impl From<&TableRoot> for Layout {
    fn from(root: &TableRoot) -> Self {
        Self { roots: vec![root.domain.clone()], blocks: root.blocks, rows: root.rows, literal: None }
    }
}

impl Layout {
    fn extend(&mut self, data: Self) -> Result<()> {
        self.literal = if self.roots.is_empty() { data.literal } else { None };
        self.roots.extend(data.roots);
        self.blocks = self.blocks.checked_add(data.blocks).ok_or_else(|| invalid("block count overflow"))?;
        self.rows = self.rows.checked_add(data.rows).ok_or_else(|| invalid("row count overflow"))?;
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Progress {
    pub resolved: ResolvedGraph,
    layouts: Map<NodeId, Layout>,
    dynamic: Set<NodeId>,
}

impl Progress {
    pub fn assign(&mut self, node: &OpNode, step: &Decision<'_>) -> Result<(WorkKind, WorkVolume)> {
        if matches!(node.kind, OpKind::Input(InputSpec::External { .. })) && step.source.is_none() {
            self.dynamic.insert(node.id.clone());
            return Ok((WorkKind::Source, WorkVolume::Dynamic { blocked_by: Vec::new() }));
        }
        let compare = step.reuse.is_some() && matches!(step.mask, MaskSpec::None);
        if compare || node.inputs.values().any(|r| self.dynamic.contains(&r.node)) {
            // Include other unfinished parents at fan-in. Count a parent only
            // once, even when several projections refer to the same table.
            let waiting: Set<_> = node
                .inputs
                .values()
                .filter(|r| {
                    self.resolved.nodes[&r.node].tables[r.port.as_deref().unwrap_or_default()].root.is_none()
                })
                .map(|r| r.node.clone())
                .collect();
            if !waiting.is_empty() {
                self.dynamic.insert(node.id.clone());
                return Ok((
                    WorkKind::Dynamic,
                    WorkVolume::Dynamic { blocked_by: waiting.into_iter().collect() },
                ));
            }
        }
        let layout = if let Some(root) = &step.source {
            let mut data = Layout::from(root);
            if matches!(node.kind, OpKind::Input(InputSpec::Inline(_))) {
                data.literal = Some(node.id.0.clone());
            }
            data
        } else {
            layout(node, |r| {
                let parent = &self.resolved.nodes[&r.node];
                let table = &parent.tables[r.port.as_deref().unwrap_or_default()];
                self.layouts.get(&r.node).cloned().or_else(|| table.root.as_ref().map(Layout::from))
            })?
        };
        let sparse = matches!(step.mask, MaskSpec::Pages(_)) && step.reuse.is_some() && step.append.is_none();
        if work::changes_rows(node) || sparse {
            self.dynamic.insert(node.id.clone());
        } else {
            self.layouts.insert(node.id.clone(), layout.clone());
        }
        Ok(size(node, &step.mask, layout))
    }
}

pub(super) fn resolved<'a>(
    node: &OpNode,
    mask: &MaskSpec,
    root: impl Fn(&InputRef) -> Option<&'a TableRoot>,
) -> Result<(WorkKind, WorkVolume)> {
    let data = layout(node, |r| root(r).map(Layout::from))?;
    Ok(size(node, mask, data))
}

fn size(node: &OpNode, mask: &MaskSpec, mut layout: Layout) -> (WorkKind, WorkVolume) {
    let (chunks, rows_upper_bound) = match mask {
        MaskSpec::Pages(index) => (index.units, index.rows),
        _ => (layout.blocks, layout.rows),
    };
    use ComputeShape::*;
    let kind = match &node.kind {
        OpKind::Loop { .. } => WorkKind::Loop,
        OpKind::Compute { shape: Source | Once, .. } | OpKind::Input(_) => WorkKind::Source,
        OpKind::Compute { shape: Reduce | ManyToMany, .. } => WorkKind::Bucketed,
        _ => match layout.literal.take() {
            Some(hash) if !matches!(mask, MaskSpec::Pages(_)) => {
                WorkKind::Chunked(vec![ChunkVersion { hash, rows: layout.rows, ..Default::default() }])
            }
            _ => WorkKind::Blocks(layout.roots),
        },
    };
    (kind, WorkVolume::Exact { chunks, rows_upper_bound })
}

fn layout(node: &OpNode, lookup: impl Fn(&InputRef) -> Option<Layout>) -> Result<Layout> {
    let mut drivers = vec![];
    for (slot, r) in &node.inputs {
        let position = match &node.kind {
            OpKind::Compute { call, .. } if slot == "row" || call.participants().any(|d| d == slot) => {
                slot.strip_prefix("group:").and_then(|s| s.parse().ok()).unwrap_or(0)
            }
            OpKind::Union | OpKind::Sql(_) if !slot.contains('.') => {
                slot.trim_start_matches("$in").parse::<usize>().unwrap_or(drivers.len())
            }
            OpKind::Loop { .. } if drivers.is_empty() => 0,
            _ => continue,
        };
        drivers.push((position, r));
    }
    drivers.sort_by_key(|(i, _)| *i);
    let mut layout = Layout::default();
    for (_, r) in drivers {
        layout.extend(lookup(r).ok_or_else(|| invalid("missing input domain root"))?)?;
    }
    Ok(layout)
}
