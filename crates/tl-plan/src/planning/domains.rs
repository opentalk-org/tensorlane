//! Count driving domains once, independent of the number of projected cells.
//! The plan carries an ordered root per domain. Only inline literals already
//! resident in the graph can bypass range resolution.
use super::decisions::Decision;
use crate::work;
use tl_catalog::{ResolvedGraph, TableRoot};
use tl_core::{Error, Hash, Map, Result, Set, digest, invalid};
use tl_graph::{ComputeShape, InputRef, InputSpec, NodeId, OpKind, OpNode};
use tl_work::{ChunkVersion, MaskSpec, StageWork, WorkKind, WorkVolume};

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
        let local_file = loop_file(node)?;
        let compare = step.reuse.is_some() && matches!(step.mask, MaskSpec::None);
        if local_file || compare || node.inputs.values().any(|r| self.dynamic.contains(&r.node)) {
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
            if local_file || !waiting.is_empty() {
                self.dynamic.insert(node.id.clone());
                let kind = if waiting.is_empty() { WorkKind::Loop } else { WorkKind::Dynamic };
                return Ok((kind, WorkVolume::Dynamic { blocked_by: waiting.into_iter().collect() }));
            }
        }
        let layout = if let Some(root) = &step.source {
            let mut data = Layout::from(root);
            if matches!(node.kind, OpKind::Input(InputSpec::Inline(_))) {
                // An empty inline source still supplies one logical domain
                // closure, even though its table contains no stored blocks.
                data.blocks = data.blocks.max(1);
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
    if loop_file(node)? {
        return Ok((WorkKind::Loop, WorkVolume::Dynamic { blocked_by: Vec::new() }));
    }
    let data = layout(node, |r| root(r).map(Layout::from))?;
    Ok(size(node, mask, data))
}

// A pinned file version has no row count. The loop itself reads the file,
// so the inner source can never be a stage that releases an outer blocker.
fn loop_file(node: &OpNode) -> Result<bool> {
    let mut found = false;
    if matches!(node.kind, OpKind::Loop { .. }) {
        super::files(node, &mut |_, _, _| {
            found = true;
            Ok(())
        })?;
    }
    Ok(found)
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
            Some(hash) if chunks == 1 && !matches!(mask, MaskSpec::Pages(_)) => {
                WorkKind::Chunked(vec![ChunkVersion { hash, rows: layout.rows, ..Default::default() }])
            }
            _ => WorkKind::Blocks(layout.roots),
        },
    };
    (kind, WorkVolume::Exact { chunks, rows_upper_bound })
}

/// The full ordered domain is one streaming unit starting at logical zero.
/// Inline and retained sources use the same key regardless of storage layout.
pub(super) fn assign_rows(stage: &mut StageWork, root: &TableRoot) -> Result<()> {
    let WorkVolume::Exact { chunks, rows_upper_bound } = stage.volume else {
        return Err(Error::PlanStale);
    };
    if rows_upper_bound != root.rows {
        return Err(Error::PlanStale);
    }
    let key = || digest("assigned-block", [root.domain.as_str(), "0"]);
    match &mut stage.work {
        WorkKind::Blocks(roots)
            if chunks == root.blocks && roots.as_slice() == std::slice::from_ref(&root.domain) =>
        {
            let unit = ChunkVersion { hash: key(), rows: root.rows, ..Default::default() };
            stage.work = WorkKind::Chunked(vec![unit]);
        }
        WorkKind::Chunked(literal)
            if chunks == 1 && root.blocks <= 1 && literal.len() == 1 && literal[0].rows == root.rows =>
        {
            literal[0].hash = key();
        }
        _ => return Err(Error::PlanStale),
    }
    stage.volume = WorkVolume::Exact { chunks: 1, rows_upper_bound };
    Ok(())
}

fn layout(node: &OpNode, lookup: impl Fn(&InputRef) -> Option<Layout>) -> Result<Layout> {
    let mut drivers = vec![];
    let projections_only =
        matches!(node.kind, OpKind::Loop { .. }) && node.inputs.values().all(|r| r.column.is_some());
    let mut projected = Set::new();
    for (slot, r) in &node.inputs {
        let position = match &node.kind {
            OpKind::Compute { call, .. } if slot == "row" || call.participants().any(|d| d == slot) => {
                slot.strip_prefix("group:").and_then(|s| s.parse().ok()).unwrap_or(0)
            }
            OpKind::Union | OpKind::Sql(_) if !slot.contains('.') => {
                slot.trim_start_matches("$in").parse::<usize>().unwrap_or(drivers.len())
            }
            // LoopBindings::captures already coalesces repeated row slots.
            // A projected field may come from a different aligned producer.
            // Count its supplying port only when no row slot crosses the boundary.
            OpKind::Loop { .. }
                if r.column.is_none() || projections_only && projected.insert((&r.node, &r.port)) =>
            {
                drivers.len()
            }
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
