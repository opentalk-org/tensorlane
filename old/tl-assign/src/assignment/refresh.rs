//! A replacement and its undo share a single immutable starting view.
//! Only the assigned node opens payloads and resolves concrete positions.
use crate::assignment::*;
use tl_catalog::Completion;
use tl_history::Original;
use tl_table::{Patch, Positions, Replacement, Table};
use tl_work::{ChangedUnit, SliceAction};

mod expansion;
pub(super) mod filtered;
mod joined;
mod kept;
pub(super) use joined::{Restore, Selection};
pub(super) use kept::Kept;
mod query;
mod selection;

/// Most blocks an undo reads to find out which restored values differ.
const COMPARED: u64 = 1024;

pub(super) fn literal(node: &OpNode, unit: &UnitKey, root: TableRoot) -> Result<Layout> {
    let OpKind::Input(InputSpec::Inline(rows)) = &node.kind else { return Err(Error::PlanStale) };
    if !node.inputs.is_empty() || unit.key() != node.id.0 || root != TableRoot::literal(node)? {
        return Err(invalid("invalid input source grant"));
    }
    Ok(Layout::Literal { root, rows: rows.clone(), transient: !node.persist.durable() })
}

pub(super) struct StartingView {
    prior: Completion,
    original: Original<Completion>,
    parent: TableRoot,
    schemas: Map<String, Schema>,
    bundled: bool,
    alias: String,
    inputs: Option<query::Inputs>,
    pub(super) actions: Vec<SliceAction>,
}
impl StartingView {
    fn columns(&self, port: &str) -> Result<(Schema, Schema, Vec<usize>)> {
        let mut schema = self.schemas.get(port).ok_or(Error::PlanStale)?.clone();
        schema.extend(tl_graph::ROW_COLUMNS.map(|(name, ty)| Field::new(name, ty)));
        // The caller can only open the columns read by these predicates.
        let mut indices = Map::new();
        indices.insert("_pos", schema.len() - tl_graph::ROW_COLUMNS.len());
        for action in &self.actions {
            if let SliceAction::Port { port: selected, fields, .. } = action
                && selected == port
            {
                for (name, &index) in fields {
                    if indices.insert(name.as_str(), index).is_some_and(|prior| prior != index) {
                        return Err(Error::PlanStale);
                    }
                }
            }
        }
        let mut projection = Vec::with_capacity(indices.len());
        let mut fields = Schema::with_capacity(indices.len());
        for (alias, index) in indices {
            let mut field = schema.get(index).ok_or(Error::PlanStale)?.clone();
            field.name = alias.to_owned();
            fields.push(field);
            projection.push(index);
        }
        Ok((schema, fields, projection))
    }

    pub(super) fn bind<S>(
        store: &Owner<S>,
        node: &OpNode,
        slots: &Map<SlotKey, Slot>,
        before: &Completion,
        actions: &[SliceAction],
    ) -> Result<Self> {
        let parent = match &node.kind {
            _ if node.one_row_scope() || matches!(node.kind, OpKind::Input(InputSpec::Inline(_))) => {
                before.ports.get("")
            }
            _ if node.stream_driver() == Some("row") => slots.get("row").map(|slot| &slot.root),
            _ => None,
        }
        .ok_or(Error::PlanStale)?;
        let bundled = matches!(node.kind, OpKind::Compute { shape: tl_graph::ComputeShape::Expand1ToN, .. })
            || node.routes_alternatives();
        let aligned = |r: &TableRoot| r.rows == parent.rows && r.blocks == parent.blocks;
        // The single invocation of a global reduction consumes every input
        // whole, so only a row driver must align with the selected parents.
        // An input that the driver filters has its own rows and is read by
        // their IDs (`Gather::Ancestor`), which refuses an unrelated table.
        let whole_inputs = node.one_row_scope();
        if parent.rows != before.coverage.scopes
            || !bundled && before.ports.values().any(|r| !r.same_rows(parent) || r.blocks != parent.blocks)
            || !actions.is_empty()
                && !whole_inputs
                && slots.values().any(|s| !s.shared() && s.root.domain == parent.domain && !aligned(&s.root))
        {
            return Err(invalid("predicate selection requires aligned input blocks"));
        }
        let original = store.read(|tx, f| tl_history::refresh_base(tx, f, node, before))?;
        Ok(Self {
            prior: before.clone(),
            original,
            parent: parent.clone(),
            schemas: node.outputs.clone(),
            bundled,
            alias: String::new(),
            inputs: None,
            actions: actions.into(),
        })
    }
    pub(super) fn layout(&self, node: &OpNode, unit: &UnitKey) -> Result<Layout> {
        if matches!(node.kind, OpKind::Input(_)) {
            literal(node, unit, self.parent.clone())
        } else if self.bundled {
            Ok(Layout::Expansion { driver: Parent::Closed(self.parent.clone()), transient: false })
        } else {
            Ok(Layout::Aligned(self.parent.clone()))
        }
    }
    pub(super) fn binding(&self) -> (tl_core::Hash, Original<Completion>) {
        (self.prior.dependencies.clone(), self.original.clone())
    }
}
impl<S: ObjectStore + Clone + 'static> JobAccess<S> {
    pub(super) fn guard(
        &self,
        frames: BoxStream<'static, Result<RecordBatch>>,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let state = self.state.clone();
        let authorized = self.write.authorized.clone();
        Ok(Self::guarded(frames, state, authorized))
    }
    fn guarded(
        frames: BoxStream<'static, Result<RecordBatch>>,
        state: Arc<Mutex<State>>,
        authorized: Arc<std::sync::atomic::AtomicBool>,
    ) -> BoxStream<'static, Result<RecordBatch>> {
        stream::try_unfold((frames, state, authorized), |(frames, state, authorized)| async move {
            let check = || {
                if !authorized.load(std::sync::atomic::Ordering::Acquire) {
                    return Err(Error::PlanStale);
                }
                current(&state)
            };
            check()?;
            let mut frames = frames;
            let batch = frames.try_next().await?;
            check()?;
            Ok(batch.map(|batch| (batch, (frames, state, authorized))))
        })
        .boxed()
    }

    pub(super) fn previous(&self, actions: &[SliceAction], port: &str) -> Result<tl_pack::PredicateInput> {
        current(&self.state)?;
        self.write.live(&self.store)?;
        let view = self.refresh.as_ref().filter(|v| v.actions == actions).ok_or(Error::PlanStale)?;

        if !actions.iter().filter_map(SliceAction::predicate).any(|p| p.0 == port) {
            return Err(Error::PlanStale);
        }
        let (schema, fields, projection) = view.columns(port)?;
        let frames = self.guard(tl_table::tables(&self.store).scan(Scan {
            root: &view.prior.ports[port].content,
            schema: &schema,
            projection: &projection,
        }))?;
        Ok(tl_pack::PredicateInput {
            alias: view.alias.clone(),
            fields,
            frames,
            subquery: self.query(view, port)?,
        })
    }

    pub(super) async fn apply(
        &mut self,
        decisions: Map<String, BoxStream<'_, Result<Vec<usize>>>>,
    ) -> Result<ChangedUnit> {
        let (selected, undo) = self.decide(decisions).await?;
        self.resolve(selected, undo).await
    }

    async fn decide(
        &self,
        decisions: Map<String, BoxStream<'_, Result<Vec<usize>>>>,
    ) -> Result<(Positions, Positions)> {
        current(&self.state)?;
        self.write.live(&self.store)?;
        let view = self.refresh.as_ref().ok_or(Error::PlanStale)?;
        let mut decisions = selection::fold(view, &self.store, decisions)?;
        let t = self.store.read(|tx, _| Table::open(tx, &view.parent.content))?;
        if t.root != view.parent {
            return Err(Error::PlanStale);
        }
        let mut selected = Positions::default();
        let mut undo = Positions::default();
        let mut pending = Vec::new().into_iter();
        // Widths follow live membership after deletes. A SQL frame can
        // straddle blocks or stop halfway through one. Batch metadata reads
        // without holding a transaction while awaiting the worker.
        for start in (0..t.root.blocks).step_by(64) {
            current(&self.state)?;
            tokio::task::yield_now().await;
            let widths = self.store.read(|tx, _| {
                (start..t.root.blocks.min(start + 64))
                    .map(|block| {
                        let width = t.block(tx, block)?.rows;
                        if width > TableRoot::BLOCK_ROWS as u64 {
                            return Err(Error::PlanStale);
                        }
                        Ok((block, width))
                    })
                    .collect::<Result<Vec<_>>>()
            })?;
            for (block, width) in widths {
                let (replace, restore) = block_actions(width, &mut pending, &mut decisions).await?;
                selected.push(&self.store, block, replace)?;
                undo.push(&self.store, block, restore)?;
            }
        }
        finish_actions(pending, decisions).await?;
        Ok((selected, undo))
    }

    async fn resolve(&mut self, selected: Positions, undo: Positions) -> Result<ChangedUnit> {
        let view = self.refresh.as_ref().ok_or(Error::PlanStale)?;
        if self.write.is_literal() {
            // Both replacement and undo resolve to the pinned source.
            self.refresh = None;
            return Ok(ChangedUnit {
                unit: self.unit.clone(),
                rows: selected.rows,
                positions: selected.id()?,
            });
        }

        if view.bundled {
            let change =
                ChangedUnit { unit: self.unit.clone(), rows: selected.rows, positions: selected.id()? };
            current(&self.state)?;
            self.write.live(&self.store)?;
            let view = self.refresh.take().ok_or(Error::PlanStale)?;
            let Original::Bundle(original) = view.original else { return Err(Error::PlanStale) };
            let replacement = Replacement {
                prior: view.prior,
                selected: Arc::new(selected),
                undo: (undo.rows != 0).then_some((original, undo)),
            };
            self.write.layout = Layout::Expansion {
                driver: Parent::Selected(view.parent, Box::new(replacement)),
                transient: false,
            };
            return Ok(change);
        }
        let mut bases = Map::new();
        for (port, previous) in &view.prior.ports {
            let original = view.original.port(port)?;
            let base = self.restore(previous, original, &undo).await?;
            bases.insert(port.clone(), base);
        }
        current(&self.state)?;
        self.write.live(&self.store)?;
        let restored = match bases.iter().find(|(port, base)| view.prior.ports.get(*port) != Some(*base)) {
            None => None,
            // Readers of several ports share no single set of positions.
            Some((port, _)) if bases.len() > 1 => {
                Some((view.prior.ports[port].clone(), Positions::default()))
            }
            Some((port, base)) => {
                let published = &view.prior.ports[port];
                Some((published.clone(), self.restored(published, base, &selected, &undo).await?))
            }
        };
        let patch = Patch::refresh(bases, self.unit.clone(), selected, restored)?;
        let change = patch.change.clone();
        self.write.layout = Layout::Patch(Box::new(patch));
        self.refresh = None;
        Ok(change)
    }
    /// The refreshed positions and those that the undo really changed.
    async fn restored(
        &self,
        published: &TableRoot,
        base: &TableRoot,
        selected: &Positions,
        undo: &Positions,
    ) -> Result<Positions> {
        let store = &self.store;
        let open = |root: &TableRoot| store.read(|tx, _| Table::open(tx, &root.content));
        let (old, new) = (open(published)?, open(base)?);
        let mut rows = Positions::default();
        let (mut i, mut j) = (0, 0);
        loop {
            let (refreshed, undone) = (selected.load(store, i)?, undo.load(store, j)?);
            let block = match (&refreshed, &undone) {
                (None, None) => return Ok(rows),
                (Some((a, _)), Some((b, _))) => *a.min(b),
                (Some((block, _)), None) | (None, Some((block, _))) => *block,
            };
            current(&self.state)?;
            self.write.live(store)?;
            let mut merged = Vec::new();
            if let Some((_, page)) = refreshed.filter(|(b, _)| *b == block) {
                merged.extend_from_slice(&page);
                i += 1;
            }
            if let Some((_, page)) = undone.filter(|(b, _)| *b == block) {
                // Undoing a very large table reads a bounded part of it. The
                // rest counts as changed.
                if j < COMPARED {
                    merged.extend(tl_table::tables(store).changed_rows(&old, &new, block, &page).await?);
                } else {
                    merged.extend_from_slice(&page);
                }
                merged.sort_unstable();
                j += 1;
            }
            rows.push(store, block, merged)?;
        }
    }

    async fn restore(
        &self,
        previous: &TableRoot,
        original: &TableRoot,
        undo: &Positions,
    ) -> Result<TableRoot> {
        Ok(if undo.rows == 0 || previous == original {
            previous.clone()
        } else if undo.rows == previous.rows {
            original.clone()
        } else {
            let mut t = self.store.read(|tx, _| Table::open(tx, &previous.content))?;
            if t.root != *previous {
                return Err(Error::PlanStale);
            }
            let mut index = 0;
            let base = self.store.read(|tx, _| Table::open(tx, &original.content))?;
            if base.root != *original {
                return Err(Error::PlanStale);
            }
            while let Some((block, rows)) = undo.load(&self.store, index)? {
                current(&self.state)?;
                self.write.live(&self.store)?;
                tl_table::tables(&self.store).undo_block(&mut t, &base, block, &rows).await?;
                index += 1;
            }
            self.store.write(|tx, _| {
                current(&self.state)?;
                t.save(tx, Some(previous))
            })?
        })
    }
}

async fn block_actions(
    width: u64,
    pending: &mut std::vec::IntoIter<i8>,
    decisions: &mut BoxStream<'_, Result<Vec<i8>>>,
) -> Result<(Vec<u64>, Vec<u64>)> {
    let mut replace = Vec::new();
    let mut restore = Vec::new();
    for offset in 0..width {
        while pending.len() == 0 {
            *pending = decisions.try_next().await?.ok_or(Error::PlanStale)?.into_iter();
        }
        match pending.next() {
            Some(1) => replace.push(offset),
            Some(-1) => restore.push(offset),
            Some(0) => {}
            _ => return Err(invalid("invalid selection decision")),
        }
    }
    Ok((replace, restore))
}

async fn finish_actions(
    pending: std::vec::IntoIter<i8>,
    mut decisions: BoxStream<'_, Result<Vec<i8>>>,
) -> Result<()> {
    if pending.len() != 0 {
        return Err(Error::PlanStale);
    }
    while let Some(extra) = decisions.try_next().await? {
        if !extra.is_empty() {
            return Err(Error::PlanStale);
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests/refresh.rs"]
mod tests;
