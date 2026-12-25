//! A joined node evaluates predicates on a signed, frozen projection.
//! The owner checks decision ordinals before granting replacement blocks.
use crate::{assignment::refresh::*, edits::block_reads};
use tl_stream::{EditBlock, MaskGrant, RemoteTask, SelectedInput};
use tl_table::{IssuedGrants, Table};

impl<S: ObjectStore + Clone + 'static> JobAccess<S> {
    fn predicate_page(
        &self,
        view: &StartingView,
        port: &str,
        start: u64,
    ) -> Result<Option<(MaskGrant, u64, usize)>> {
        current(&self.state)?;
        self.write.live(&self.store)?;
        let prior = view.prior.ports.get(port).ok_or(Error::PlanStale)?;
        if start >= prior.blocks {
            return Ok(None);
        }
        let root = prior.content.clone();
        let (schema, fields, projection) = view.columns(port)?;
        // A bounded window keeps capabilities and reported ordinals small
        // even when one port has vastly more children than its siblings.
        let sparse = self.store.read(|tx, _| {
            let t = Table::open(tx, &root)?;
            Ok(t.identities.is_some() || t.next_id != t.root.rows)
        })?;
        let width = (512 / schema.len().max(1)).clamp(1, if sparse { 4 } else { 32 }) as u64;
        let end = (start + width).min(prior.blocks);
        let window = tl_table::Pruning::Blocks(start..end);
        let grants =
            IssuedGrants::selected(&self.store, &[root.clone()].into(), None, Some(window), |_, i| {
                projection.contains(&i)
            })?;
        let expected = grants.reads.widths(&root)?.into_iter().sum();
        let archived = if let Some(query::Bound { allowed, sources, .. }) = self.bind_query(view, port)? {
            let roots = allowed.keys().cloned().collect();
            let grants = IssuedGrants::selected(&self.store, &roots, None, None, |root, i| {
                allowed[root].contains(&i)
            })?;
            Some((sources, grants.reads))
        } else {
            None
        };
        let mask = MaskGrant {
            port: port.to_owned(),
            archived,
            alias: view.alias.clone(),
            actions: view.actions.clone(),
            root,
            schema,
            fields,
            projection,
            grants: grants.reads,
        };
        Ok(Some((mask, end, expected)))
    }

    pub async fn selected_inputs<F: Future<Output = Result<Vec<usize>>> + Send>(
        &mut self,
        evaluate: impl Fn(RemoteTask) -> F + Copy + Send + Sync,
    ) -> Result<IssuedInputs> {
        let owner = &*self;
        let Some(view) = owner.refresh.as_ref() else { return self.remote_inputs() };
        let ports =
            view.actions.iter().filter_map(SliceAction::predicate).map(|p| p.0).collect::<tl_core::Set<_>>();
        let mut decisions = Map::new();
        for port in ports {
            let pages = stream::try_unfold(0, move |start| async move {
                let Some((page, end, expected)) = owner.predicate_page(view, port, start)? else {
                    return Ok(None);
                };
                let values = evaluate(RemoteTask::Select(Box::new(page))).await?;
                if values.len() != expected {
                    return Err(Error::PlanStale);
                }
                Ok(Some((values, end)))
            })
            .boxed();
            decisions.insert(port.to_owned(), pages);
        }
        let (selected, undo) = owner.decide(decisions).await?;
        // Whole-port undo only switches roots. A partial undo must read
        // both sets of columns on the worker, never on this owner.
        let (selection, restore) =
            if view.bundled || undo.rows == 0 || undo.rows == view.parent.rows || self.write.is_literal() {
                (self.resolve(selected, undo).await?, None)
            } else {
                let mut base = Map::new();
                for port in view.prior.ports.keys() {
                    let source = view.original.port(port)?;
                    let t = self.store.read(|tx, _| Table::open(tx, &source.content))?;
                    if t.root != *source {
                        return Err(Error::PlanStale);
                    }
                    base.insert(port.clone(), t);
                }
                let too_large = || invalid("joined undo exceeds 512 affected blocks");
                let mut rows = Map::new();
                while let Some((index, page)) = undo.load(&self.store, rows.len() as u64)? {
                    if rows.len() >= 512 {
                        return Err(too_large());
                    }
                    if rows.insert(index, page).is_some() {
                        return Err(Error::PlanStale);
                    }
                }
                // The producer sees only selected rows. The writer also
                // expects each block that contains a restored position.
                let mut all: Map<u64, Vec<u64>> = rows.iter().map(|(&i, p)| (i, p.to_vec())).collect();
                let mut ordinal = 0;
                while let Some((index, page)) = selected.load(&self.store, ordinal)? {
                    all.entry(index).or_default().extend_from_slice(&page);
                    if all.len() > 512 {
                        return Err(too_large());
                    }
                    ordinal += 1;
                }
                let mut writes = Positions::default();
                for (index, mut page) in all {
                    page.sort_unstable();
                    writes.push(&self.store, index, page)?;
                }
                let change = self.resolve(selected, Positions::default()).await?;
                let Layout::Patch(patch) = &mut self.write.layout else { return Err(Error::PlanStale) };
                patch.refresh = Some(Arc::new(writes));
                (change, Some(Restore { base, rows }))
            };
        let mut inputs = self.remote_inputs_with(restore.as_ref())?;
        inputs.inputs.selection = Some(selection);
        Ok(inputs)
    }
}

pub(crate) struct Restore {
    base: Map<String, tl_table::Table>,
    rows: Map<u64, Arc<[u64]>>,
}

/// Selected blocks and the capabilities the owner keeps for them.
#[derive(Default)]
pub(crate) struct Selection {
    pub plain: SelectedInput,
    pub roots: tl_core::Set<tl_core::Hash>,
    pub blocks: tl_core::Set<u64>,
    pub approved: tl_core::Set<tl_core::Hash>,
}

impl<S: ObjectStore> JobAccess<S> {
    pub(crate) fn patches(&self, restore: Option<&Restore>) -> Result<Option<Selection>> {
        let mut selection = match &self.write.layout {
            Layout::Patch(patch) => self.selected_patch(patch, restore)?,
            Layout::Expansion { driver: Parent::Selected(root, replacement), .. } => {
                Selection::expand(&self.store, root, replacement)?
            }
            _ => return Ok(None),
        };
        for (slot, input) in &self.slots {
            if !input.shared() && !self.descends(input) {
                selection.plain.slots.insert(slot.clone());
                selection.roots.insert(input.root.content.clone());
            }
        }
        Ok(Some(selection))
    }

    /// Whether the driver of a refresh filters this input, whose rows then
    /// differ from the selected ones.
    fn descends(&self, input: &Slot) -> bool {
        matches!(&self.write.layout, Layout::Patch(patch)
            if patch.refresh.is_some() && patch.prior.domain != input.root.domain)
            && self.unit != UnitKey::Global
            && !input.shared()
    }

    /// Reads a filtered input at the rows that run again. The patch itself
    /// also lists the restored ones.
    pub(in crate::assignment) fn filtered_input(
        &self,
        patch: &Patch,
        input: &Slot,
        selection: Option<&Selection>,
    ) -> Result<Option<tl_table::Gather>> {
        let Some(selection) = selection.filter(|_| self.descends(input)) else { return Ok(None) };
        let mut positions = Positions::default();
        let rows = selection.plain.rows.iter().filter(|rows| !rows.is_empty());
        for (&block, rows) in selection.blocks.iter().zip(rows) {
            positions.push(&self.store, block, rows.clone())?;
        }
        let selected = Some(Arc::new(positions));
        Ok(Some(tl_table::Gather::Ancestor { driver: patch.prior.clone(), selected }))
    }

    fn selected_patch(&self, patch: &Patch, restore: Option<&Restore>) -> Result<Selection> {
        if !self.feed.is_empty() || self.peer.is_some() {
            return Err(invalid("joined selection requires a durable aligned input"));
        }
        if patch.filter.is_some() {
            return crate::assignment::refresh::filtered::grant(&self.store, patch, &self.write.schema);
        }
        let mut selection = Selection::default();
        let single;
        let outputs = if let Some(spec) = &self.bundle {
            &spec.outputs
        } else {
            single = Map::from([(String::new(), self.write.schema.clone())]);
            &single
        };
        let prior = outputs
            .iter()
            .map(|(port, schema)| Ok((port, patch.open(&self.store, schema, port)?)))
            .collect::<Result<Map<_, _>>>()?;
        let mut budget = 512usize;
        while let Some((index, rows)) = patch.joined_page(&self.store, selection.plain.rows.len() as u64)? {
            let mut selected = rows.to_vec();
            if selection.plain.rows.len() >= 512 {
                return Err(Error::PlanStale);
            }
            if !patch.append {
                let undo = restore.and_then(|s| s.rows.get(&index));
                if let Some(undo) = undo {
                    selected.retain(|p| undo.binary_search(p).is_err());
                }
                for (&port, old) in &prior {
                    let mut reads = |block: &tl_table::Block| {
                        budget = budget
                            .checked_sub(block.columns.len())
                            .ok_or_else(|| invalid("joined selection exceeds signed range budget"))?;
                        for (id, field) in block.columns.iter().zip(&old.schema) {
                            if field.ty.holds_descriptors() {
                                selection.approved.insert(id.0.clone());
                            }
                        }
                        block_reads(&self.store, block)
                    };
                    let block = self.store.read(|tx, _| old.block(tx, index))?;
                    if !block.slices.is_empty() || rows.last().is_none_or(|&p| p >= block.rows) {
                        return Err(Error::PlanStale);
                    }
                    let columns = reads(&block)?;
                    let mut indices: Vec<_> = (0..block.rows).collect();
                    let mut original = Vec::new();
                    if let (Some(undo), Some(restore)) = (undo, restore) {
                        let prev = self.store.read(|tx, _| restore.base[port].block(tx, index))?;
                        if !prev.slices.is_empty() || block.rows != prev.rows {
                            return Err(Error::PlanStale);
                        }
                        original = reads(&prev)?;
                        for &row in undo.iter() {
                            indices[row as usize] = block.rows + selected.len() as u64 + row;
                        }
                    }
                    for (n, &row) in selected.iter().enumerate() {
                        indices[row as usize] = block.rows + n as u64;
                    }
                    selection.plain.merge.entry(port.clone()).or_default().push(EditBlock {
                        columns,
                        original,
                        indices,
                    });
                }
            }
            if !selected.is_empty() && !selection.blocks.insert(index) {
                return Err(Error::PlanStale);
            }
            selection.plain.rows.push(selected);
        }
        Ok(selection)
    }
}
