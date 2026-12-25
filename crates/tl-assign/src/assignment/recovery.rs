//! A private dense checkpoint has its own write fence and never seals
//! the incomplete assignment. The enclosing failed ref authorizes replay.
use crate::assignment::*;
use std::sync::OnceLock;
use tl_catalog::SavedRows;
use tl_stream::{Kept, RemoteReplay, ReplayPlan, ScopePlan};
use tl_table::Table;

mod groups;
mod scopes;
mod selected;

#[derive(Default)]
pub(super) struct Rows {
    pub(super) saved: Option<Box<SavedRows>>,
    /// The execution that an edit or refresh changes.
    base: Option<tl_core::Hash>,
    /// Keep the rows for a retry and publish nothing.
    held: bool,
    /// The result whose unchanged groups or windows stay.
    scopes: Option<Box<ScopePlan>>,
    next: OnceLock<SavedRows>,
}

impl Rows {
    pub(super) fn bind(base: Option<JobBase<'_>>) -> (Self, Option<JobBase<'_>>) {
        let (saved, base) = match base {
            Some(JobBase::Recover(saved, base)) => (Some(Box::new(saved.clone())), base.map(|base| *base)),
            base => (None, base),
        };
        let before = match &base {
            Some(JobBase::Selected(_, before) | JobBase::Refresh(before, ..)) => {
                Some(before.execution.clone())
            }
            _ => None,
        };
        let held = matches!(&base, Some(JobBase::Selected(page, _)) if page.held());
        (Self { saved, base: before, held, ..Default::default() }, base)
    }
}

impl<S> JobAccess<S> {
    pub fn retained_rows(&self) -> Option<&SavedRows> {
        // A failed re-execution must not erase what an earlier attempt kept.
        self.recovery.next.get().or(self.recovery.saved.as_deref())
    }

    pub(crate) fn resuming_rows(&self) -> bool {
        self.recovery.saved.is_some() || self.recovery.scopes.is_some()
    }

    pub fn isolated(&self) -> bool {
        self.feed.is_empty() && self.peer.is_none()
    }

    pub(crate) fn closed_iterator(&self) -> bool {
        matches!(
            self.write.layout,
            Layout::New | Layout::Expansion { driver: Parent::Closed(_), transient: false }
        ) && self.isolated()
            && self.journal.is_none()
            && self.refresh.is_none()
            && self.slots.values().all(|slot| {
                slot.projection
                    .iter()
                    .all(|&i| slot.schema.get(i).is_some_and(|field| !field.ty.holds_descriptors()))
            })
    }

    fn verify_prefix(&self, parent_offsets: &[u32], count: u64) -> Result<()> {
        let valid = match &self.write.layout {
            Layout::Expansion { driver: Parent::Closed(root), .. } => {
                parent_offsets.len() <= 4096
                    && parent_offsets.len() as u64 <= root.rows
                    && parent_offsets.is_sorted()
                    && parent_offsets.last().copied().map(u64::from) == Some(count)
            }
            Layout::New => parent_offsets.is_empty(),
            _ => false,
        };
        if !valid || count == 0 || !self.closed_iterator() {
            return Err(Error::PlanStale);
        }
        Ok(())
    }

    /// The closed input a sparse checkpoint indexes by position: an isolated
    /// aligned parent, or a live 1->1 consumer's once its producer sealed it.
    fn recovery_parent(&self) -> Option<TableRoot> {
        let parent = match &self.write.layout {
            Layout::Aligned(parent) if self.isolated() && self.plain() => parent.clone(),
            Layout::Live { parent, .. } if self.live_recovery() => parent.borrow().clone()?,
            _ => return None,
        };
        (parent.blocks <= 128 && parent.rows <= tl_pack::RETAINED_ROWS as u64).then_some(parent)
    }

    fn plain(&self) -> bool {
        self.refresh.is_none() && self.bundle.is_none() && self.journal.is_none()
    }

    pub(crate) fn recovery_size(&self) -> Option<usize> {
        if let Some(patch) = self.selected_rows() {
            return Some(patch.change.rows as usize);
        }
        let aligned = matches!(self.write.layout, Layout::Aligned(_));
        aligned.then(|| self.recovery_parent()).flatten().map(|parent| parent.rows as usize)
    }

    /// A live-fed 1->1 consumer may retain its successes. Its size is known
    /// only once the parent is sealed, so the node bounds the capture instead.
    /// Without live subscribers of its own, no reader sees a failed attempt's
    /// gaps. A retry reads the same parent rows, so a transient parent (also
    /// one an auto-drop made transient after admission) does not qualify.
    pub(crate) fn live_recovery(&self) -> bool {
        let transient = self.peer.as_ref().and_then(|p| p.parent_transient.as_ref());
        matches!(self.write.layout, Layout::Live { filtered: false, transient: false, .. })
            && transient.is_some_and(|t| !t.load(std::sync::atomic::Ordering::Acquire))
            && self.feed.is_empty()
            && self.plain()
    }

    /// The producer seals a live parent after its feed drained, as it has here.
    async fn sealed_parent(&self) -> Result<()> {
        if let Layout::Live { parent, .. } = &self.write.layout {
            parent.clone().wait_for(Option::is_some).await.map_err(|_| Error::PlanStale)?;
        }
        Ok(())
    }

    fn validate_rows(&self, missing: &[u32], count: u64) -> Result<()> {
        let selected = self.selected_rows().map(|patch| patch.change.rows);
        let len = match selected {
            Some(rows) => rows as usize,
            None => self.recovery_parent().ok_or(Error::PlanStale)?.rows as usize,
        };
        if !missing.is_sorted_by(|a, b| a < b)
            || missing.last().map_or(selected.is_none(), |&n| n as usize >= len)
            || missing.len() > len
            || count != (len - missing.len()) as u64
        {
            return Err(invalid("invalid recovery coverage"));
        }
        Ok(())
    }
}

impl<S: ObjectStore> JobAccess<S> {
    fn missing_ids(&self, missing: &[u32]) -> Result<Vec<String>> {
        if let Some(patch) = self.selected_rows() {
            return self.selected_ids(patch, missing);
        }
        let parent = &self.recovery_parent().ok_or(Error::PlanStale)?;
        self.store.read(|tx, _| {
            let input = Table::open(tx, &parent.content)?;
            if input.root != *parent {
                return Err(Error::PlanStale);
            }
            let mut positions = Vec::with_capacity(missing.len());
            let mut start = 0u32;
            for index in 0..parent.blocks {
                let ordinals = input.block(tx, index)?.row_ids(tx)?;
                let end = start.checked_add(ordinals.len() as u32).ok_or(Error::PlanStale)?;
                for &i in missing[positions.len()..].iter().take_while(|&&i| i < end) {
                    positions.push(ordinals[(i - start) as usize]);
                }
                start = end;
            }
            if positions.len() != missing.len() || u64::from(start) != parent.rows {
                return Err(Error::PlanStale);
            }
            let names = tl_table::display_ids(tx, &input, &positions)?;
            let names = names.as_any().downcast_ref::<arrow_array::StringArray>().ok_or(Error::PlanStale)?;
            Ok((0..positions.len()).map(|i| names.value(i).to_owned()).collect())
        })
    }

    fn prepare_retained(
        &self,
        coverage: tl_pack::Retained,
        count: u64,
    ) -> Result<(Destination, impl FnOnce(TableRoot) -> Result<()> + Send)> {
        if self.recovery.next.get().is_some() || count > tl_pack::RETAINED_ROWS as u64 {
            return Err(Error::PlanStale);
        }
        current(&self.state)?;
        self.write.live(&self.store)?;
        let (missing, consumed, parent_offsets) = match coverage {
            tl_pack::Retained::Sparse(rows) => (rows, None, Vec::new()),
            tl_pack::Retained::Prefix(slots, offsets) => (Vec::new(), Some(slots), offsets),
        };
        let (missing, messages): (Vec<_>, Vec<_>) = missing.into_iter().unzip();
        let ids = if consumed.is_some() {
            self.verify_prefix(&parent_offsets, count)?;
            Vec::new()
        } else {
            if missing.is_empty() && !self.recovery.held {
                return Err(invalid("a failed call reported no failed row"));
            }
            self.validate_rows(&missing, count)?;
            self.missing_ids(&missing)?
        };
        let part = self.saved_part()?;
        let destination = Destination {
            output: self.write.output.output.clone(),
            unit: UnitKey::Chunk(tl_core::digest("partial", [self.unit.key()])),
        };
        Ok((destination, move |root: TableRoot| {
            if root.rows != count {
                return Err(Error::PlanStale);
            }
            self.write.live(&self.store)?;
            self.recovery
                .next
                .set(SavedRows {
                    consumed,
                    parent_offsets,
                    missing,
                    ids,
                    messages,
                    root,
                    omitted: None,
                    part,
                })
                .map_err(|_| Error::PlanStale)
        }))
    }

    pub(super) async fn save_successes(
        &self,
        coverage: tl_pack::Retained,
        output: RecordBatch,
    ) -> Result<()> {
        self.sealed_parent().await?;
        let (destination, mark) = self.prepare_retained(coverage, output.num_rows() as u64)?;
        let writer = tl_table::tables(&self.store).dense_writer(
            &self.write.run,
            &destination,
            self.write.schema.clone(),
            output.num_rows() as u64,
        )?;
        let receipt = writer.persist(destination, stream::iter([Ok(output)])).await?;
        let root = self.store.read(|tx, _| Ok(tl_table::Table::open(tx, &receipt.artifact.0)?.root))?;
        mark(root)
    }
    fn replay(&self) -> Result<Option<Kept>> {
        if let Some(plan) = &self.recovery.scopes {
            current(&self.state)?;
            self.write.live(&self.store)?;
            return Ok(Some(Kept::Scopes(plan.as_ref().clone())));
        }
        let Some(saved) = &self.recovery.saved else { return Ok(None) };
        // A selection that came out different computes all of its rows.
        if !self.same_part(saved)? {
            return Ok(None);
        }
        current(&self.state)?;
        self.write.live(&self.store)?;
        if saved.consumed.is_some() {
            self.verify_prefix(&saved.parent_offsets, saved.root.rows)?;
            if !saved.missing.is_empty()
                || !saved.ids.is_empty()
                || !saved.messages.is_empty()
                || saved.omitted.is_some()
            {
                return Err(Error::PlanStale);
            }
        } else {
            self.validate_rows(&saved.missing, saved.root.rows)?;
        }
        self.store.read(|tx, _| {
            if tl_table::Table::open(tx, &saved.root.content)?.root != saved.root {
                return Err(Error::PlanStale);
            }
            Ok(())
        })?;
        let mut plan = ReplayPlan {
            root: saved.root.clone(),
            consumed: saved.consumed.clone(),
            parent_offsets: saved.parent_offsets.clone(),
            selected: Vec::new(),
            omitted: Vec::new(),
        };
        if saved.consumed.is_some() {
            return Ok(Some(Kept::Rows(plan)));
        }
        if saved.ids != self.missing_ids(&saved.missing)?
            || (!saved.messages.is_empty() && saved.messages.len() != saved.missing.len())
        {
            return Err(Error::PlanStale);
        }
        let mut selected = saved.missing.clone();
        let mut deferred = Vec::new();
        if let Some((omitted, first)) = &saved.omitted {
            for &i in omitted {
                let idx = saved.missing.binary_search(&i).map_err(|_| Error::PlanStale)?;
                deferred.push((i, saved.messages.get(idx).unwrap_or(first).clone()));
            }
            selected.retain(|i| omitted.binary_search(i).is_err());
            if selected.is_empty() && saved.part.is_none()
                || selected.len() + omitted.len() != saved.missing.len()
            {
                return Err(Error::PlanStale);
            }
        }
        plan.selected = selected;
        plan.omitted = deferred;
        Ok(Some(Kept::Rows(plan)))
    }

    pub(super) fn remote_recovery(&self) -> Result<Option<RemoteReplay>> {
        let Some(plan) = self.replay()? else { return Ok(None) };
        let reads = |root: &tl_core::Hash, column| match &plan {
            Kept::Rows(_) => true,
            Kept::Scopes(plan) => plan.reads(root, column),
        };
        let identities = matches!(plan, Kept::Rows(_));
        let grants = tl_table::IssuedGrants::projected(
            &self.store,
            &plan.roots(),
            None,
            None,
            None,
            identities,
            reads,
        );
        match grants {
            // Rows that are only compared can be gone by now or need too many
            // grants. The node then calls every group or window.
            Err(_) if matches!(&plan, Kept::Scopes(plan) if plan.compares()) => Ok(None),
            grants => Ok(Some(RemoteReplay { grants: grants?.reads, plan })),
        }
    }
}

impl<S: ObjectStore + Clone + 'static> JobAccess<S> {
    pub(super) async fn read_successes(&self) -> Result<Option<tl_pack::Replay>> {
        let Some(plan) = self.replay()? else { return Ok(None) };
        plan.read(Some(&self.write.schema), |scan| tl_table::tables(&self.store).scan(scan)).await.map(Some)
    }
}

impl<S: ObjectStore> JobAccess<S> {
    /// Seal a private replay artifact under a separate fence. The failed
    /// assignment keeps no successful terminal, even when every upload landed.
    pub async fn retain_remote<F: Future<Output = Result<String>> + Send>(
        &self,
        coverage: tl_pack::Retained,
        count: u64,
        blocks: impl Stream<Item = Result<ReceivedBlock>> + Send,
        mut upload: impl FnMut(tl_pack::WriteGrant) -> F + Send,
    ) -> Result<()> {
        if self.write.schema.iter().any(|f| f.ty.holds_descriptors()) {
            return Err(Error::PlanStale);
        }
        self.sealed_parent().await?;
        let (destination, mark) = self.prepare_retained(coverage, count)?;
        let dense = tl_table::tables(&self.store).dense_writer(
            &self.write.run,
            &destination,
            self.write.schema.clone(),
            count,
        )?;
        let mut writer = BlockWriter::partial(self, &destination)?;
        let mut stream = blocks.boxed();
        let mut remaining = count;
        while let Some(info) = stream.try_next().await? {
            if info.block.rows == 0 || !info.block.links.is_empty() {
                return Err(Error::PlanStale);
            }
            remaining = remaining.checked_sub(info.block.rows).ok_or(Error::PlanStale)?;
            let (pending, grant) = writer.reserve(info)?;
            writer = pending.accept(upload(grant).await?).await?;
        }
        if remaining != 0 {
            return Err(Error::PlanStale);
        }
        let (table, changed) = writer.finish_table()?;
        let (_, root, _) = self.store.write(|tx, f| {
            current(&self.state)?;
            self.write.active(tx, f)?;
            dense.write.finish(tx, f, table, changed)
        })?;
        mark(root)
    }
}
