//! A trusted joined node streams bounded dense blocks. The owner picks
//! the physical key and validates the installed generation before accepting it.
use crate::assignment::*;
use tl_columns::index_block_keys;
use tl_owner::Reservation;
use tl_pack::WriteGrant;
use tl_run::ArtifactId;
use tl_table::{Alignment, Block, ChangedPage, Filter, Patch, Table, TableDelta};
/// A column chunk at the next offset of a block object.
type Entry = (ArtifactId, u64, blake3::Hash);
pub(crate) mod received;
mod upload;
pub(crate) use received::ReceivedBlock;

pub struct BlockWriter<'a, S> {
    job: &'a JobAccess<S>,
    remote: Option<&'a deferred::Buffer>,
    table: Table,
    aligned: Option<Alignment>,
    filter: Option<Filter>,
    suffix: Option<refresh::filtered::Check>,
    /// The blocks to replace or append. Rows kept for a retry have none.
    patch: Option<&'a Patch>,
    patch_page: u64,
    changed: ChangedPage,
    /// Blocks whose bytes share the next block's upload, with their lengths.
    staged: Vec<(ReceivedBlock, u64)>,
}

pub struct PendingBlock<'a, S> {
    writer: BlockWriter<'a, S>,
    pending: Reservation,
    info: ReceivedBlock,
    len: u64,
}

impl<S: ObjectStore> JobAccess<S> {
    pub fn has_actor(&self) -> bool {
        self.journal.is_some()
    }

    pub async fn accept_actor<F: Future<Output = Result<String>> + Send>(
        &self,
        receipt: tl_stream::ActorReceipt,
        upload: impl FnOnce(tl_pack::WriteGrant) -> F + Send,
    ) -> Result<()> {
        current(&self.state)?;
        self.write.live(&self.store)?;
        self.journal
            .as_ref()
            .ok_or(Error::PlanStale)?
            .accept(&self.store, receipt, upload, |tx, f| {
                current(&self.state)?;
                self.write.active(tx, f).map(|_| ())
            })
            .await
    }

    pub fn blocks(&self) -> Result<BlockWriter<'_, S>> {
        let unit = &self.write;
        if unit.schema.len() > 2048 || self.bundle.is_some() || self.refresh.is_some() {
            return Err(invalid("invalid remote dense output"));
        }
        let writer = self.open_block(Table::new(&unit.output.output.node, &unit.schema)?, "")?;
        self.begin()?;
        Ok(writer)
    }

    pub(super) fn open_block(&self, mut table: Table, port: &str) -> Result<BlockWriter<'_, S>> {
        let unit = &self.write;
        let mut filter = None;
        let mut suffix = None;
        let aligned = match &unit.layout {
            Layout::Spread(..) => unit.spread_alignment(&self.store, &mut table)?,
            Layout::New | Layout::Literal { .. } | Layout::Transient(None) | Layout::Expansion { .. } => None,
            Layout::Aligned(parent) | Layout::Transient(Some(parent)) => {
                Some(Alignment::open(&self.store, &mut table, parent, unit.is_transient())?)
            }
            Layout::Live { filtered, transient, .. } if self.peer.as_ref().is_some_and(|p| p.live_pipe()) => {
                filter = filtered.then(Filter::pending);
                let cuts = unit.layout.cuts();
                cuts.map(|root| Alignment::open(&self.store, &mut table, root, *transient)).transpose()?
            }
            Layout::Live { parent, filtered, transient, .. } => {
                let root = parent.borrow();
                let parent = root.as_ref().ok_or(Error::PlanStale)?;
                if *filtered {
                    filter = Some(Filter::open(&self.store, parent, &mut table)?);
                    None
                } else {
                    Some(Alignment::open(&self.store, &mut table, parent, *transient)?)
                }
            }
            Layout::Patch(patch) => {
                table = patch.open(&self.store, &table.schema, port)?;
                if patch.filter.is_some() {
                    suffix = Some(refresh::filtered::Check::begin(&self.store, patch, &mut table)?);
                }
                None
            }
            Layout::Filtered { parent, .. } => {
                filter = Some(Filter::open(&self.store, parent, &mut table)?);
                None
            }
            _ => return Err(invalid("invalid remote layout")),
        };
        unit.live(&self.store)?;
        Ok(BlockWriter {
            job: self,
            remote: self.outbox.ports.get(port),
            table,
            aligned,
            filter,
            suffix,
            patch: if let Layout::Patch(patch) = &unit.layout { Some(patch) } else { None },
            patch_page: 0,
            changed: ChangedPage::default(),
            staged: Vec::new(),
        })
    }
}

impl<'a, S: ObjectStore> BlockWriter<'a, S> {
    pub(super) fn partial(job: &'a JobAccess<S>, destination: &Destination) -> Result<Self> {
        let key = tl_db::encode(&(&destination.output, &destination.unit))?;
        let namespace = tl_graph::LineageId(tl_core::digest("dense-result", [key]));
        let table = Table::new(&namespace, &job.write.schema)?;
        Ok(Self {
            job,
            remote: None,
            table,
            aligned: None,
            filter: None,
            suffix: None,
            patch: None,
            patch_page: 0,
            changed: ChangedPage::default(),
            staged: Vec::new(),
        })
    }

    // A deleted block still occupies a logical slot, but no payload
    // grant or worker batch exists for a zero-row tombstone.
    fn empty_blocks(&mut self) -> Result<()> {
        let Some(cursor) = &mut self.aligned else { return Ok(()) };
        let store = &self.job.store;
        while cursor.width() == Some(0) {
            let index = self.table.root.blocks;
            let mut block = cursor.take(store, index)?;
            block.columns = vec![ArtifactId::default(); self.table.schema.len()];
            block.slices.clear();
            store.write(|tx, f| {
                current(&self.job.state)?;
                self.job.write.active(tx, f)?;
                self.table.set_block(tx, index, &block)
            })?;
            self.table.root.blocks += 1;
        }
        Ok(())
    }

    fn check(&mut self, info: &ReceivedBlock) -> Result<u64> {
        self.empty_blocks()?;
        let job = self.job;
        let len = info.validate(&self.table.schema, self.filter.is_some() || self.suffix.is_some())?;
        if self.aligned.is_none()
            && (self.patch.is_none() || self.suffix.is_some())
            && !self.table.root.rows.is_multiple_of(TableRoot::BLOCK_ROWS as u64)
        {
            return Err(invalid("unexpected short block"));
        }
        current(&job.state)?;
        job.write.live(&job.store)?;
        Ok(len)
    }

    pub fn temporary(&self) -> bool {
        self.job.write.is_transient()
    }

    pub fn drop_auto(&mut self, samples: [tl_run::CostSample; 2], blobs_uploaded: bool) -> Result<()> {
        let pricing = self
            .job
            .write
            .auto_pricing
            .as_ref()
            .ok_or_else(|| invalid("auto-drop requires owner authorization"))?;
        if self.temporary() || self.table.root.blocks != 0 || !self.staged.is_empty() || blobs_uploaded {
            return Err(invalid("auto-drop must occur before any block or blob upload"));
        }
        if pricing.should_store(&samples[0]) || pricing.should_store(&samples[1]) {
            return Err(invalid("auto-drop pilot samples do not justify dropping"));
        }
        self.job.write.mark_transient();
        Ok(())
    }

    pub fn retain(mut self, info: ReceivedBlock) -> Result<Self> {
        if !self.temporary() {
            return Err(invalid("durable block requires a reservation"));
        }
        self.check(&info)?;
        self.record(info, None)
    }

    pub(super) fn finish_table(mut self) -> Result<(Table, TableDelta)> {
        self.empty_blocks()?;
        if let Some(suffix) = self.suffix {
            return Ok((self.table, suffix.finish()?));
        }
        let Self { job, table, aligned, patch, patch_page, changed, .. } = self;
        if let Some(patch) = patch
            && patch.joined_page(&job.store, patch_page)?.is_some()
        {
            return Err(invalid("incomplete selected blocks"));
        }
        if aligned.is_some_and(|a| a.width().is_some())
            || matches!(&job.write.layout, Layout::Literal { root, .. } if root.rows != table.root.rows)
        {
            return Err(invalid("incomplete remote output"));
        }
        Ok((table, TableDelta::Projected(changed)))
    }

    pub async fn finish(self) -> Result<PortReceipt> {
        self.finish_with_trace(None).await
    }

    pub async fn finish_with_trace(mut self, deltas: Option<Vec<u8>>) -> Result<PortReceipt> {
        let job = self.job;
        if !self.staged.is_empty() {
            return Err(invalid("a shared block upload never completed"));
        }
        if job.bundle.is_some() {
            return Err(invalid("all ports must close together"));
        }
        if let Layout::Live { parent, .. } = &job.write.layout
            && job.peer.as_ref().is_some_and(|p| p.live_pipe())
        {
            let mut parent = parent.clone();
            let root = parent
                .wait_for(Option::is_some)
                .await
                .map_err(|_| Error::PlanStale)?
                .clone()
                .ok_or(Error::PlanStale)?;
            job.write.live(&job.store)?;
            self.empty_blocks()?;
            let filter = self.filter.take();
            let aligned = self.aligned.is_some();
            self.table =
                tl_table::bind_live(&job.write, &job.store, &root, self.table, filter, aligned).await?;
        }
        let (table, changed) = self.finish_table()?;
        let table = Box::pin(job.write.bind_spread(&job.store, table)).await?;
        let (receipt, root, changes, trace) = job.store.write(|tx, f| {
            current(&job.state)?;
            let (receipt, root, changes) = job.write.finish(tx, f, table, changed)?;
            let trace = job.accept_trace(tx, root.rows, deltas.as_deref())?;
            Ok((receipt, root, changes, trace))
        })?;
        let receipt = job.seal_dense(receipt, root, changes, trace).await?;
        job.outbox.seal()?;
        Ok(receipt)
    }
}

impl<S: ObjectStore> BlockWriter<'_, S> {
    /// Records one block. With a reservation, first attaches the whole
    /// uploaded object: `entries` are every column chunk at running offsets,
    /// so blocks recorded after this one reference attached artifacts.
    fn record(
        self,
        mut info: ReceivedBlock,
        reservation: Option<(Reservation, tl_storage::ObjectMeta, Vec<Entry>)>,
    ) -> Result<Self> {
        let mut writer = self;
        let job = writer.job;
        if let Some(pages) = writer.remote {
            pages.lock().map_err(|_| Error::PlanStale)?.push(&info)?;
        }
        let table = &mut writer.table;
        let replacement = if let Some(patch) = writer.patch
            && writer.suffix.is_none()
        {
            let (index, positions) =
                patch.joined_page(&job.store, writer.patch_page)?.ok_or(Error::PlanStale)?;
            writer.patch_page += 1;
            if patch.append {
                if index != table.root.blocks || info.block.rows != positions.len() as u64 {
                    return Err(Error::PlanStale);
                }
                None
            } else {
                writer.changed = info.replaced(table, &positions)?;
                Some(index)
            }
        } else {
            None
        };
        let index = replacement.unwrap_or(table.root.blocks);
        let mut block = if replacement.is_some() {
            job.store.read(|tx, _| table.block(tx, index))?
        } else if let Some(cursor) = &mut writer.aligned {
            cursor.take(&job.store, index)?
        } else if writer.filter.is_some() || writer.suffix.is_some() {
            Block { rows: info.block.rows, ..Block::default() }
        } else {
            let start = table.next_id;
            table.next_id = start.checked_add(info.block.rows).ok_or(Error::PlanStale)?;
            Block { start, rows: info.block.rows, ..Block::default() }
        };
        if block.rows != info.block.rows {
            return Err(invalid("unaligned result"));
        }
        job.store.write(|tx, f| {
            current(&job.state)?;
            job.write.active(tx, f)?;
            if let Some(filter) = &mut writer.filter {
                let live = filter
                    .select(tx, &arrow_array::Int64Array::from(std::mem::take(&mut info.block.positions)))?;
                block.set_ids(tx, &live)?;
            }
            if let Some(suffix) = &mut writer.suffix {
                block.set_ids(tx, &suffix.accept(index, std::mem::take(&mut info.block.positions))?)?;
            }
            if replacement.is_some() {
                info.check_keys(tx, table, index, None)?;
            } else {
                let mut keys = Map::new();
                index_block_keys(&mut keys, index, std::mem::take(&mut info.block.keys))?;
                table.keys.insert_unique(tx, keys)?;
                table.root.rows = table.root.rows.checked_add(info.block.rows).ok_or(Error::PlanStale)?;
                table.root.blocks += 1;
            }
            if let Some((pending, meta, entries)) = reservation {
                let entries = entries.iter().map(|(id, n, checksum)| (id, *n, *checksum)).collect::<Vec<_>>();
                pending.attach(tx, f, meta, &entries, false)?;
            }
            if !job.write.is_transient() {
                info.attach_links(tx)?;
            }
            block.bounds = info.block.bounds;
            block.columns = info.block.columns.into_iter().map(|(id, ..)| id).collect();
            block.slices.clear();
            for i in info.block.inline {
                let count = table.inline_rows.entry(i).or_default();
                *count = count
                    .checked_add(info.block.rows)
                    .filter(|n| *n <= table.root.rows)
                    .ok_or(Error::PlanStale)?;
            }
            table.set_block(tx, index, &block)
        })?;
        Ok(writer)
    }
}
