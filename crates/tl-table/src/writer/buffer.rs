//! Assemble physical frames into immutable logical blocks for a single port.
use crate::{
    filter::{Filter, filter_ordinals},
    table::BLOCK_ROWS,
    tables::tables,
    writer::{Alignment, Layout, Table, TableRoot, WriteUnit},
};
use arrow_array::RecordBatch;
use std::sync::Arc;
pub(crate) use tl_columns::take_joined;
use tl_core::{Error, Result, invalid, runtime};
use tl_graph::{LineageId, Schema};
use tl_owner::Owner;
use tl_pack::MIB;
use tl_storage::ObjectStore;

pub(super) struct Retained {
    pub index: u64,
    pub batch: RecordBatch,
    pub ids: Vec<u8>,
    pub block: crate::table::Block,
}

/// Hold each source allocation exactly while its slices belong to the
/// current output block. Replay has a separate cap for idle allocations.
#[derive(Default)]
struct Charges {
    retained: Vec<Arc<Retained>>,
    charged: std::collections::HashSet<usize>,
}

impl Charges {
    /// Bytes a slice adds to this block. A retained source is held whole,
    /// so charge its allocation once. A fresh slice can share buffers with
    /// sibling frames; charge only its own rows so shared allocations are
    /// not counted once per slice. The producer's frame budget bounds those.
    fn charge(&mut self, slice: &RecordBatch, source: Option<&Arc<Retained>>) -> usize {
        match source {
            Some(source) if self.charged.insert(Arc::as_ptr(source) as usize) => {
                self.retained.push(source.clone());
                source.batch.get_array_memory_size().saturating_add(source.ids.capacity())
            }
            Some(_) => 0,
            None => tl_columns::visible_bytes(slice),
        }
    }
}

pub(super) struct Buffer {
    table: Table,
    filter: Option<Filter>,
    alignment: Option<Alignment>,
    page: Option<crate::positions::PositionPage>,
    previous: u64,
    page_index: u64,
    parts: Vec<RecordBatch>,
    copied: Option<crate::overlay::OverlayColumns>,
    charges: Charges,
    /// Blocks awaiting a shared upload; see `Pack`.
    open: crate::packs::Pack,
    pub(super) limit: usize,
    pub(super) bytes: usize,
    rows: usize,
    pub(super) total: u64,
}

impl Buffer {
    pub(super) fn open<S>(
        unit: &WriteUnit,
        store: &Owner<S>,
        namespace: &LineageId,
        schema: &Schema,
        port: &str,
    ) -> Result<Self> {
        let mut table = match &unit.layout {
            Layout::Patch(patch) => patch.open(store, schema, port)?,
            _ => Table::new(namespace, schema)?,
        };
        let filter = match &unit.layout {
            Layout::Filtered { parent, .. } => Some(Filter::open(store, parent, &mut table)?),
            Layout::Live { filtered: true, .. } => Some(Filter::pending()),
            _ => None,
        };
        let alignment = match &unit.layout {
            Layout::Aligned(parent) | Layout::Transient(Some(parent)) => {
                Some(Alignment::open(store, &mut table, parent, unit.is_transient())?)
            }
            // A closed parent fixes every cut, and an open one often has the
            // cuts of its own input. Align to them while streaming: a
            // temporary output has nothing left to relay at finish.
            Layout::Live { parent, cuts, filtered: false, transient } => {
                let root = parent.borrow().clone().or_else(|| cuts.clone());
                root.map(|root| Alignment::open(store, &mut table, &root, *transient)).transpose()?
            }
            _ => unit.spread_alignment(store, &mut table)?,
        };
        Ok(Self {
            table,
            filter,
            alignment,
            page: None,
            previous: 0,
            page_index: 0,
            parts: Vec::new(),
            copied: None,
            charges: Charges::default(),
            open: Default::default(),
            limit: 128 * MIB,
            bytes: 0,
            rows: 0,
            total: 0,
        })
    }

    /// Seed copy-on-write trees with the previous complete blocks.
    /// The new cursor still starts at row zero.
    pub(super) fn seed(&mut self, mut table: Table) -> Result<()> {
        if table.namespace != self.table.namespace
            || table.schema.iter().map(|f| (&f.ty, f.key)).ne(self
                .table
                .schema
                .iter()
                .map(|f| (&f.ty, f.key)))
        {
            return Err(Error::PlanStale);
        }
        std::mem::swap(&mut self.table.schema, &mut table.schema);
        self.previous = table.root.blocks;
        table.root = Default::default();
        table.next_id = 0;
        self.table = table;
        Ok(())
    }

    pub(super) async fn skip<S: ObjectStore>(&mut self, store: &Owner<S>, blocks: u64) -> Result<()> {
        self.open.flush(store, &mut self.table).await?;
        if self.rows != 0 || self.table.root.blocks + blocks > self.previous {
            return Err(Error::PlanStale);
        }
        self.total += blocks * BLOCK_ROWS as u64;
        self.table.next_id = self.total;
        self.table.root.rows = self.total;
        self.table.root.blocks += blocks;
        Ok(())
    }

    pub(super) async fn push<S: ObjectStore>(
        &mut self,
        unit: &WriteUnit,
        store: &Owner<S>,
        frame: RecordBatch,
        expected: Option<u64>,
    ) -> Result<()> {
        self.push_frame(unit, store, frame, expected, None).await
    }

    pub(in crate::writer) async fn replay<S: ObjectStore>(
        &mut self,
        unit: &WriteUnit,
        store: &Owner<S>,
        source: &Arc<Retained>,
        rows: std::ops::Range<usize>,
    ) -> Result<()> {
        let frame = source.batch.slice(rows.start, rows.len());
        self.push_frame(unit, store, frame, None, Some((source, rows.start))).await
    }

    async fn push_frame<S: ObjectStore>(
        &mut self,
        unit: &WriteUnit,
        store: &Owner<S>,
        frame: RecordBatch,
        expected: Option<u64>,
        source: Option<(&Arc<Retained>, usize)>,
    ) -> Result<()> {
        let schema = &self.table.schema;
        if (self.filter.is_some() || unit.filtered_patch())
            && (frame.num_rows() != 0 || frame.num_columns() != schema.len())
        {
            filter_ordinals(&frame, schema.len())?;
            tl_columns::validate_prefix(schema, &frame)?;
        } else if source.is_none() && !unit.is_literal() {
            tl_columns::validate_batch(schema, &frame)?;
        }
        // Store fresh values above the inline limit before they count against
        // the block budget. Retained rows already have their stored layout.
        let frame = if source.is_none() {
            tl_pack::upload_blobs(store, schema, frame, unit.is_transient()).await?
        } else {
            frame
        };
        self.total = self.total.checked_add(frame.num_rows() as u64).ok_or(Error::PlanStale)?;
        if expected.is_some_and(|n| self.total > n) {
            return Err(invalid("too many dense results"));
        }
        let mut offset = 0;
        while offset < frame.num_rows() || self.alignment.as_ref().and_then(Alignment::width) == Some(0) {
            let width = if let Layout::Patch(patch) = &unit.layout
                && let Some(pages) = &patch.refresh
            {
                if self.page.is_none() {
                    self.page = pages.load(store, self.page_index)?;
                    self.page_index += 1;
                }
                self.page.as_ref().ok_or(Error::PlanStale)?.1.len()
            } else {
                self.alignment.as_ref().and_then(Alignment::width).unwrap_or(BLOCK_ROWS)
            };
            let len = (width - self.rows).min(frame.num_rows() - offset);
            let slice =
                if len == 0 { RecordBatch::new_empty(frame.schema()) } else { frame.slice(offset, len) };
            self.bytes = self.bytes.saturating_add(self.charges.charge(&slice, source.map(|(s, _)| s)));
            if self.bytes > self.limit {
                return Err(runtime(format!(
                    "output block exceeds the {} MiB writer buffer budget",
                    self.limit / MIB
                )));
            }
            // Only a block entirely assembled from retained rows can
            // reference its sources directly. A fresh row needs persistence.
            if let Some((block, start)) = source {
                if self.rows == 0 {
                    self.copied = Some(Default::default());
                }
                if let Some(columns) = &mut self.copied {
                    block.block.copy(start + offset..start + offset + len, columns)?;
                }
            } else {
                self.copied = None;
            }
            self.parts.push(slice);
            self.rows += len;
            offset += len;
            if self.rows == width && (self.page.is_some() || !matches!(&unit.layout, Layout::Patch(_))) {
                self.flush(unit, store).await?;
                self.charges = Charges::default();
                self.bytes = 0;
                self.rows = 0;
            }
        }
        Ok(())
    }

    async fn flush<S: ObjectStore>(
        &mut self,
        unit: &WriteUnit,
        store: &Owner<S>,
    ) -> Result<crate::writer::ChangedPage> {
        if self.parts.len() > 1 {
            unit.check()?;
            if tl_pack::unify_blob_layout(store, &self.table.schema, &mut self.parts, unit.is_transient())
                .await?
            {
                self.copied = None;
            }
        }
        if let Some(columns) = self.copied.take() {
            unit.live(store)?;
            self.open.flush(store, &mut self.table).await?;
            tables(store).copy_block(&mut self.table, &take_joined(&mut self.parts)?, columns)?;
            Ok(Default::default())
        } else {
            let target = match (self.filter.as_mut(), self.alignment.as_mut()) {
                (Some(filter), _) => crate::writer::Target::Filter(filter),
                (None, Some(alignment)) => crate::writer::Target::Alignment(alignment),
                (None, None) => crate::writer::Target::Plain(&mut self.open),
            };
            unit.flush(store, &mut self.table, &mut self.parts, target, self.page.take().as_ref()).await
        }
    }

    pub(super) async fn finish<S: ObjectStore>(
        mut self,
        unit: &WriteUnit,
        store: &Owner<S>,
    ) -> Result<(Table, crate::writer::TableDelta)> {
        if self.page.is_some() {
            return Err(invalid("incomplete predicate block"));
        }
        if let Layout::Patch(patch) = &unit.layout
            && let Some(filter) = &patch.filter
        {
            let delta = filter.apply(store, unit, patch, &mut self.table, self.parts).await?;
            return Ok((self.table, delta));
        }
        // A parent block that lost every row still needs its empty block here,
        // and a writer of several ports sends no frame when there is no row.
        if self.alignment.as_ref().and_then(Alignment::width) == Some(0) {
            let empty = tl_columns::decode_literal(&self.table.schema, &[])?;
            self.push(unit, store, empty, None).await?;
        }
        let changed = self.flush(unit, store).await?;
        unit.live(store)?;
        self.open.flush(store, &mut self.table).await?;
        let aligned = self.alignment.is_some();
        if let Some(alignment) = self.alignment {
            unit.live(store)?;
            alignment.finish(store, &mut self.table, unit.is_transient()).await?;
        }
        if let Layout::Live { parent, .. } = &unit.layout {
            // The producer may close early when the optimizer needs no input.
            // Even then require a complete, grant-issued parent root.
            let mut parent = parent.clone();
            let root = parent
                .wait_for(Option::is_some)
                .await
                .map_err(|_| Error::PlanStale)?
                .clone()
                .ok_or(Error::PlanStale)?;
            unit.live(store)?;
            self.table =
                crate::writer::live::bind_live(unit, store, &root, self.table, self.filter, aligned).await?;
        }
        if self.previous > self.table.root.blocks {
            let t = &mut self.table;
            unit.check()?;
            store.write(|tx, _| t.trim_blocks(tx, t.root.blocks..self.previous))?;
        }
        Ok((self.table, crate::writer::TableDelta::Projected(changed)))
    }
}

impl Buffer {
    /// A buffer that cuts blocks exactly at `root`'s blocks, including
    /// empty and partial ones.
    pub(super) fn aligned<S>(
        unit: &WriteUnit,
        store: &Owner<S>,
        written: &Table,
        root: &TableRoot,
    ) -> Result<Self> {
        let mut table = Table::new(&written.namespace, &written.schema)?;
        let alignment = Alignment::open(store, &mut table, root, unit.is_transient())?;
        Ok(Self {
            table,
            filter: None,
            alignment: Some(alignment),
            page: None,
            previous: 0,
            page_index: 0,
            parts: Vec::new(),
            copied: None,
            charges: Charges::default(),
            open: Default::default(),
            limit: 128 * MIB,
            bytes: 0,
            rows: 0,
            total: 0,
        })
    }

    /// Flush the open block and require every aligned block to be written.
    pub(super) async fn close<S: ObjectStore>(mut self, unit: &WriteUnit, store: &Owner<S>) -> Result<Table> {
        self.flush(unit, store).await?;
        let alignment = self.alignment.take().ok_or(Error::PlanStale)?;
        unit.live(store)?;
        alignment.finish(store, &mut self.table, unit.is_transient()).await?;
        Ok(self.table)
    }
}

#[cfg(test)]
#[test]
fn shared_allocations_are_charged_once_per_block() {
    use arrow_array::{ArrayRef, Int64Array};
    let column: ArrayRef = Arc::new(Int64Array::from_iter_values(0..100_000));
    let batch = RecordBatch::try_from_iter([("v", column)]).unwrap();
    let whole = batch.get_array_memory_size();
    let source = |index| {
        Arc::new(Retained { index, batch: batch.clone(), ids: vec![0; 16], block: Default::default() })
    };
    let (a, b) = (source(0), source(1));
    let mut charges = Charges::default();
    // Interleaved single-row replay from two retained sources charges
    // each held allocation once, not once per slice.
    let mut total = 0;
    for row in 0..1000 {
        let held = if row % 2 == 0 { &a } else { &b };
        total += charges.charge(&batch.slice(row, 1), Some(held));
    }
    assert_eq!(total, 2 * (whole + 16));
    assert_eq!(charges.retained.len(), 2);
    // Fresh slices of one shared frame charge only their own rows.
    let fresh: usize = (0..1000).map(|row| charges.charge(&batch.slice(row * 100, 100), None)).sum();
    assert_eq!(fresh, 1000 * 100 * 8);
    assert!(fresh < whole);
}
