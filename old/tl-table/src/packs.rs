use crate::{
    table::{BLOCK_ROWS, Block, Table},
    tables::{Tables, tables},
};
use arrow_array::RecordBatch;
use tl_catalog::TableRoot;
use tl_columns::{index_block_keys, primary_keys, visible_bytes};
use tl_core::{Map, Result, invalid};
use tl_owner::Owner;
use tl_pack::MIB;
use tl_run::ArtifactId;
use tl_storage::ObjectStore;
const PACK_BLOCKS: usize = 64;

/// Blocks cut but not yet uploaded. A logical block bounds invalidation; a physical
/// pack amortizes storage requests (docs/storage.md), so one object holds up to
/// `PACK_BLOCKS` blocks or 64 MiB.
#[derive(Default)]
pub(crate) struct Pack {
    transient: bool,
    blocks: Vec<Block>,
    parts: Vec<RecordBatch>,
    bytes: usize,
}

impl Pack {
    async fn push<S: ObjectStore>(
        &mut self,
        store: &Owner<S>,
        t: &mut Table,
        mut block: Block,
        part: RecordBatch,
    ) -> Result<()> {
        let size = visible_bytes(&part);
        if size > 64 * MIB {
            return Err(invalid("use external blobs for oversized blocks"));
        }
        if self.bytes + size > 64 * MIB || self.blocks.len() == PACK_BLOCKS {
            self.flush(store, t).await?;
        }
        self.bytes += size;
        block.columns.clear();
        block.slices.clear();
        self.parts.push(part);
        self.blocks.push(block);
        Ok(())
    }

    /// Uploads the open blocks and appends them to `t`. A writer must call this before
    /// any other write to `t`, which would otherwise take the open blocks' indexes.
    pub(crate) async fn flush<S: ObjectStore>(&mut self, store: &Owner<S>, t: &mut Table) -> Result<()> {
        self.bytes = 0;
        tables(store).flush_blocks(t, &mut self.blocks, &mut self.parts, None, self.transient).await
    }
}

// The worker can cut frames anywhere. Reconstruct the driver's immutable
// logical blocks, including empty tombstones, without buffering a table.
pub struct Alignment {
    parent: Table,
    pub(super) next: Option<Block>,
    pack: Pack,
}

impl Alignment {
    pub fn open<S>(store: &Owner<S>, result: &mut Table, root: &TableRoot, transient: bool) -> Result<Self> {
        let (parent, next) = store.read(|tx, _| {
            let parent = Table::open(tx, &root.content)?;
            if parent.root != *root {
                return Err(invalid("unaligned result"));
            }
            let next = (root.blocks != 0).then(|| parent.block(tx, 0)).transpose()?;
            Ok((parent, next))
        })?;
        result.identities = parent.identities.clone();
        result.namespace = parent.namespace.clone();
        result.next_id = parent.next_id;
        Ok(Self { parent, next, pack: Pack { transient, ..Default::default() } })
    }

    pub fn width(&self) -> Option<usize> {
        self.next.as_ref().map(|b| b.rows as usize)
    }

    pub fn take<S>(&mut self, store: &Owner<S>, index: u64) -> Result<Block> {
        let block = self.next.take().ok_or_else(|| invalid("extra aligned block"))?;
        if index + 1 < self.parent.root.blocks {
            self.next = Some(store.read(|tx, _| self.parent.block(tx, index + 1))?);
        }
        Ok(block)
    }

    pub(crate) async fn push<S: ObjectStore>(
        &mut self,
        store: &Owner<S>,
        t: &mut Table,
        part: RecordBatch,
        transient: bool,
    ) -> Result<()> {
        self.pack.transient = transient;
        let block = self.take(store, t.root.blocks + self.pack.blocks.len() as u64)?;
        if block.rows != part.num_rows() as u64 {
            return Err(invalid("unaligned result"));
        }
        t.count_inline(part.columns(), block.rows, false)?;
        self.pack.push(store, t, block, part).await
    }

    pub(crate) async fn finish<S: ObjectStore>(
        mut self,
        store: &Owner<S>,
        t: &mut Table,
        transient: bool,
    ) -> Result<()> {
        self.pack.transient = transient;
        if self.next.is_some() {
            return Err(invalid("incomplete aligned result"));
        }
        self.pack.flush(store, t).await
    }
}

impl<S: ObjectStore> Tables<'_, S> {
    pub(super) async fn align_blocks(
        self,
        result: &mut Table,
        parent: &TableRoot,
        batch: &RecordBatch,
    ) -> Result<()> {
        if parent.rows != batch.num_rows() as u64 {
            return Err(invalid("unaligned result"));
        }
        let mut aligned = Alignment::open(self.owner, result, parent, false)?;
        let mut offset = 0;
        while let Some(width) = aligned.width() {
            aligned.push(self.owner, result, batch.slice(offset, width), false).await?;
            offset += width;
        }
        aligned.finish(self.owner, result, false).await
    }
    pub async fn append_blocks(self, table: &mut Table, batch: &RecordBatch) -> Result<()> {
        tl_columns::validate_batch(&table.schema, batch)?;
        self.pack(table, batch, false).await
    }
    pub(super) async fn pack(self, t: &mut Table, batch: &RecordBatch, transient: bool) -> Result<()> {
        let mut pack = Pack::default();
        self.pack_open(&mut pack, t, batch, transient).await?;
        pack.flush(self.owner, t).await
    }

    /// Cuts `batch` into blocks after the open ones in `pack`, uploading only full packs.
    /// Row IDs advance immediately, so later frames continue where this one ended.
    pub(super) async fn pack_open(
        self,
        pack: &mut Pack,
        t: &mut Table,
        batch: &RecordBatch,
        transient: bool,
    ) -> Result<()> {
        let end = t
            .next_id
            .checked_add(batch.num_rows() as u64)
            .ok_or_else(|| invalid("row ID space exhausted"))?;
        if pack.transient != transient {
            pack.flush(self.owner, t).await?;
            pack.transient = transient;
        }
        for offset in (0..batch.num_rows()).step_by(BLOCK_ROWS) {
            let rows = BLOCK_ROWS.min(batch.num_rows() - offset);
            let block = Block { start: t.next_id + offset as u64, rows: rows as u64, ..Block::default() };
            pack.push(self.owner, t, block, batch.slice(offset, rows)).await?;
        }
        t.count_inline(batch.columns(), batch.num_rows() as u64, false)?;
        t.next_id = end;
        Ok(())
    }

    pub(super) async fn pack_filter(
        self,
        t: &mut Table,
        mut batch: RecordBatch,
        filter: &mut crate::filter::Filter,
        transient: bool,
    ) -> Result<()> {
        let width = t.schema.len();
        // Each frame was checked before concatenation. Read the bound ordinal directly.
        let positions = batch
            .column(width)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .ok_or(tl_core::Error::PlanStale)?;
        let live = self.owner.read(|tx, _| filter.select(tx, positions))?;
        batch.remove_column(width);
        self.pack_survivors(t, batch, &live, transient).await
    }

    pub(super) async fn pack_survivors(
        self,
        t: &mut Table,
        batch: RecordBatch,
        live: &[u64],
        transient: bool,
    ) -> Result<()> {
        if visible_bytes(&batch) > 64 * MIB {
            return Err(invalid("use external blobs for oversized blocks"));
        }
        t.count_inline(batch.columns(), batch.num_rows() as u64, false)?;
        let block = Block { rows: batch.num_rows() as u64, ..Block::default() };
        self.flush_blocks(t, &mut vec![block], &mut vec![batch], Some(live), transient).await
    }
    async fn flush_blocks(
        self,
        t: &mut Table,
        blocks: &mut Vec<Block>,
        parts: &mut Vec<RecordBatch>,
        live: Option<&[u64]>,
        transient: bool,
    ) -> Result<()> {
        if blocks.is_empty() {
            return Ok(());
        }
        // Place all ranges of a projected column next to each other.
        let mut cols = Vec::new();
        for column in 0..t.schema.len() {
            for part in parts.iter().filter(|part| part.num_rows() > 0) {
                cols.push(part.column(column).clone());
            }
        }
        // The metadata path is identical. A temporary edge retains its
        // projected fingerprints without an object location or a payload.
        let mut ids = if transient {
            cols.iter().map(tl_columns::column_id).collect::<Result<Vec<_>>>()?
        } else {
            self.persist_columns(&cols).await?
        }
        .into_iter();
        for _ in 0..t.schema.len() {
            for b in blocks.iter_mut() {
                b.columns.push(if b.rows > 0 { ids.next().unwrap() } else { ArtifactId::default() });
            }
        }
        let mut keys = Map::new();
        for (i, part) in parts.iter().enumerate() {
            blocks[i].bounds = crate::table::ColumnBounds::collect(part, blocks[i].columns.iter());
            let index = t.root.blocks + i as u64;
            index_block_keys(&mut keys, index, primary_keys(&t.schema, part)?)?;
        }
        self.owner.write(|tx, _| {
            if let Some(rows) = live {
                blocks[0].set_ids(tx, rows)?;
            }
            t.keys.insert_unique(tx, keys)?;
            t.replace_blocks(tx, t.root.blocks, blocks)
        })?;
        t.root.rows += blocks.iter().map(|b| b.rows).sum::<u64>();
        t.root.blocks += blocks.len() as u64;
        blocks.clear();
        parts.clear();
        Ok(())
    }
}
