//! Lazy scans: manifest entries first, then windows of chunks read and decoded ahead of the consumer.
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, StructArray, cast::AsArray};
use arrow_select::concat::concat;
use bytes::Bytes;
use futures_core::Stream;
use futures_util::future::try_join_all;
use futures_util::{StreamExt, TryStreamExt, stream};
use tl_columns::{common_layout, count_batch, decode_column, describe_blobs, project_batch, take_rows};
use tl_core::{Error, Result, invalid, runtime};
use tl_graph::PersistMode;
use tl_storage::{SlabTier, Storage};
use tl_types::{OverlaySlice, TableRoot};

use crate::blocks::BLOCK_ROWS;
use crate::filter::Predicate;
use crate::manifest::entry::{ColBlock, Header, RowBlock, block_key, block_number, decode};
use crate::manifest::visible::{live, positions};
use crate::manifest::{Index, Manifest, Scans};
use crate::store::{TableStore, spawned};
use crate::{BatchStream, ScanRequest};

/// Encoded bytes fetched together.
const WINDOW_BYTES: u64 = 16 << 20;
const WINDOW_BLOCKS: usize = 64;
const WINDOWS_AHEAD: usize = 4;

/// Manifest entries of one block for the scanned columns.
#[derive(Clone, Debug)]
pub(crate) struct Unit {
    pub block: u64,
    pub row: RowBlock,
    pub columns: Vec<ColBlock>,
    /// Visible rows to return, counted among the visible rows of the block.
    pub keep: Range<u64>,
}

impl Unit {
    /// Slices with values for the scanned columns.
    fn patches(&self) -> impl Iterator<Item = &OverlaySlice> {
        self.row.overlays.iter().filter(|slice| slice.replacement.is_some() && self.shows(slice))
    }

    fn shows(&self, slice: &OverlaySlice) -> bool {
        self.columns.iter().any(|entry| slice.columns.contains(&entry.tag))
    }

    /// Encoded bytes to read.
    fn bytes(&self) -> u64 {
        let patches = self.patches().filter_map(|slice| Some(slice.replacement.as_ref()?.len));
        self.columns.iter().map(|entry| entry.len).chain(patches).sum()
    }
}

/// Cache admission for each step of the `persist` ladder.
pub(crate) fn slab_tier(persist: PersistMode) -> SlabTier {
    match persist {
        PersistMode::Ephemeral => SlabTier::Bypass,
        PersistMode::Auto | PersistMode::Stored => SlabTier::Demand,
        PersistMode::Disk => SlabTier::Pin,
    }
}

/// The row index and the scanned column indexes, read in lockstep.
struct Walk {
    scans: Scans,
    /// Visible rows before the next block.
    position: u64,
    range: Range<u64>,
}

impl Walk {
    async fn next(&mut self) -> Result<Option<Unit>> {
        while self.position < self.range.end {
            let mut columns = self.scans.next().await?.into_iter();
            let Some((key, value)) = columns.next().flatten() else {
                return if columns.all(|entry| entry.is_none()) { Ok(None) } else { Err(torn()) };
            };
            let row: RowBlock = decode(&value)?;
            let column = |entry: Option<(Bytes, Bytes)>| match entry {
                Some((at, value)) if at == key => decode(&value),
                _ => Err(torn()),
            };
            let columns = columns.map(column).collect::<Result<_>>()?;
            let (start, count) = (self.position, live(&row.visibility, row.rows));
            self.position += count;
            let keep = self.range.start.max(start) - start..self.range.end.min(self.position) - start;
            if keep.start < keep.end {
                return Ok(Some(Unit { block: block_number(&key)?, row, columns, keep }));
            }
        }
        Ok(None)
    }
}

fn torn() -> tl_core::Error {
    runtime("the row and column indexes of a table disagree")
}

impl TableStore {
    /// `scan` with cache admission by the persistence of the table.
    pub async fn scan_persisted(&self, req: ScanRequest, persist: PersistMode) -> Result<BatchStream> {
        let columns = req.projection.unwrap_or_else(|| (0..req.schema.len()).collect());
        if let Some(i) = columns.iter().find(|&&i| i >= req.schema.len()) {
            return Err(invalid(format!("projected column {i} is not in the schema")));
        }
        let schema = Arc::new(req.schema);
        // The hint only saves reads. The caller filters rows, so one we cannot use changes nothing.
        let hint = req.filter_hint.and_then(|sql| Predicate::parse(&sql, &schema).ok());
        let picks = columns.clone();
        let wanted = move |unit: &Unit| {
            let Some(hint) = &hint else { return true };
            let stats = |column| picks.iter().position(|&i| i == column).map(|i| &unit.columns[i].stats);
            hint.may_match(&stats)
        };
        let tier = slab_tier(persist);
        let units = self.units(&req.table, &columns, req.row_range.unwrap_or(0..u64::MAX), tier).await?;
        let units = units.try_filter(move |unit| std::future::ready(wanted(unit)));
        let store = self.clone();
        let columns = Arc::new(columns);
        let batches = grouped(units, WINDOW_BYTES, WINDOW_BLOCKS).map(move |window| {
            let (store, schema, columns) = (store.clone(), schema.clone(), columns.clone());
            spawned(async move {
                let arrays = store.load(window?, tier).await?;
                let batch = |(rows, arrays): (u64, Vec<ArrayRef>)| {
                    if columns.is_empty() {
                        return count_batch(rows as usize);
                    }
                    project_batch(&schema, &columns, arrays)
                };
                Ok(arrays.into_iter().map(batch).collect::<Vec<_>>())
            })
        });
        let batches = batches.buffered(WINDOWS_AHEAD).map_ok(stream::iter).try_flatten();
        Ok(Box::pin(batches))
    }

    /// Manifest entries of the blocks that hold visible rows of `range`.
    pub(crate) async fn units(
        &self,
        table: &TableRoot,
        columns: &[usize],
        range: Range<u64>,
        tier: SlabTier,
    ) -> Result<impl Stream<Item = Result<Unit>> + Send + 'static> {
        let manifest = Manifest::open(table)?;
        let unwritten = table.inline_manifest.is_none() && table.row_tree_root.is_none();
        if let Some(i) = columns.iter().find(|&&i| !unwritten && !manifest.contains(Index::Column(i))) {
            return Err(invalid(format!("column {i} is not in the table")));
        }
        let walk = if range.start < range.end.min(table.rows) {
            let (start, position) = self.first_block(&manifest, table.rows, range.start).await?;
            let indexes = [Index::Rows].into_iter().chain(columns.iter().map(|&i| Index::Column(i)));
            let scans = manifest.scans(self, indexes, block_key(start)..Vec::new(), tier);
            Some(Walk { scans, position, range })
        } else {
            None
        };
        Ok(stream::try_unfold(walk, |walk| async move {
            let Some(mut walk) = walk else { return Ok(None) };
            Ok(walk.next().await?.map(|unit| (unit, Some(walk))))
        }))
    }

    /// A block at or before the visible row `row`, and the number of visible rows before that block.
    async fn first_block(&self, manifest: &Manifest, rows: u64, row: u64) -> Result<(u64, u64)> {
        let block = row / BLOCK_ROWS as u64;
        if block == 0 {
            return Ok((0, 0));
        }
        let lookups = [(Index::Rows, Vec::new()), (Index::Rows, block_key(block))];
        let [Some(header), Some(first)] = &manifest.get_all(self, &lookups).await?[..] else {
            return Ok((0, 0));
        };
        // If nothing was ever deleted, row IDs are positions. No block holds more than 65,536 rows, which
        // puts the wanted row at this block or later.
        if decode::<Header>(header)?.next_row_id != rows {
            return Ok((0, 0));
        }
        Ok((block, decode::<RowBlock>(first)?.start_row_id))
    }

    /// Read units with one request per object, then decode them on all cores. Returns the row count and
    /// the visible rows of every column.
    pub(crate) async fn load(&self, units: Vec<Unit>, tier: SlabTier) -> Result<Vec<(u64, Vec<ArrayRef>)>> {
        let mut extents = Vec::new();
        for unit in &units {
            for column in &unit.columns {
                extents.push(column.extent(&self.origins)?);
            }
            extents.extend(unit.patches().filter_map(|slice| Some(self.place(slice.replacement.as_ref()?))));
        }
        let mut data = self.storage.read_with_tier(&extents, tier).await?.into_iter();
        let decoded = units.into_iter().map(|unit| {
            let chunks: Vec<_> = data.by_ref().take(unit.columns.len()).collect();
            let patches: Vec<_> = data.by_ref().take(unit.patches().count()).collect();
            spawned(async move { assemble(unit, chunks, patches).await })
        });
        try_join_all(decoded.collect::<Vec<_>>()).await
    }
}

/// Group units until a group holds this many encoded bytes or blocks.
pub(crate) fn grouped(
    units: impl Stream<Item = Result<Unit>> + Send + 'static,
    max_bytes: u64,
    max_blocks: usize,
) -> impl Stream<Item = Result<Vec<Unit>>> + Send + 'static {
    stream::try_unfold(Box::pin(units.fuse()), move |mut units| async move {
        let (mut group, mut bytes) = (Vec::new(), 0);
        while bytes < max_bytes && group.len() < max_blocks {
            let Some(unit) = units.try_next().await? else { break };
            bytes += unit.bytes();
            group.push(unit);
        }
        Ok((!group.is_empty()).then_some((group, units)))
    })
}

async fn assemble(unit: Unit, chunks: Vec<Bytes>, patches: Vec<Bytes>) -> Result<(u64, Vec<ArrayRef>)> {
    let columns = try_join_all(chunks.into_iter().map(decode_column)).await?;
    let patches = try_join_all(patches.into_iter().map(decode_column)).await?;
    let mut patches = patches.into_iter();
    // Overlays of other columns were not read and do not matter here.
    let mut slices = Vec::new();
    for slice in unit.row.overlays.iter().filter(|s| s.replacement.is_none() || unit.shows(s)) {
        let patch = slice.replacement.as_ref().map(|_| patches.next().ok_or_else(torn)).transpose()?;
        slices.push((slice, patch));
    }
    let rows = unit.row.rows;
    let live = positions(&unit.row.visibility, rows)?;
    let keep = unit.keep.start as usize..unit.keep.end as usize;
    let mut out = Vec::with_capacity(columns.len());
    for (entry, base) in unit.columns.iter().zip(columns) {
        if base.len() as u64 != rows {
            return Err(runtime("a column chunk has the wrong number of rows"));
        }
        let whole = patched(entry, base, &slices)?;
        out.push(match &live {
            Some(live) => take_rows(&whole, live.get(keep.clone()).ok_or_else(torn)?)?,
            None => whole.slice(keep.start, keep.len()),
        });
    }
    Ok((keep.len() as u64, out))
}

/// Column name of a chunk inside overlay replacements.
pub(crate) fn tag_name(tag: u64) -> String {
    format!("{tag:016x}")
}

/// Lay overlay slices over a chunk in order. A slice without a replacement shows the base again.
fn patched(
    entry: &ColBlock,
    base: ArrayRef,
    slices: &[(&OverlaySlice, Option<ArrayRef>)],
) -> Result<ArrayRef> {
    let name = tag_name(entry.tag);
    let mut layers: Vec<(&OverlaySlice, Option<ArrayRef>)> = Vec::new();
    for (slice, patch) in slices {
        let Some(patch) = patch else {
            layers.push((slice, None));
            continue;
        };
        if slice.columns.contains(&entry.tag) {
            let values = patch.as_struct_opt().and_then(|patch| patch.column_by_name(&name));
            let values = values.ok_or_else(|| runtime("an overlay chunk lacks a column of its slice"))?;
            layers.push((slice, Some(values.clone())));
        }
    }
    let values = || layers.iter().filter_map(|(_, values)| values.as_ref());
    if values().next().is_none() {
        return Ok(base);
    }
    let layout = values().fold(base.data_type().clone(), |a, b| common_layout(&a, b.data_type()));
    let base = aligned(&base, &layout)?;
    for values in layers.iter_mut().filter_map(|(_, values)| values.as_mut()) {
        *values = aligned(values, &layout)?;
    }
    // The layer that owns each row, where 0 is the base.
    let mut owner = vec![0; base.len()];
    let mut starts = HashMap::new();
    for (i, (slice, values)) in layers.iter().enumerate() {
        let (start, end) = (slice.start_row as usize, (slice.start_row + slice.len) as usize);
        let rows = owner.get_mut(start..end).ok_or_else(|| runtime("an overlay is longer than its block"))?;
        rows.fill(if values.is_some() { i + 1 } else { 0 });
        starts.insert(i + 1, start);
    }
    let mut pieces = Vec::new();
    let mut at = 0;
    for run in owner.chunk_by(|a, b| a == b) {
        let piece = match layers.get(run[0].wrapping_sub(1)) {
            Some((_, Some(values))) => {
                let start = at - starts[&run[0]];
                if start + run.len() > values.len() {
                    return Err(runtime("an overlay chunk has too few rows"));
                }
                values.slice(start, run.len())
            }
            _ => base.slice(at, run.len()),
        };
        pieces.push(piece);
        at += run.len();
    }
    let pieces: Vec<&dyn Array> = pieces.iter().map(|piece| &**piece).collect();
    concat(&pieces).map_err(|e| Error::Schema(e.to_string()))
}

/// The same values in another layout, such as a timestamp that names its zone.
fn aligned(array: &ArrayRef, layout: &arrow_schema::DataType) -> Result<ArrayRef> {
    if array.data_type() == layout {
        return Ok(array.clone());
    }
    let inline = |_, _: &[u8]| Err(Error::Schema("an overlay mixes inline and stored blobs".into()));
    describe_blobs(array, layout, &mut { inline })
}

/// The struct stored for an overlay slice.
pub(crate) fn patch(columns: Vec<(u64, ArrayRef)>) -> Result<ArrayRef> {
    let fields = columns.into_iter().map(|(tag, array)| {
        (Arc::new(arrow_schema::Field::new(tag_name(tag), array.data_type().clone(), true)), array)
    });
    let fields: Vec<_> = fields.collect();
    if fields.is_empty() {
        return Err(invalid("an overlay needs at least one column"));
    }
    Ok(Arc::new(StructArray::from(fields)))
}
