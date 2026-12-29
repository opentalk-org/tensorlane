//! Cut batches into blocks, encode them column by column and pack the chunks.
use std::num::NonZero;

use arrow_array::{ArrayRef, RecordBatch};
use bytes::Bytes;
use futures_util::TryStreamExt;
use futures_util::stream::FuturesOrdered;
use tl_columns::{column_id, encode_column, take_joined, visible_bytes};
use tl_core::{Result, raw_hash, runtime};
use tl_objects::Tally;
use tl_storage::{PackWriter, Storage};
use tl_types::{ColumnMeta, Extent, PackId, RawHash};
use tokio::task::JoinSet;

use crate::filter::stats::column_stats;
use crate::manifest::entry::ColBlock;
use crate::store::{TableStore, spawned};

pub(crate) const BLOCK_ROWS: usize = 65_536;
const BLOCK_BYTES: usize = 16 << 20;
const PACK_BYTES: usize = 64 << 20;
const PACK_CHUNKS: usize = 4096;
const UPLOADS: usize = 4;

/// Cut and join `batches` into blocks of up to 65,536 rows and 16 MiB. A larger row is a block of its own.
pub(crate) fn split(batches: Vec<RecordBatch>) -> Result<Vec<RecordBatch>> {
    let (mut blocks, mut parts, mut rows, mut bytes) = (Vec::new(), Vec::new(), 0, 0);
    let mut queue: Vec<_> = batches.into_iter().rev().collect();
    while let Some(batch) = queue.pop() {
        if batch.num_rows() == 0 {
            continue;
        }
        let (len, size) = (batch.num_rows(), visible_bytes(&batch));
        let at = if len > BLOCK_ROWS - rows {
            BLOCK_ROWS - rows
        } else if size > BLOCK_BYTES && len > 1 {
            len.div_ceil(2)
        } else {
            len
        };
        if rows > 0 && (at == 0 || at == len && bytes + size > BLOCK_BYTES) {
            blocks.push(take_joined(&mut parts)?);
            parts.clear();
            (rows, bytes) = (0, 0);
            queue.push(batch);
        } else if at < len {
            queue.push(batch.slice(at, len - at));
            queue.push(batch.slice(0, at));
        } else {
            (rows, bytes) = (rows + len, bytes + size);
            parts.push(batch);
        }
    }
    if !parts.is_empty() {
        blocks.push(take_joined(&mut parts)?);
    }
    Ok(blocks)
}

/// One encoded `(block, column)` that has no place yet.
#[derive(Clone, Debug)]
pub struct Chunk {
    pub data: Bytes,
    pub hash: RawHash,
    pub meta: ColumnMeta,
}

/// The manifest entry of a chunk that is stored at `extent`.
pub(crate) fn placed(scope: &str, pack_id: PackId, extent: &Extent, meta: &ColumnMeta) -> ColBlock {
    ColBlock {
        origin_idx: 0,
        pack_id,
        scope_id: scope.to_owned(),
        offset: extent.offset,
        len: extent.len,
        blake3: extent.hash,
        col_id: meta.col_id,
        // Pack IDs are unique and offsets are unique within a pack.
        tag: (pack_id as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15).wrapping_add(extent.offset),
        stats: meta.stats.clone(),
    }
}

/// Encode one column of a block, and describe it for the table that will list it.
pub async fn encode_chunk(array: ArrayRef) -> Result<Chunk> {
    let (stats, id) = (column_stats(&array), column_id(&array)?);
    let col_id = *blake3::Hash::from_hex(id.0).map_err(runtime)?.as_bytes();
    let data = encode_column(array).await?;
    let hash = raw_hash(&data);
    Ok(Chunk { data, hash, meta: ColumnMeta { col_id, stats } })
}

pub(crate) fn threads() -> usize {
    std::thread::available_parallelism().map_or(4, NonZero::get)
}

/// Uploads under way. Where their chunks lie is known already, so indexes can be written meanwhile, but
/// nothing may be published before `finish`.
#[derive(Default)]
pub(crate) struct Uploads(JoinSet<Result<()>>);

impl Uploads {
    fn start(&mut self, packs: Vec<Box<dyn PackWriter>>) {
        for pack in packs {
            self.0.spawn(Tally::carry(async move { pack.finish().await.map(drop) }));
        }
    }

    /// Wait until at most `limit` uploads are left.
    async fn drain(&mut self, limit: usize) -> Result<()> {
        while self.0.len() > limit {
            if let Some(done) = self.0.join_next().await {
                done.map_err(runtime)??;
            }
        }
        Ok(())
    }

    pub async fn finish(mut self) -> Result<()> {
        self.drain(0).await
    }
}

/// Encode every column of `blocks` on all cores and upload packs meanwhile. Each group of blocks lies
/// column by column in its pack, so that a projection reads few ranges.
pub(crate) async fn write_blocks(
    store: &TableStore,
    scope: &str,
    blocks: Vec<RecordBatch>,
    uploads: &mut Uploads,
) -> Result<Vec<Vec<ColBlock>>> {
    let width = blocks.first().map_or(0, RecordBatch::num_columns);
    let count = blocks.len();
    let columns = blocks.into_iter().enumerate().flat_map(|(block, batch)| {
        let columns = batch.columns().to_vec().into_iter().enumerate();
        columns.map(move |(column, array)| ((column, block), array))
    });
    let mut columns = columns.collect::<Vec<_>>().into_iter();
    let mut encoding = FuturesOrdered::new();
    let mut placed = Vec::with_capacity(width * count);
    let (mut group, mut bytes) = (Vec::new(), 0);
    loop {
        while encoding.len() < threads()
            && let Some((at, array)) = columns.next()
        {
            encoding.push_back(spawned(async move { Ok((at, encode_chunk(array).await?)) }));
        }
        let chunk = encoding.try_next().await?;
        let ended = chunk.is_none();
        if let Some((at, chunk)) = chunk {
            bytes += chunk.data.len();
            group.push((at, chunk));
        }
        let whole = group.len() % width.max(1) == 0;
        let full = bytes >= PACK_BYTES / 2 || group.len() + width > PACK_CHUNKS;
        if !group.is_empty() && (ended || whole && full) {
            group.sort_by_key(|(at, _)| *at);
            uploads.drain(UPLOADS - 1).await?;
            placed.extend(pack_chunks(store, scope, std::mem::take(&mut group), uploads)?);
            bytes = 0;
        }
        if ended {
            break;
        }
    }
    placed.sort_by_key(|((column, block), _)| (*block, *column));
    let mut placed = placed.into_iter().map(|(_, chunk)| chunk);
    Ok((0..count).map(|_| placed.by_ref().take(width).collect()).collect())
}

/// Start to store labeled chunks in the given order, in one pack if they fit.
pub(crate) fn pack_chunks<T>(
    store: &TableStore,
    scope: &str,
    chunks: Vec<(T, Chunk)>,
    uploads: &mut Uploads,
) -> Result<Vec<(T, ColBlock)>> {
    let bodies = chunks.iter().map(|(_, chunk)| (chunk.data.clone(), chunk.hash)).collect();
    let (places, packs) = plan(store, scope, bodies)?;
    uploads.start(packs);
    let place = |((label, chunk), (pack_id, extent)): ((T, Chunk), (PackId, Extent))| {
        (label, placed(scope, pack_id, &extent, &chunk.meta))
    };
    Ok(chunks.into_iter().zip(places).map(place).collect())
}

/// Store byte strings in as few packs as their limits allow.
pub(crate) async fn pack_bytes(
    store: &TableStore,
    scope: &str,
    bodies: Vec<(Bytes, RawHash)>,
) -> Result<Vec<(PackId, Extent)>> {
    let mut uploads = Uploads::default();
    let places = start_bytes(store, scope, bodies, &mut uploads).await?;
    uploads.finish().await?;
    Ok(places)
}

/// `pack_bytes` that leaves the last packs to `uploads`.
pub(crate) async fn start_bytes(
    store: &TableStore,
    scope: &str,
    bodies: Vec<(Bytes, RawHash)>,
    uploads: &mut Uploads,
) -> Result<Vec<(PackId, Extent)>> {
    let (places, packs) = plan(store, scope, bodies)?;
    for pack in packs {
        uploads.drain(UPLOADS - 1).await?;
        uploads.start(vec![pack]);
    }
    Ok(places)
}

type Plan = (Vec<(PackId, Extent)>, Vec<Box<dyn PackWriter>>);

/// Distribute byte strings over packs that are ready to be uploaded.
fn plan(store: &TableStore, scope: &str, bodies: Vec<(Bytes, RawHash)>) -> Result<Plan> {
    let (mut places, mut packs) = (Vec::with_capacity(bodies.len()), Vec::new());
    let (mut chunks, mut bytes) = (0, 0);
    for (data, hash) in bodies {
        if packs.is_empty() || chunks == PACK_CHUNKS || bytes + data.len() > PACK_BYTES {
            packs.push(store.storage.pack(scope));
            (chunks, bytes) = (0, 0);
        }
        (chunks, bytes) = (chunks + 1, bytes + data.len());
        if let Some(pack) = packs.last_mut() {
            places.push((pack.pack_id(), pack.push(data, hash)?));
        }
    }
    Ok((places, packs))
}

/// Check names and types. A table without columns has batches without columns.
pub(crate) fn check_schema(schema: &[tl_graph::Field], batch: &RecordBatch) -> Result<()> {
    if schema.is_empty() && batch.num_columns() == 0 {
        return Ok(());
    }
    tl_columns::validate_batch(&schema.to_vec(), batch)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{BinaryArray, Int64Array};

    use super::*;

    fn batch(array: ArrayRef) -> RecordBatch {
        RecordBatch::try_from_iter([("a", array)]).unwrap()
    }

    #[test]
    fn blocks_fill_up_and_keep_order() {
        let ints = |range: std::ops::Range<i64>| batch(Arc::new(Int64Array::from_iter_values(range)));
        let blocks = split(vec![ints(0..10), ints(10..10), ints(10..150_000)]).unwrap();
        assert_eq!(blocks.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(), [65_536, 65_536, 18_928]);
        let whole = arrow_select::concat::concat_batches(&blocks[0].schema(), &blocks).unwrap();
        assert_eq!(whole, ints(0..150_000));
        assert!(split(vec![ints(0..0)]).unwrap().is_empty());
    }

    #[test]
    fn wide_rows_make_short_blocks() {
        let wide = batch(Arc::new(BinaryArray::from_iter_values((0..5).map(|_| vec![7_u8; 9 << 20]))));
        let blocks = split(vec![wide]).unwrap();
        assert_eq!(blocks.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(), [1; 5]);
    }
}
