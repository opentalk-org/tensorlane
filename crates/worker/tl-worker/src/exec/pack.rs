//! Encode the output of one port into blocks and packs while the stage still computes.
use std::collections::VecDeque;
use std::sync::Arc;

use arrow_array::RecordBatch;
use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::stream::FuturesOrdered;
use tl_columns::{project_batch, take_joined, visible_bytes};
use tl_core::{Map, Result, invalid, runtime};
use tl_graph::{PortId, Schema};
use tl_mesh::{Mesh, PeerMesh};
use tl_objects::Tally;
use tl_storage::{KernelStorage, PackWriter, Storage};
use tl_tables::{Chunk, encode_chunk};
use tl_types::{BlockMeta, Extent, PackId, PackReceipt, RawHash};
use tokio::task::JoinSet;

use crate::background::Background;
use crate::metrics::MetricCollector;

/// Sizes of what is written. The defaults are those of `tl-tables`, so that a table can adopt the chunks.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    pub block_rows: usize,
    pub block_bytes: usize,
    pub pack_bytes: usize,
    pub pack_chunks: usize,
    /// Blocks that are encoded at the same time.
    pub encoders: usize,
    /// Packs of one port that are uploaded at the same time.
    pub uploads: usize,
}

impl Default for Limits {
    fn default() -> Self {
        let encoders = std::thread::available_parallelism().map_or(4, std::num::NonZero::get).min(16);
        Self {
            block_rows: 65_536,
            block_bytes: 16 << 20,
            pack_bytes: 64 << 20,
            pack_chunks: 4096,
            encoders,
            uploads: 4,
        }
    }
}

/// Collects rows until they fill a block. Where a block ends only depends on the rows.
#[derive(Default)]
struct Blocks {
    parts: Vec<RecordBatch>,
    rows: usize,
    bytes: usize,
}

impl Blocks {
    fn push(&mut self, batch: RecordBatch, limits: &Limits, full: &mut VecDeque<RecordBatch>) -> Result<()> {
        let mut queue = vec![batch];
        while let Some(batch) = queue.pop() {
            let (rows, bytes) = (batch.num_rows(), visible_bytes(&batch));
            if rows == 0 {
                continue;
            }
            if bytes > limits.block_bytes && rows > 1 {
                queue.push(batch.slice(rows / 2, rows - rows / 2));
                queue.push(batch.slice(0, rows / 2));
                continue;
            }
            if self.rows > 0 && self.bytes + bytes > limits.block_bytes {
                full.push_back(self.take()?);
            }
            let room = rows.min(limits.block_rows - self.rows);
            let part = batch.slice(0, room);
            self.rows += room;
            self.bytes += if room == rows { bytes } else { visible_bytes(&part) };
            self.parts.push(part);
            if self.rows == limits.block_rows {
                full.push_back(self.take()?);
            }
            if room < rows {
                queue.push(batch.slice(room, rows - room));
            }
        }
        Ok(())
    }

    fn take(&mut self) -> Result<RecordBatch> {
        (self.rows, self.bytes) = (0, 0);
        take_joined(&mut self.parts)
    }
}

/// A block that has no place yet.
struct Encoded {
    rows: u64,
    columns: Vec<Chunk>,
}

async fn encode(block: RecordBatch) -> Result<Encoded> {
    let mut columns = Vec::with_capacity(block.num_columns());
    for column in block.columns() {
        columns.push(encode_chunk(column.clone()).await?);
    }
    Ok(Encoded { rows: block.num_rows() as u64, columns })
}

/// Where the output of one port is.
#[derive(Debug, Default)]
pub(super) struct Packed {
    pub first_pack: Option<PackId>,
    pub extents: Vec<Extent>,
    pub blocks: Vec<BlockMeta>,
}

/// The store and scope of new packs, and who has to hear of them.
#[derive(Clone)]
pub(super) struct Shelf {
    pub storage: KernelStorage,
    pub mesh: Option<Arc<PeerMesh>>,
    pub scope: String,
}

pub(super) struct PortWriter {
    shelf: Shelf,
    limits: Limits,
    metrics: MetricCollector,
    blocks: Blocks,
    encoding: FuturesOrdered<futures_util::future::BoxFuture<'static, Result<Encoded>>>,
    pack: Option<Box<dyn PackWriter>>,
    pack_bytes: usize,
    pack_chunks: usize,
    uploads: JoinSet<Result<()>>,
    packed: Packed,
}

impl PortWriter {
    pub fn new(shelf: Shelf, limits: Limits, metrics: MetricCollector) -> Self {
        Self {
            shelf,
            limits,
            metrics,
            blocks: Blocks::default(),
            encoding: FuturesOrdered::new(),
            pack: None,
            pack_bytes: 0,
            pack_chunks: 0,
            uploads: JoinSet::new(),
            packed: Packed::default(),
        }
    }

    pub async fn push(&mut self, batch: RecordBatch) -> Result<()> {
        let mut full = VecDeque::new();
        self.blocks.push(batch, &self.limits, &mut full)?;
        for block in full {
            self.start(block).await?;
        }
        Ok(())
    }

    async fn start(&mut self, block: RecordBatch) -> Result<()> {
        while self.encoding.len() >= self.limits.encoders {
            self.place_next().await?;
        }
        let mut task = Background::spawn(encode(block));
        self.encoding.push_back(Box::pin(async move { task.join().await? }));
        Ok(())
    }

    /// Put the oldest encoded block into the open pack.
    async fn place_next(&mut self) -> Result<()> {
        let Some(block) = self.encoding.next().await.transpose()? else { return Ok(()) };
        let mut columns = Vec::with_capacity(block.columns.len());
        for Chunk { data, hash, meta } in block.columns {
            let extent = self.place(data, hash).await?;
            self.packed.extents.push(extent);
            columns.push(meta);
        }
        self.packed.blocks.push(BlockMeta { rows: block.rows, columns });
        Ok(())
    }

    /// Put a chunk that is not part of the output into the same packs. It is durable once `finish` returns.
    pub async fn place(&mut self, data: Bytes, hash: RawHash) -> Result<Extent> {
        let full = self.pack_bytes + data.len() > self.limits.pack_bytes && self.pack_chunks > 0;
        if full || self.pack_chunks >= self.limits.pack_chunks {
            self.upload().await?;
        }
        let pack = self.pack.get_or_insert_with(|| self.shelf.storage.pack(&self.shelf.scope));
        self.packed.first_pack.get_or_insert(pack.pack_id());
        self.pack_bytes += data.len();
        self.pack_chunks += 1;
        self.metrics.record_bytes_out(data.len() as u64);
        pack.push(data, hash)
    }

    async fn upload(&mut self) -> Result<()> {
        while self.uploads.len() >= self.limits.uploads {
            self.uploaded().await?;
        }
        (self.pack_bytes, self.pack_chunks) = (0, 0);
        if let Some(pack) = self.pack.take() {
            let (id, mesh, scope) = (pack.pack_id(), self.shelf.mesh.clone(), self.shelf.scope.clone());
            let metrics = self.metrics.clone();
            self.uploads.spawn(Tally::carry(async move {
                metrics.transfer(pack.finish()).await?;
                // Peers can read it from this node from now on.
                match mesh {
                    Some(mesh) => mesh.advertise_pack_in(&scope, id).await,
                    None => Ok(()),
                }
            }));
        }
        Ok(())
    }

    async fn uploaded(&mut self) -> Result<()> {
        self.uploads.join_next().await.map_or(Ok(()), |done| done.map_err(runtime)?)
    }

    /// Returns only after every pack is in the store.
    pub async fn finish(mut self) -> Result<Packed> {
        if self.blocks.rows > 0 {
            let block = self.blocks.take()?;
            self.start(block).await?;
        }
        while !self.encoding.is_empty() {
            self.place_next().await?;
        }
        self.upload().await?;
        while !self.uploads.is_empty() {
            self.uploaded().await?;
        }
        Ok(self.packed)
    }
}

/// Read the output of a unit back, by port. For results that fit in RAM: a consumer of a large one passes the
/// extents to `InputSource::Extents`.
pub async fn read_receipt(
    storage: &dyn Storage,
    receipt: &PackReceipt,
    outputs: &Map<PortId, Schema>,
) -> Result<Map<PortId, Vec<RecordBatch>>> {
    let mut ports = Map::new();
    for (port, schema) in outputs {
        let (extents, mut left) = match receipt.union_routes.get(port) {
            Some(output) => (&output.extents, output.rows),
            None if outputs.len() == 1 => (&receipt.extents, receipt.rows),
            None => return Err(invalid(format!("a receipt says nothing about the output {port}"))),
        };
        let mut chunks = storage.read(extents).await?.into_iter();
        let mut pages = Vec::new();
        while left > 0 {
            let mut arrays = Vec::with_capacity(schema.len());
            for _ in schema {
                let data = chunks.next().ok_or_else(|| invalid("a receipt lists too few chunks"))?;
                arrays.push(tl_columns::decode_column(data).await?);
            }
            let page = project_batch(schema, &(0..schema.len()).collect::<Vec<_>>(), arrays)?;
            left = left
                .checked_sub(page.num_rows() as u64)
                .filter(|_| page.num_rows() > 0)
                .ok_or_else(|| invalid("a receipt counts other rows than its chunks hold"))?;
            pages.push(page);
        }
        if chunks.next().is_some() {
            return Err(invalid("a receipt lists more chunks than rows"));
        }
        ports.insert(port.clone(), pages);
    }
    Ok(ports)
}

#[cfg(test)]
mod tests {
    use arrow_array::{ArrayRef, Int64Array};

    use super::*;

    #[test]
    fn blocks_do_not_depend_on_the_batches() {
        let limits = Limits { block_rows: 10, block_bytes: 1 << 20, ..Limits::default() };
        let column: ArrayRef = Arc::new(Int64Array::from_iter_values(0..37));
        let all = RecordBatch::try_from_iter([("x", column)]).unwrap();
        let cut = |size: usize| {
            let (mut blocks, mut full) = (Blocks::default(), VecDeque::new());
            for start in (0..37).step_by(size) {
                blocks.push(all.slice(start, size.min(37 - start)), &limits, &mut full).unwrap();
            }
            full.push_back(blocks.take().unwrap());
            full.into_iter().collect::<Vec<_>>()
        };
        let whole = cut(37);
        assert_eq!(whole.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(), [10, 10, 10, 7]);
        assert_eq!(cut(1), whole);
        assert_eq!(cut(4), whole);
    }

    #[test]
    fn wide_rows_make_smaller_blocks() {
        let limits = Limits { block_rows: 100, block_bytes: 64, ..Limits::default() };
        let column: ArrayRef = Arc::new(Int64Array::from_iter_values(0..20));
        let (mut blocks, mut full) = (Blocks::default(), VecDeque::new());
        blocks.push(RecordBatch::try_from_iter([("x", column)]).unwrap(), &limits, &mut full).unwrap();
        assert!(full.iter().all(|block| visible_bytes(block) <= 64));
        let rest = blocks.rows;
        assert_eq!(full.iter().map(RecordBatch::num_rows).sum::<usize>() + rest, 20);
    }
}
