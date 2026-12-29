//! Persist the output of a stage beside the stage itself. Batches wait in bounded RAM, then on local disk, and
//! only when both are full does the computation wait for the store.
use std::path::PathBuf;

use arrow_array::RecordBatch;
use bytes::Bytes;
use tl_columns::count_batch;
use tl_core::{Error, Result, invalid, runtime};
use tl_mesh::{Credit, Overflow, PartitionSpool, PayloadRef, SpoolConfig, SpoolCursor, SpoolFrame};
use tl_objects::Tally;
use tl_types::{Extent, RawHash};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;

use super::budget::Share;
use super::pack::{Limits, Packed, PortWriter, Shelf};
use crate::metrics::MetricCollector;

/// A chunk that is stored beside the output, and who wants to know where.
struct Extra {
    data: Bytes,
    hash: RawHash,
    place: oneshot::Sender<Extent>,
}

/// Puts small chunks into the packs of the output, so that they cost no request of their own.
#[derive(Clone)]
pub(super) struct Extras(mpsc::Sender<Extra>);

impl Extras {
    /// The place becomes known once the chunk is in a pack, and is valid once `Tee::finish` returned. It never
    /// does if the output failed, whose error `Tee` reports.
    pub async fn push(&self, data: Bytes, hash: RawHash) -> oneshot::Receiver<Extent> {
        let (place, known) = oneshot::channel();
        let _stopped = self.0.send(Extra { data, hash, place }).await;
        known
    }
}

pub(super) struct Tee {
    spool: PartitionSpool,
    /// Payloads sent to each port.
    sent: Vec<u64>,
    /// Overflow that was counted already.
    spilled: u64,
    extras: Extras,
    metrics: MetricCollector,
    writers: JoinSet<Result<(usize, Packed)>>,
}

pub(super) struct TeeConfig {
    pub shelf: Shelf,
    pub ports: usize,
    /// RAM for rows that wait, and what may overflow to `dir`.
    pub share: Share,
    pub dir: PathBuf,
    pub limits: Limits,
    pub metrics: MetricCollector,
}

impl Tee {
    pub fn open(config: TeeConfig) -> Result<Self> {
        let TeeConfig { shelf, ports, share: Share { ram, disk }, dir, limits, metrics } = config;
        let spool = PartitionSpool::new(SpoolConfig {
            partitions: ports as u32,
            consumers: 1,
            ram: Credit { frames: u64::from(u32::MAX), bytes: ram.max(1) },
            overflow: Overflow::Local { dir, max_bytes: disk },
        })?;
        // Blocks and packs on their way to the store have left the queue, so keep them in proportion to it.
        let share = usize::try_from(ram).unwrap_or(usize::MAX) / ports.max(1);
        let most = |bytes: usize, limit: usize| (share / bytes.max(1)).clamp(1, limit.max(1));
        let limits = Limits {
            encoders: most(2 * limits.block_bytes, limits.encoders),
            uploads: most(limits.pack_bytes, limits.uploads),
            ..limits
        };
        let (mut writers, mut extras) = (JoinSet::new(), None);
        for port in 0..ports {
            let cursor = spool.cursor(port as u32, 0, 0)?;
            let writer = PortWriter::new(shelf.clone(), limits, metrics.clone());
            let spool = spool.clone();
            // Any port can take them, and there is always a first one.
            let (sender, others) = mpsc::channel(1);
            extras.get_or_insert(Extras(sender));
            writers.spawn(Tally::carry(async move {
                let written = write(cursor, writer, others).await;
                // The stage may wait for space that nobody will free any more.
                written.inspect_err(|error| spool.fail(error.clone())).map(|packed| (port, packed))
            }));
        }
        let extras = extras.ok_or_else(|| invalid("a stage without outputs stores nothing"))?;
        Ok(Self { spool, sent: vec![0; ports], spilled: 0, extras, metrics, writers })
    }

    pub fn extras(&self) -> Extras {
        self.extras.clone()
    }

    pub async fn push(&mut self, port: usize, batch: RecordBatch) -> Result<()> {
        self.send(port, batch, false).await
    }

    async fn send(&mut self, port: usize, batch: RecordBatch, last: bool) -> Result<()> {
        let seq = self.sent[port];
        self.sent[port] += 1;
        self.spool.push(port as u32, SpoolFrame { seq, payload: PayloadRef::Batch(batch), last }).await?;
        // Only a push moves rows to disk.
        let spilled = self.spool.spilled();
        self.metrics.record_tee_spill(spilled - self.spilled);
        self.spilled = spilled;
        Ok(())
    }

    /// Wait until everything is in the store. Returns the packs of each port.
    pub async fn finish(mut self) -> Result<Vec<Packed>> {
        for port in 0..self.sent.len() {
            self.send(port, count_batch(0)?, true).await?;
        }
        let mut ports: Vec<_> = self.sent.iter().map(|_| Packed::default()).collect();
        while let Some(done) = self.writers.join_next().await {
            let (port, packed) = done.map_err(runtime)??;
            ports[port] = packed;
        }
        Ok(ports)
    }
}

async fn write(
    mut cursor: SpoolCursor,
    mut writer: PortWriter,
    mut extras: mpsc::Receiver<Extra>,
) -> Result<Packed> {
    loop {
        let frame = tokio::select! {
            // First, because everything that was sent before the last frame has to be stored too.
            biased;
            Some(Extra { data, hash, place }) = extras.recv() => {
                let _unasked = place.send(writer.place(data, hash).await?);
                continue;
            }
            frame = cursor.next() => frame?.ok_or(Error::PlanStale)?,
        };
        let SpoolFrame { seq, payload, last } = frame;
        let PayloadRef::Batch(batch) = payload else { return Err(invalid("expected rows in the spool")) };
        if last {
            return writer.finish().await;
        }
        writer.push(batch).await?;
        // Now the rows are in a block, whose size the writer bounds.
        cursor.ack(seq + 1)?;
    }
}

#[cfg(test)]
#[path = "tee_tests.rs"]
mod tests;
