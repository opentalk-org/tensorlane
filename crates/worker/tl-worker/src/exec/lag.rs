//! Pages of arguments that a call has not asked for yet. All calls of a stage share one spool, and with it the
//! limits of the stage. It overflows to local disk, whose space is free again once the pages have been read.
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::RecordBatch;
use futures_util::future::BoxFuture;
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_exec::Lag;
use tl_mesh::{Credit, Overflow, PartitionSpool, PayloadRef, SpoolConfig, SpoolCursor, SpoolFrame};

use super::budget::Share;

pub(super) struct LagSpace {
    spool: PartitionSpool,
    /// Partitions without pages.
    free: Mutex<Vec<Queue>>,
}

/// A partition of the spool, for the pages of one slot.
struct Queue {
    partition: u32,
    cursor: SpoolCursor,
    sent: u64,
    waiting: u64,
}

impl LagSpace {
    pub fn new(dir: PathBuf, share: Share) -> Result<Arc<Self>> {
        let spool = PartitionSpool::new(SpoolConfig {
            partitions: 1,
            consumers: 1,
            ram: Credit { frames: u64::from(u32::MAX), bytes: share.ram.max(1) },
            overflow: Overflow::Local { dir, max_bytes: share.disk },
        })?;
        Ok(Arc::new(Self { spool, free: Mutex::default() }))
    }

    fn open(&self) -> Result<Queue> {
        let known = self.free.lock().unwrap_or_else(PoisonError::into_inner).pop();
        known.map_or_else(
            || {
                let partition = self.spool.grow()?;
                let cursor = self.spool.cursor(partition, 0, 0)?;
                Ok(Queue { partition, cursor, sent: 0, waiting: 0 })
            },
            Ok,
        )
    }

    /// Keep an empty partition for the next slot, because slots come and go with every group.
    fn close(&self, mut queue: Queue) -> Result<()> {
        if queue.waiting > 0 {
            queue.cursor.ack(queue.sent)?;
            queue.cursor = self.spool.cursor(queue.partition, 0, queue.sent)?;
            queue.waiting = 0;
        }
        self.free.lock().unwrap_or_else(PoisonError::into_inner).push(queue);
        Ok(())
    }
}

/// The slots of one call or group.
pub(super) struct SpoolLag {
    space: Arc<LagSpace>,
    queues: Map<usize, Queue>,
}

impl SpoolLag {
    pub fn new(space: Arc<LagSpace>) -> Self {
        Self { space, queues: Map::new() }
    }

    fn close(&mut self, slot: usize) {
        if let Some(queue) = self.queues.remove(&slot)
            && let Err(error) = self.space.close(queue)
        {
            // Only a broken spool refuses, and then the next page gets this error.
            self.space.spool.fail(error);
        }
    }
}

impl Lag for SpoolLag {
    fn push(&mut self, slot: usize, page: RecordBatch) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            if !self.queues.contains_key(&slot) {
                self.queues.insert(slot, self.space.open()?);
            }
            let queue = self.queues.get_mut(&slot).ok_or(Error::PlanStale)?;
            let frame = SpoolFrame { seq: queue.sent, payload: PayloadRef::Batch(page), last: false };
            // The reader is the task that pushes, so waiting for it would never end.
            if !self.space.spool.try_push(queue.partition, frame).await? {
                return Err(runtime("unread arguments exceed the RAM and disk space of this unit"));
            }
            queue.sent += 1;
            queue.waiting += 1;
            Ok(())
        })
    }

    fn pop(&mut self, slot: usize) -> BoxFuture<'_, Result<Option<RecordBatch>>> {
        Box::pin(async move {
            let Some(queue) = self.queues.get_mut(&slot).filter(|queue| queue.waiting > 0) else {
                return Ok(None);
            };
            let SpoolFrame { seq, payload, .. } = queue.cursor.next().await?.ok_or(Error::PlanStale)?;
            queue.cursor.ack(seq + 1)?;
            queue.waiting -= 1;
            if queue.waiting == 0 {
                self.close(slot);
            }
            match payload {
                PayloadRef::Batch(page) => Ok(Some(page)),
                _ => Err(invalid("expected rows in the spool")),
            }
        })
    }

    fn discard(&mut self, slot: usize) {
        self.close(slot);
    }
}

impl Drop for SpoolLag {
    fn drop(&mut self) {
        while let Some((&slot, _)) = self.queues.first_key_value() {
            self.close(slot);
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{ArrayRef, Int64Array};

    use super::*;

    fn page(value: i64) -> RecordBatch {
        let column: ArrayRef = Arc::new(Int64Array::from(vec![value; 16]));
        RecordBatch::try_from_iter([("x", column)]).unwrap()
    }

    fn space(dir: &tempfile::TempDir, ram: u64, disk: u64) -> Arc<LagSpace> {
        LagSpace::new(dir.path().into(), Share { ram, disk }).unwrap()
    }

    #[tokio::test]
    async fn pages_keep_their_order_across_ram_and_disk() {
        let dir = tempfile::tempdir().unwrap();
        // Room for two pages in RAM.
        let space = space(&dir, 256, 1 << 20);
        let mut lag = SpoolLag::new(space.clone());
        for value in 0..5 {
            lag.push(0, page(value)).await.unwrap();
        }
        assert!(space.spool.spilled() > 0);
        assert_eq!(lag.pop(0).await.unwrap(), Some(page(0)));
        lag.push(0, page(5)).await.unwrap();
        lag.push(7, page(9)).await.unwrap();
        for value in 1..6 {
            assert_eq!(lag.pop(0).await.unwrap(), Some(page(value)));
        }
        assert_eq!(lag.pop(0).await.unwrap(), None);
        lag.discard(7);
        assert_eq!(lag.pop(7).await.unwrap(), None);
        assert_eq!((space.spool.usage().0.bytes, space.spool.usage().1), (0, 0));
    }

    #[tokio::test]
    async fn read_pages_give_their_disk_back() {
        let dir = tempfile::tempdir().unwrap();
        let space = space(&dir, 128, 4096);
        // Far more than the disk holds at once, through ever new slots.
        for round in 0..100 {
            let mut lag = SpoolLag::new(space.clone());
            for value in 0..4 {
                lag.push(round + value as usize, page(value)).await.unwrap();
            }
            assert_eq!(lag.pop(round).await.unwrap(), Some(page(0)));
        }
        assert!(space.spool.spilled() > 10 * 4096, "{}", space.spool.spilled());
        assert_eq!(space.spool.usage().1, 0);
        assert!(space.free.lock().unwrap().len() <= 4, "partitions are used again");
    }

    #[tokio::test]
    async fn the_disk_limit_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let mut lag = SpoolLag::new(space(&dir, 128, 100));
        lag.push(0, page(1)).await.unwrap();
        assert!(lag.push(0, page(2)).await.is_err());
    }
}
