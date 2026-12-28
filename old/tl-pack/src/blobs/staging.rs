//! Worker output values packed before upload. A full local pack is written
//! in the background while the next one fills, so a worker computes while
//! its previous outputs upload. Emission and reads of a value still being
//! written wait for it: durability before publication is unchanged.
use super::*;
use crate::blobs::{PACK_BYTES, PACKED_BYTES};

/// One pack in flight, at most: memory stays within two packs.
pub(super) struct Writing {
    values: Set<Descriptor>,
    task: tokio::task::JoinHandle<Result<Vec<Bytes>>>,
}

impl WorkerBlobs<'_> {
    pub(super) async fn stage(&mut self, d: Descriptor, data: Bytes) -> Result<()> {
        if self.bytes.saturating_add(data.len()) > PACK_BYTES || data.len() > PACKED_BYTES {
            self.spill().await?;
        }
        let standalone = data.len() > PACKED_BYTES;
        self.bytes += data.len();
        self.pending.push(data);
        self.staged.insert(d);
        if standalone || self.pending.len() >= 4096 || self.bytes >= PACK_BYTES {
            self.spill().await?;
        }
        Ok(())
    }

    /// Whether `d` is not yet durable: staged, or in the pack being written.
    pub(super) fn unwritten(&self, d: &Descriptor) -> bool {
        self.staged.contains(d) || self.writing.as_ref().is_some_and(|w| w.values.contains(d))
    }

    /// Start writing the staged pack. A local owner write runs in the
    /// background; other transfers write it now.
    async fn spill(&mut self) -> Result<()> {
        self.settle().await?;
        if self.pending.is_empty() || self.is_temp() {
            return self.flush().await;
        }
        let Transfer::Local(local) = &self.transfer else { return self.flush().await };
        let write = local(Operation::Write(std::mem::take(&mut self.pending)));
        let values = std::mem::take(&mut self.staged);
        self.bytes = 0;
        self.writing = Some(Writing { values, task: tokio::spawn(write) });
        Ok(())
    }

    /// Wait for the pack in flight.
    async fn settle(&mut self) -> Result<()> {
        if let Some(writing) = self.writing.take() {
            writing.task.await.map_err(tl_core::runtime)??;
        }
        Ok(())
    }

    /// Make every staged value durable.
    pub async fn flush(&mut self) -> Result<()> {
        self.settle().await?;
        if !self.pending.is_empty() {
            let mut values = std::mem::take(&mut self.pending);
            self.staged.clear();
            if self.is_temp() {
                self.pool.as_ref().ok_or(Error::PlanStale)?.save(values).await?;
                self.bytes = 0;
                return Ok(());
            }
            match &self.transfer {
                Transfer::Local(local) => {
                    local(Operation::Write(values)).await?;
                }
                Transfer::Joined(channel) => {
                    let entries = values
                        .iter()
                        .map(|b| (blake3::hash(b).to_hex().to_string(), b.len() as u64))
                        .collect();
                    let data =
                        if values.len() == 1 { values.pop().unwrap() } else { Bytes::from(values.concat()) };
                    channel(BlobPacket::Write(entries), Some(data)).await?;
                }
            }
            self.bytes = 0;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[tokio::test]
    async fn a_full_pack_uploads_while_the_next_one_fills() {
        // Regression: a worker stopped computing for every 32 MiB pack PUT,
        // so input reads, compute and uploads never overlapped.
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let written = Arc::new(Mutex::new(0usize));
        let (open, count) = (gate.clone(), written.clone());
        let transfer = move |operation| -> BoxFuture<'static, Result<Vec<Bytes>>> {
            let (open, count) = (open.clone(), count.clone());
            Box::pin(async move {
                let Operation::Write(values) = operation else { unreachable!("writes only") };
                open.acquire().await.unwrap().forget();
                *count.lock().unwrap() += values.len();
                Ok(Vec::new())
            })
        };
        let mut blobs = WorkerBlobs::open(Transfer::Local(Box::new(transfer)));
        let value = |i: usize| Bytes::from(vec![i as u8; 1 << 20]);
        let mut first = None;
        // 32 values fill a pack; the 33rd starts the next while it uploads.
        for i in 0..33 {
            let d = blobs.upload(value(i)).await.unwrap();
            first.get_or_insert(d);
        }
        assert!(blobs.writing.is_some(), "the full pack is in flight, not awaited");
        assert_eq!(*written.lock().unwrap(), 0);
        assert!(blobs.unwritten(&first.unwrap()), "values in flight are not yet durable");
        gate.add_permits(2);
        blobs.flush().await.unwrap();
        assert_eq!(*written.lock().unwrap(), 33, "emission waits for every pack");
        assert!(!blobs.unwritten(&first.unwrap()));
    }
}
