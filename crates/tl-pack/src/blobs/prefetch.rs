//! Worker reads of packed input values in input order: one request per
//! window of following values, and on a local transfer the next window is
//! fetched in the background while the worker computes on this one.
use super::read::{hash, len};
use super::*;
use crate::blobs::PACKED_BYTES;

/// Memory for prefetched packed values per worker stream, per window.
const PREFETCH: usize = 32 << 20;

type Fetch = tokio::task::JoinHandle<Result<Vec<Bytes>>>;

#[derive(Default)]
pub(super) struct Ready {
    pub(super) values: Map<Descriptor, Bytes>,
    bytes: usize,
    /// The following window, in flight: at most one, so memory stays
    /// within two windows.
    next: Option<(Vec<Descriptor>, Fetch)>,
}

impl Drop for Ready {
    fn drop(&mut self) {
        if let Some((_, task)) = self.next.take() {
            task.abort();
        }
    }
}

impl WorkerBlobs<'_> {
    /// Unread packed values after `order[from..]`, within one window.
    fn window(&self, first: Option<Descriptor>, from: usize) -> Result<(Vec<Descriptor>, usize)> {
        let mut batch: Vec<Descriptor> = first.into_iter().collect();
        let mut bytes = batch.iter().map(|d| len(d) as usize).sum::<usize>();
        // A pinned worker disk cache keys the fetched extent. Varying
        // neighbours would turn every repeat into a miss, so fetch only `d`
        // when pinned while preserving pack coalescing for auto/stored scans.
        if self.disk.as_ref().is_some_and(|d| d.mode == Some(true)) {
            return Ok((batch, bytes));
        }
        let pending = self.ready.next.as_ref().map(|(ds, _)| ds);
        for next in self.order.get(from..).unwrap_or_default() {
            let size = len(next) as usize;
            if size > PACKED_BYTES
                || self.ready.values.contains_key(next)
                || pending.is_some_and(|ds| ds.contains(next))
            {
                continue;
            }
            if batch.len() == 128 || bytes + size > PREFETCH {
                break;
            }
            if let Some(pool) = &self.pool
                && pool.lookup(next)?.is_some()
            {
                continue;
            }
            bytes += size;
            batch.push(*next);
        }
        Ok((batch, bytes))
    }

    /// Fetch `d` with the following unread packed values of this input,
    /// up to 128 values and 32 MiB. The owner merges only abutting extents.
    pub(super) async fn dense(&mut self, d: Descriptor) -> Result<Bytes> {
        let start = self.order.iter().position(|v| v == &d).ok_or(Error::PlanStale)?;
        let (batch, values) = match self.ready.next.take() {
            Some((batch, task)) if batch.contains(&d) => {
                // The window in flight replaces the consumed one.
                let fetched = task.await.map_err(tl_core::runtime).and_then(|r| r);
                self.ready = Ready::default();
                match fetched {
                    Ok(values) => (batch, values),
                    // An unrequested neighbour must never fail the requested read.
                    Err(_) => (vec![d], self.fetch(&[d]).await?),
                }
            }
            next => {
                self.ready.next = next;
                let (mut batch, bytes) = self.window(Some(d), start + 1)?;
                if self.ready.bytes + bytes > PREFETCH {
                    self.ready.values.clear();
                    self.ready.bytes = 0;
                }
                let values = match self.fetch(&batch).await {
                    Err(_) if batch.len() > 1 => {
                        batch.truncate(1);
                        self.fetch(&batch).await?
                    }
                    values => values?,
                };
                (batch, values)
            }
        };
        if values.len() != batch.len() {
            return Err(Error::PlanStale);
        }
        for (d, value) in batch.iter().zip(values) {
            if value.len() as u64 != len(d) {
                return Err(Error::PlanStale);
            }
            self.ready.bytes += value.len();
            self.ready.values.insert(*d, value);
        }
        if let Some(last) = batch.last().and_then(|l| self.order.iter().position(|v| v == l)) {
            self.prefetch(last + 1)?;
        }
        self.ready.values.get(&d).cloned().ok_or(Error::PlanStale)
    }

    /// Start fetching the window after `order[..from]` in the background.
    /// Only a local owner transfer can run detached from this worker.
    fn prefetch(&mut self, from: usize) -> Result<()> {
        let Transfer::Local(local) = &self.transfer else { return Ok(()) };
        if self.ready.next.is_some() {
            return Ok(());
        }
        let (batch, _) = self.window(None, from)?;
        if !batch.is_empty() {
            let task = tokio::spawn(local(Operation::Dense(batch.clone())));
            self.ready.next = Some((batch, task));
        }
        Ok(())
    }

    async fn fetch(&self, batch: &[Descriptor]) -> Result<Vec<Bytes>> {
        Ok(match &self.transfer {
            Transfer::Local(local) => local(Operation::Dense(batch.to_vec())).await?,
            Transfer::Joined(channel) => {
                let ids = batch.iter().map(hash).collect();
                let BlobReply::Dense(runs) = channel(BlobPacket::Dense(ids), None).await? else {
                    return Err(Error::PlanStale);
                };
                let disk = self.disk.clone();
                let mut values = vec![None; batch.len()];
                let mut fetched = stream::iter(runs)
                    .map(|(mut grant, members)| {
                        grant.disk = disk.clone();
                        async move { Ok::<_, Error>((grant.partial().await?, members)) }
                    })
                    .buffered(4);
                while let Some((data, members)) = fetched.try_next().await? {
                    for (i, offset) in members {
                        let value = batch.get(i as usize).ok_or(Error::PlanStale)?;
                        let end = offset.checked_add(len(value)).ok_or(Error::PlanStale)?;
                        let slot = values.get_mut(i as usize).ok_or(Error::PlanStale)?;
                        if end > data.len() as u64 || slot.is_some() {
                            return Err(Error::PlanStale);
                        }
                        // A run grant authenticates bounds only. Verify each value.
                        let bytes = data.slice(offset as usize..end as usize);
                        if blake3::hash(&bytes).as_bytes()[..] != value[..32] {
                            return Err(invalid("payload checksum mismatch"));
                        }
                        *slot = Some(bytes);
                    }
                }
                values.into_iter().map(|v| v.ok_or(Error::PlanStale)).collect::<Result<_>>()?
            }
        })
    }
}
