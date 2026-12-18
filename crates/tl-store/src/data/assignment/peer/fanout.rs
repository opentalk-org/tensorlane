//! A cursor can drain one argument before touching another. Advance a
//! producer only on demand, retaining unread sibling projections locally.
use super::*;
#[cfg(test)]
mod tests;
use crate::{data::codec, payload::MIB};
use std::collections::VecDeque;
use std::fs::File;
use std::io::{Read, Seek, Write};
use std::sync::Weak;
use tl_core::runtime;
use tokio::task::spawn_blocking;

const MEMORY: usize = 8 * MIB;
const DISK: usize = 256 * MIB;

pub(super) type Buffer = Arc<tokio::sync::Mutex<Fanout>>;

pub(super) fn readers<K: Ord>(
    channels: Map<K, Receiver<Message>>,
    ready: Option<watch::Receiver<u64>>,
) -> (Readers<K>, Buffer) {
    let (names, channels): (Vec<_>, Vec<_>) = channels.into_iter().unzip();
    let mut tickets = Vec::new();
    let slots = channels
        .into_iter()
        .map(|channel| {
            let ticket = Arc::new(());
            let alive = Arc::downgrade(&ticket);
            tickets.push(ticket);
            Slot { channel, alive, lag: Lag::default() }
        })
        .collect();
    let peer = Arc::new(tokio::sync::Mutex::new(Fanout { slots, closed: false, consumed: 0 }));
    let streams = names
        .into_iter()
        .zip(tickets)
        .enumerate()
        .map(|(index, (name, ticket))| {
            let cursor = (peer.clone(), ticket, ready.clone());
            let pages = stream::try_unfold(cursor, move |(peer, ticket, mut ready)| async move {
                let frame = pull(&peer, index, &mut ready).await?;
                Ok(frame.map(|batch| (batch, (peer, ticket, ready))))
            })
            .boxed();
            (name, Mutex::new(Some(pages)))
        })
        .collect();
    (streams, peer)
}

// Do not lock out another consumer while waiting for the producer. A
// sibling may need a queued page to make the producer's next yield possible.
async fn pull(peer: &Buffer, index: usize, ready: &mut Option<watch::Receiver<u64>>) -> Result<Message> {
    loop {
        let mut buffer = peer.lock().await;
        if let Some(ready) = ready
            && !buffer.closed
            && buffer.slots[index].lag.is_empty()
            && *ready.borrow_and_update() == buffer.consumed
        {
            drop(buffer);
            ready.changed().await.map_err(|_| invalid("stream interrupted before terminal"))?;
            continue;
        }
        return buffer.pull(index).await;
    }
}

pub(super) struct Fanout {
    slots: Vec<Slot>,
    consumed: u64,
    closed: bool,
}

struct Slot {
    channel: Receiver<Message>,
    alive: Weak<()>,
    lag: Lag,
}

impl Fanout {
    async fn pull(&mut self, index: usize) -> Result<Message> {
        if let Some(page) = self.slots[index].lag.pop().await? {
            return Ok(Some(page));
        }
        if self.closed {
            return Ok(None);
        }
        self.advance(Some(index)).await
    }

    /// A deferred consumer cannot return credits. The writer drains the
    /// projected slots into the same bounded lag queues after each frame.
    pub(super) async fn advance(&mut self, requested: Option<usize>) -> Result<Message> {
        // Every live channel belongs to the same producer. Return its
        // one-frame credit on every slot, even if the worker pulls in reverse.
        let mut next = None;
        let mut terminal = None;
        for (i, slot) in self.slots.iter_mut().enumerate() {
            if slot.alive.strong_count() == 0 {
                slot.channel.close();
                // Closing stops future sends but retains the outstanding frame.
                let _ = slot.channel.try_recv();
                slot.lag = Lag::default();
                continue;
            }
            let frame = receive(&mut slot.channel).await?;
            if *terminal.get_or_insert(frame.is_none()) != frame.is_none() {
                return Err(invalid("inconsistent iterator terminal"));
            }
            if Some(i) == requested {
                next = frame;
            } else if let Some(page) = frame {
                if page.num_columns() == 0 {
                    slot.lag.count = slot.lag.count.checked_add(page.num_rows()).ok_or(Error::PlanStale)?;
                } else {
                    slot.lag.push(page);
                }
            }
        }
        self.consumed = self.consumed.wrapping_add(1);
        self.closed = next.is_none();
        self.limit(MEMORY, DISK).await?;
        Ok(next)
    }

    async fn limit(&mut self, memory: usize, disk: usize) -> Result<()> {
        while self.slots.iter().map(|s| s.lag.bytes).sum::<usize>() > memory {
            let used = self.slots.iter().map(|s| s.lag.disk).sum::<usize>();
            let slot = self.slots.iter_mut().max_by_key(|s| s.lag.bytes).ok_or(Error::PlanStale)?;
            slot.lag.spill(disk.checked_sub(used).ok_or(Error::PlanStale)?).await?;
        }
        Ok(())
    }
}

#[derive(Default)]
struct Lag {
    // A row-domain slot needs only its cardinality. Coalesce empty-schema
    // pages independently of the payload slots, as the reader aligns cursors.
    count: usize,
    pages: VecDeque<RecordBatch>,
    spilled: VecDeque<Chunk>,
    bytes: usize,
    disk: usize,
}

fn charge(page: &RecordBatch) -> usize {
    page.get_array_memory_size().saturating_add(256)
}

impl Lag {
    fn is_empty(&self) -> bool {
        self.count == 0 && self.pages.is_empty() && self.spilled.is_empty()
    }

    fn push(&mut self, page: RecordBatch) {
        self.bytes += charge(&page);
        self.pages.push_back(page);
    }

    async fn pop(&mut self) -> Result<Message> {
        if self.count != 0 {
            return super::super::super::reader::counts(std::mem::take(&mut self.count)).map(Some);
        }
        if let Some(chunk) = self.spilled.pop_front() {
            self.disk -= chunk.charge;
            return chunk.read().await.map(Some);
        }
        let page = self.pages.pop_front();
        if let Some(page) = &page {
            self.bytes -= charge(page);
        }
        Ok(page)
    }

    async fn spill(&mut self, available: usize) -> Result<()> {
        let pages = std::mem::take(&mut self.pages);
        let schema = pages[0].schema();
        let data = arrow_select::concat::concat_batches(&schema, pages.iter()).map_err(runtime)?;
        drop(pages);
        self.bytes = 0;
        let bytes = codec::encode(data.column(0).clone()).await?;
        // Bound both open files and encoded bytes, across all arguments.
        let charge = bytes.len().max(MIB);
        if charge > available {
            return Err(runtime("iterator spill capacity exhausted"));
        }
        let file = spawn_blocking(move || {
            let mut file = tempfile::tempfile()?;
            file.write_all(&bytes)?;
            file.rewind()?;
            std::io::Result::Ok(file)
        })
        .await
        .map_err(runtime)?
        .map_err(runtime)?;
        self.disk += charge;
        self.spilled.push_back(Chunk { file, schema, charge });
        Ok(())
    }
}

struct Chunk {
    file: File,
    schema: Arc<ArrowSchema>,
    charge: usize,
}

impl Chunk {
    async fn read(mut self) -> Result<RecordBatch> {
        let bytes = spawn_blocking(move || {
            let mut bytes = Vec::new();
            self.file.read_to_end(&mut bytes)?;
            std::io::Result::Ok(bytes)
        })
        .await
        .map_err(runtime)?
        .map_err(runtime)?;
        let data = codec::decode(bytes.into()).await?;
        RecordBatch::try_new(self.schema, vec![data]).map_err(runtime)
    }
}
