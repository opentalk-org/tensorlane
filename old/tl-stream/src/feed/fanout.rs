//! A cursor can drain one argument before touching another. Advance a
//! producer only on demand, retaining unread sibling projections locally.
use super::*;
mod spool;
#[cfg(test)]
mod tests;
use spool::{Lag, Spool};
use std::sync::Weak;
use tl_pack::MIB;

const MEMORY: usize = 8 * MIB;
const DISK: usize = 256 * MIB;

pub type Buffer = Arc<tokio::sync::Mutex<Fanout>>;

pub fn fan_out<K: Ord>(
    channels: Map<K, (usize, Receiver<Message>)>,
    ready: Option<watch::Receiver<u64>>,
    routes: Option<Receiver<Option<usize>>>,
) -> (Readers<K>, Buffer) {
    let (names, channels): (Vec<_>, Vec<_>) = channels.into_iter().unzip();
    let mut tickets = Vec::new();
    let slots = channels
        .into_iter()
        .map(|(port, channel)| {
            let ticket = Arc::new(());
            let alive = Arc::downgrade(&ticket);
            tickets.push(ticket);
            Slot { port, channel, alive, lag: Lag::default() }
        })
        .collect();
    let spool = Spool::new(MEMORY, DISK);
    let peer = Arc::new(tokio::sync::Mutex::new(Fanout { slots, routes, closed: false, consumed: 0, spool }));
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
        let frame = buffer.pull(index).await?;
        if frame.is_some() || buffer.closed {
            return Ok(frame);
        }
    }
}

pub struct Fanout {
    slots: Vec<Slot>,
    routes: Option<Receiver<Option<usize>>>,
    consumed: u64,
    closed: bool,
    spool: Spool,
}

struct Slot {
    port: usize,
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
    pub(crate) async fn advance(&mut self, requested: Option<usize>) -> Result<Message> {
        // Every live channel belongs to the same producer. Return its
        // one-frame credit on every slot, even if the worker pulls in reverse.
        // Interleaved ports need not have equal lengths. Each route covers
        // just one port and all its projections. Only EOF covers every port.
        let route = match &mut self.routes {
            Some(rx) => receive(rx).await?,
            None => None,
        };
        let mut next = None;
        let mut terminal = self.routes.is_some().then_some(route.is_none());
        for (i, slot) in self.slots.iter_mut().enumerate() {
            if slot.alive.strong_count() == 0 {
                slot.channel.close();
                // Closing stops future sends but retains the outstanding frame.
                let _ = slot.channel.try_recv();
                slot.lag = Lag::default();
                continue;
            }
            if route.is_some_and(|port| port != slot.port) {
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
                    slot.lag.push(page)?;
                }
            }
        }
        self.consumed = self.consumed.wrapping_add(1);
        self.closed = terminal.unwrap_or(true);
        self.limit().await?;
        Ok(next)
    }

    async fn limit(&mut self) -> Result<()> {
        self.spool.limit(self.slots.iter_mut().map(|s| &mut s.lag)).await
    }
}

/// A collection can have multiple independent cursors after partitioning.
/// All later ranks and lagging aligned arguments share one allowance.
pub struct LagQueue {
    slots: Map<usize, Lag>,
    spool: Spool,
}

impl LagQueue {
    /// Each of `domains` partitions owns one queue with an equal share,
    /// so the job's total memory and disk stay bounded.
    pub fn new(domains: usize, disk: u64) -> Self {
        let n = domains.max(1);
        let disk = disk.min(DISK as u64) as usize / n;
        Self { slots: Map::new(), spool: Spool::new(MEMORY / n, disk) }
    }

    pub async fn push(&mut self, slot: usize, batch: RecordBatch) -> Result<()> {
        if batch.num_columns() == 0 || batch.num_rows() == 0 {
            return Err(invalid("expected a nonempty lag projection"));
        }
        self.slots.entry(slot).or_default().push(batch)?;
        self.spool.limit(self.slots.values_mut()).await
    }

    pub async fn pop(&mut self, slot: usize) -> Result<Option<RecordBatch>> {
        let Some(lag) = self.slots.get_mut(&slot) else { return Ok(None) };
        let page = lag.pop().await?;
        if lag.is_empty() {
            self.slots.remove(&slot);
        }
        Ok(page)
    }

    pub fn discard(&mut self, slot: usize) {
        self.slots.remove(&slot);
    }
}
