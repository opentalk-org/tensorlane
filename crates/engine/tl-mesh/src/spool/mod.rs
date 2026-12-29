//! One buffer for every compute shape. A shuffle has a partition per reducer, a fan-out has a consumer per
//! branch, and a cogroup reads one spool per side.
mod overflow;
mod state;

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tl_core::{Error, Result, raw_hash, runtime};
use tokio::sync::Notify;

pub use overflow::Overflow;

use self::overflow::Disk;
use self::state::{Found, Next, Pushed, State};
use crate::credit::{Credit, until};
use crate::payload::{PayloadRef, SpoolFrame};

/// The partition of `key`, the same on every peer.
pub fn hash_partition(key: &[u8], partitions: u32) -> u32 {
    let hash = raw_hash(key);
    let low = u64::from_le_bytes(std::array::from_fn(|i| hash[i]));
    (low % u64::from(partitions.max(1))) as u32
}

/// Size and shape of a spool.
#[derive(Clone)]
pub struct SpoolConfig {
    pub partitions: u32,
    /// Independent readers of every partition. A payload stays until all of them confirmed it.
    pub consumers: u32,
    /// Payloads held in RAM, over all partitions.
    pub ram: Credit,
    pub overflow: Overflow,
}

/// Ordered payloads per partition in a bounded RAM ring. The rest overflows to local disk or packs, and
/// producers wait once that is full too. Clones share the spool.
#[derive(Clone)]
pub struct PartitionSpool(Arc<Shared>);

struct Shared {
    state: Mutex<State>,
    overflow: Overflow,
    /// What the overflow files take. Its `freed` counts releases of RAM too.
    disk: Arc<Disk>,
    /// One eviction at a time, so that each one is large.
    evicting: tokio::sync::Mutex<()>,
}

impl PartitionSpool {
    pub fn new(config: SpoolConfig) -> Result<Self> {
        let state = State::new(config.ram, config.partitions, config.consumers)?;
        Ok(Self(Arc::new(Shared {
            state: Mutex::new(state),
            overflow: config.overflow,
            disk: Arc::default(),
            evicting: tokio::sync::Mutex::new(()),
        })))
    }

    /// Add an empty partition and return its number.
    pub fn grow(&self) -> Result<u32> {
        self.0.state().grow()
    }

    /// Append `frame`. Repeating one that was already pushed has no effect, so a retried producer may
    /// start over.
    pub async fn push(&self, partition: u32, mut frame: SpoolFrame) -> Result<()> {
        loop {
            // Read before the attempt, so that a release at any later moment ends the wait below.
            let seen = self.0.disk.freed.count();
            let Some(back) = self.offer(partition, frame).await? else { return Ok(()) };
            frame = back;
            self.0.disk.freed.after(seen).await;
        }
    }

    /// `push` for a producer that is its own consumer and must never wait for room. Returns `false`, and
    /// takes nothing, if RAM and overflow are full.
    pub async fn try_push(&self, partition: u32, frame: SpoolFrame) -> Result<bool> {
        Ok(self.offer(partition, frame).await?.is_none())
    }

    /// Append `frame`, moving others to the overflow if that makes room. Otherwise only consumers can, and
    /// the frame comes back.
    async fn offer(&self, partition: u32, mut frame: SpoolFrame) -> Result<Option<SpoolFrame>> {
        loop {
            let pushed = self.0.state().push(partition, frame)?;
            frame = match pushed {
                Pushed::Done => return Ok(None),
                Pushed::Full(frame) => frame,
            };
            // In a task of its own: a producer that is cancelled must not leave payloads half moved.
            let (shared, size) = (self.0.clone(), frame.payload.size());
            let moved = tokio::spawn(async move { shared.evict(size).await });
            if !moved.await.map_err(runtime)?? {
                return Ok(Some(frame));
            }
        }
    }

    /// End the spool early. Consumers get what is buffered, and then `error`.
    pub fn fail(&self, error: Error) {
        self.0.state().fail(error);
        self.0.disk.freed.signal();
    }

    /// Read `partition` as `consumer`, starting with payload `from`. A new cursor of the same consumer
    /// replaces the previous one.
    pub fn cursor(&self, partition: u32, consumer: u32, from: u64) -> Result<SpoolCursor> {
        let (epoch, arrived) = {
            let mut state = self.0.state();
            (state.attach(partition, consumer, from)?, state.arrived(partition)?)
        };
        self.0.disk.freed.signal();
        arrived.notify_waiters();
        Ok(SpoolCursor { shared: self.0.clone(), partition, consumer, epoch, arrived })
    }

    /// `consumer` wants no more of `partition`, whether or not it has a cursor.
    pub(crate) fn leave(&self, partition: u32, consumer: u32) -> Result<()> {
        let released = self.0.state().leave(partition, consumer)?;
        drop(released);
        self.0.disk.freed.signal();
        Ok(())
    }

    /// Payloads in RAM, and bytes in local overflow files. A file counts until its last payload is released.
    pub fn usage(&self) -> (Credit, u64) {
        (self.0.state().ram.used(), self.0.disk.bytes())
    }

    /// Bytes that ever overflowed to local files, including those that are gone.
    pub fn spilled(&self) -> u64 {
        self.0.disk.written()
    }
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Make room for a payload of `size` bytes. Returns `false` if only consumers can do that.
    async fn evict(&self, size: u64) -> Result<bool> {
        let _one = self.evicting.lock().await;
        let chosen = {
            let mut state = self.state();
            let (cost, limit, used) = (state.ram.cost(size), state.ram.limit(), state.ram.used());
            if used.frames < limit.frames && used.bytes + cost.bytes <= limit.bytes {
                return Ok(true);
            }
            let room = self.overflow.room(&self.disk);
            if room == 0 {
                return Ok(false);
            }
            // An empty payload has nothing to store, and its pointer would take uncounted memory.
            let least = u64::from(matches!(self.overflow, Overflow::Packs { .. }));
            state.evict(cost.bytes, room, least)
        };
        if chosen.is_empty() {
            return Ok(false);
        }
        let (places, payloads): (Vec<_>, Vec<PayloadRef>) =
            chosen.into_iter().map(|(partition, seq, payload)| ((partition, seq), payload)).unzip();
        let written = self.overflow.write(payloads, &self.disk).await;
        let mut state = self.state();
        let (moved, failure) = match written {
            Ok(moved) => (moved, None),
            Err(error) => (Vec::new(), Some(error)),
        };
        let any = !moved.is_empty();
        // Those that did not fit stay in RAM.
        let moved = moved.into_iter().map(Some).chain(std::iter::repeat_with(|| None));
        for ((partition, seq), to) in places.into_iter().zip(moved) {
            state.moved(partition, seq, to)?;
        }
        drop(state);
        if let Some(error) = failure {
            return Err(error);
        }
        if any {
            self.disk.freed.signal();
        }
        Ok(any)
    }
}

/// Position of one consumer in one partition.
pub struct SpoolCursor {
    shared: Arc<Shared>,
    partition: u32,
    consumer: u32,
    epoch: u64,
    arrived: Arc<Notify>,
}

impl SpoolCursor {
    /// The next payload, or `None` after the last one. It stays in the spool until `ack`. Cancel-safe.
    pub async fn next(&mut self) -> Result<Option<SpoolFrame>> {
        let Self { partition, consumer, epoch, .. } = *self;
        let next = until(&self.arrived, || match self.shared.state().next(partition, consumer, epoch) {
            Ok(Next::Pending) => None,
            Ok(Next::Ended) => Some(Ok(None)),
            Ok(Next::Ready(seq, last, found)) => Some(Ok(Some((seq, last, found)))),
            Err(error) => Some(Err(error)),
        });
        let Some((seq, last, found)) = next.await? else { return Ok(None) };
        let payload = match found {
            Found::Ram(payload) => payload,
            Found::Local(spilled) => spilled.read().await?,
        };
        self.shared.state().advance(partition, consumer, epoch, seq + 1)?;
        Ok(Some(SpoolFrame { seq, payload, last }))
    }

    /// Release every payload before `next`, as far as this consumer is concerned. None of them may be missing.
    pub fn ack(&self, next: u64) -> Result<()> {
        let released = self.shared.state().ack(self.partition, self.consumer, self.epoch, next)?;
        drop(released);
        self.shared.disk.freed.signal();
        Ok(())
    }

    /// This consumer wants no more, not even after a reconnect. Producers stop waiting for it.
    pub fn close(self) -> Result<()> {
        self.ack(u64::MAX)
    }
}
