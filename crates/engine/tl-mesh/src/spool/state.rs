//! Which payloads of a spool are in RAM, which overflowed and who still needs them. No I/O.
use std::collections::VecDeque;
use std::sync::Arc;

use tl_core::{Error, Result, invalid, runtime};
use tokio::sync::Notify;

use super::overflow::{Moved, Spilled};
use crate::credit::{Credit, CreditWindow};
use crate::payload::{PayloadRef, SpoolFrame};

pub(super) struct State {
    pub ram: CreditWindow,
    pub partitions: Vec<Partition>,
    failure: Option<Error>,
}

pub(super) struct Partition {
    /// Sequence number of `slots[0]`.
    first: u64,
    slots: VecDeque<Slot>,
    ended: bool,
    readers: Vec<Reader>,
    /// Signalled when a payload arrives or none will.
    arrived: Arc<Notify>,
}

/// Position of one consumer. It is independent of all others.
#[derive(Clone, Copy, Default)]
struct Reader {
    /// Done with everything before.
    acked: u64,
    /// Read, but maybe lost on the way.
    read: u64,
    /// A later cursor of the same consumer replaces an earlier one.
    epoch: u64,
}

pub(super) struct Slot {
    place: Place,
    last: bool,
}

#[derive(Clone)]
enum Place {
    Ram { payload: PayloadRef, credit: Credit, moving: bool },
    Local(Spilled),
}

pub(super) enum Pushed {
    /// The payload is here now, or was before.
    Done,
    Full(SpoolFrame),
}

pub(super) enum Next {
    Ready(u64, bool, Found),
    Pending,
    Ended,
}

pub(super) enum Found {
    Ram(PayloadRef),
    Local(Spilled),
}

impl State {
    pub fn new(ram: Credit, partitions: u32, consumers: u32) -> Result<Self> {
        if partitions == 0 || consumers == 0 {
            return Err(invalid("a spool needs at least one partition and one consumer"));
        }
        let partitions = (0..partitions).map(|_| Partition::new(consumers as usize)).collect();
        Ok(Self { ram: CreditWindow::new(ram)?, partitions, failure: None })
    }

    pub fn partition(&mut self, index: u32) -> Result<&mut Partition> {
        let count = self.partitions.len();
        let missing = || invalid(format!("partition {index} of a spool with {count}"));
        self.partitions.get_mut(index as usize).ok_or_else(missing)
    }

    pub fn grow(&mut self) -> Result<u32> {
        let index = u32::try_from(self.partitions.len()).map_err(runtime)?;
        let consumers = self.partitions[0].readers.len();
        self.partitions.push(Partition::new(consumers));
        Ok(index)
    }

    pub fn arrived(&mut self, index: u32) -> Result<Arc<Notify>> {
        Ok(self.partition(index)?.arrived.clone())
    }

    /// Keep the first error and wake everybody who waits for a payload.
    pub fn fail(&mut self, error: Error) {
        self.failure.get_or_insert(error);
        self.partitions.iter().for_each(|partition| partition.arrived.notify_waiters());
    }

    pub fn push(&mut self, index: u32, frame: SpoolFrame) -> Result<Pushed> {
        let SpoolFrame { seq, payload, last } = frame;
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        let partition = self.partition(index)?;
        let next = partition.end();
        if seq < next {
            return Ok(Pushed::Done);
        }
        if partition.ended {
            return Err(invalid(format!("partition {index} ended before payload {seq}")));
        }
        if seq > next {
            return Err(invalid(format!("partition {index} expects payload {next} and got {seq}")));
        }
        let credit = self.ram.cost(payload.size());
        if !self.ram.take(credit) {
            return Ok(Pushed::Full(SpoolFrame { seq, payload, last }));
        }
        let partition = self.partition(index)?;
        partition.ended = last;
        partition.slots.push_back(Slot { place: Place::Ram { payload, credit, moving: false }, last });
        partition.arrived.notify_waiters();
        // Every consumer may have left already.
        self.release(index)?;
        Ok(Pushed::Done)
    }

    /// Choose payloads to move out of RAM: those that only slower consumers still need, then those that
    /// will be read last. Together they free `need` and at least half of the ring, or all there is. A payload
    /// moves only if it has at least `least` bytes.
    pub fn evict(&mut self, need: u64, spill_room: u64, least: u64) -> Vec<(u32, u64, PayloadRef)> {
        let limit = self.ram.limit();
        let goal = Credit { frames: limit.frames.div_ceil(2), bytes: limit.bytes.div_ceil(2).max(need) };
        let mut order = Vec::new();
        for (index, partition) in self.partitions.iter().enumerate() {
            // A consumer that left reads nothing, so it is neither the fastest nor the slowest.
            let reading = || partition.readers.iter().filter(|r| r.acked != u64::MAX).map(|r| r.read);
            let (fastest, slowest) = (reading().max().unwrap_or(0), reading().min().unwrap_or(0));
            for (seq, slot) in (partition.first..).zip(&partition.slots) {
                if let Place::Ram { payload, credit, moving: false } = &slot.place
                    && matches!(payload, PayloadRef::Batch(_) | PayloadRef::Bytes(_))
                    && payload.size() >= least
                {
                    order.push((seq >= fastest, u64::MAX - (seq.abs_diff(slowest)), index, seq, *credit));
                }
            }
        }
        order.sort_unstable_by_key(|&(ahead, near, index, seq, _)| (ahead, near, index, seq));
        let (mut freed, mut chosen, mut bytes) = (Credit::default(), Vec::new(), 0);
        for (_, _, index, seq, credit) in order {
            let slot = &mut self.partitions[index];
            let at = (seq - slot.first) as usize;
            let Place::Ram { payload, moving, .. } = &mut slot.slots[at].place else { continue };
            if bytes + payload.size() > spill_room {
                break;
            }
            bytes += payload.size();
            *moving = true;
            chosen.push((index as u32, seq, payload.clone()));
            freed.add(credit);
            if freed.bytes >= goal.bytes || (freed.frames >= goal.frames && freed.bytes >= need) {
                break;
            }
        }
        chosen
    }

    /// Record where evicted payloads went. Some may have been released in the meantime.
    pub fn moved(&mut self, index: u32, seq: u64, to: Option<Moved>) -> Result<()> {
        let partition = self.partition(index)?;
        let Some(at) = seq.checked_sub(partition.first) else { return Ok(()) };
        let Some(slot) = partition.slots.get_mut(at as usize) else { return Ok(()) };
        let Place::Ram { payload, credit, moving } = &mut slot.place else { return Ok(()) };
        let freed = *credit;
        match to {
            None => {
                *moving = false;
                Ok(())
            }
            Some(Moved::Local(spilled)) => {
                slot.place = Place::Local(spilled);
                self.ram.give(freed)
            }
            Some(Moved::Stored(pointer)) => {
                // A pointer only takes its own bytes, so that a ring full of them still moves on.
                *credit = Credit { frames: 0, bytes: pointer.size().min(freed.bytes) };
                let bytes = freed.bytes - credit.bytes;
                *payload = pointer;
                *moving = false;
                self.ram.give(Credit { frames: freed.frames, bytes })
            }
        }
    }

    /// Attach a cursor that continues at `from`. Its consumer has everything before that.
    pub fn attach(&mut self, index: u32, consumer: u32, from: u64) -> Result<u64> {
        let partition = self.partition(index)?;
        let reader = partition.reader(consumer)?;
        if from < reader.acked || from == u64::MAX {
            return Err(runtime(format!("payload {from} was already confirmed and released")));
        }
        reader.epoch += 1;
        (reader.acked, reader.read) = (from, from);
        let epoch = reader.epoch;
        self.release(index)?;
        Ok(epoch)
    }

    pub fn leave(&mut self, index: u32, consumer: u32) -> Result<Vec<Slot>> {
        let reader = self.partition(index)?.reader(consumer)?;
        *reader = Reader { acked: u64::MAX, read: u64::MAX, epoch: reader.epoch + 1 };
        self.release(index)
    }

    pub fn next(&mut self, index: u32, consumer: u32, epoch: u64) -> Result<Next> {
        let failure = self.failure.clone();
        let partition = self.partition(index)?;
        let reader = *partition.reader(consumer)?;
        if reader.epoch != epoch {
            return Err(runtime("a newer cursor of this consumer took over"));
        }
        if reader.read < partition.end() {
            let slot = &partition.slots[(reader.read - partition.first) as usize];
            let found = match &slot.place {
                Place::Ram { payload, .. } => Found::Ram(payload.clone()),
                Place::Local(spilled) => Found::Local(spilled.clone()),
            };
            return Ok(Next::Ready(reader.read, slot.last, found));
        }
        match failure {
            _ if partition.ended => Ok(Next::Ended),
            Some(error) => Err(error),
            None => Ok(Next::Pending),
        }
    }

    pub fn advance(&mut self, index: u32, consumer: u32, epoch: u64, next: u64) -> Result<()> {
        let reader = self.partition(index)?.reader(consumer)?;
        if reader.epoch == epoch {
            reader.read = reader.read.max(next);
        }
        Ok(())
    }

    /// `consumer` is done with every payload before `next`. `u64::MAX` means that it wants no more. Returns
    /// what nobody needs any more, to be dropped outside the lock: that may close a large file.
    pub fn ack(&mut self, index: u32, consumer: u32, epoch: u64, next: u64) -> Result<Vec<Slot>> {
        let partition = self.partition(index)?;
        let end = partition.end();
        let reader = partition.reader(consumer)?;
        // A consumer of a restarted producer may be ahead of what was pushed so far.
        if next != u64::MAX && next > end.max(reader.acked) {
            return Err(invalid(format!("payload {} was confirmed before it was sent", next - 1)));
        }
        if reader.epoch == epoch {
            reader.acked = reader.acked.max(next);
            reader.read = reader.read.max(next);
        }
        self.release(index)
    }

    /// Free what no consumer needs any more.
    fn release(&mut self, index: u32) -> Result<Vec<Slot>> {
        let partition = self.partition(index)?;
        let acked = partition.readers.iter().map(|r| r.acked).min().unwrap_or(0);
        let count = (acked.min(partition.end()) - partition.first) as usize;
        partition.first += count as u64;
        let freed: Vec<_> = partition.slots.drain(..count).collect();
        for slot in &freed {
            if let Place::Ram { credit, .. } = slot.place {
                self.ram.give(credit)?;
            }
        }
        Ok(freed)
    }
}

impl Partition {
    fn new(consumers: usize) -> Self {
        let readers = vec![Reader::default(); consumers];
        Self { first: 0, slots: VecDeque::new(), ended: false, readers, arrived: Arc::default() }
    }

    fn end(&self) -> u64 {
        self.first + self.slots.len() as u64
    }

    fn reader(&mut self, consumer: u32) -> Result<&mut Reader> {
        let count = self.readers.len();
        let missing = || invalid(format!("consumer {consumer} of a spool for {count}"));
        self.readers.get_mut(consumer as usize).ok_or_else(missing)
    }
}
