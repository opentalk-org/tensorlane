//! The reorder buffer in front of ordered readers (design §7): batches finish out of order,
//! and an ordered reader (a streaming call reading the table) gets them back in input order.
//! Batches waiting for an earlier one stay in memory while the node's budget has room; past
//! it they spill to the shared `util::SpillFile` (the next batch always stays), so one slow
//! batch holds back delivery but never memory.

use std::collections::BTreeMap;

use fg_core::{Budget, Error, Holder, Result};

use crate::execution::edge::{Msg, msg_from_spill, msg_header};
use crate::execution::util::{SpillFile, spill_file};

enum Slot {
    Empty,
    Mem(Msg),
    Spilled { offset: u64, len: u64 },
}

pub struct ReorderBuffer {
    next: u64,
    pending: BTreeMap<u64, Slot>,
    mem_bytes: usize,
    holder: Holder,
    spill: Option<SpillFile>,
}

impl ReorderBuffer {
    pub fn new(budget: &Budget) -> ReorderBuffer {
        ReorderBuffer {
            next: 0,
            pending: BTreeMap::new(),
            mem_bytes: 0,
            holder: budget.holder(),
            spill: None,
        }
    }

    /// Bytes held in memory by batches waiting for an earlier one.
    #[cfg(test)]
    pub fn mem_bytes(&self) -> usize {
        self.mem_bytes
    }

    /// Whether any waiting batch is on disk.
    #[cfg(test)]
    pub fn spilled(&self) -> bool {
        self.spill.as_ref().is_some_and(|s| s.live() > 0)
    }

    /// Hand in the result of batch `seq` (`None`: the batch produced no rows).
    pub fn insert(&mut self, seq: u64, msg: Option<Msg>) -> Result<()> {
        let slot = match msg {
            None => Slot::Empty,
            Some(m) => {
                let size = crate::execution::util::batch_bytes(&m.batch);
                // The next batch is delivered right away; later ones wait if they fit.
                let in_memory = if seq == self.next {
                    self.holder.take_floor(size);
                    true
                } else {
                    self.holder.try_take(size)
                };
                if in_memory {
                    self.mem_bytes += size;
                    Slot::Mem(m)
                } else {
                    self.write(&m)?
                }
            }
        };
        self.pending.insert(seq, slot);
        Ok(())
    }

    /// The next batch in order, once every batch before it was handed in. Spilled batches
    /// are read back one at a time, so delivering a long run of them stays bounded.
    pub fn pop(&mut self) -> Result<Option<Msg>> {
        while let Some(slot) = self.pending.remove(&self.next) {
            self.next += 1;
            let m = match slot {
                Slot::Empty => continue,
                Slot::Mem(m) => {
                    let size = crate::execution::util::batch_bytes(&m.batch);
                    self.mem_bytes -= size;
                    self.holder.release(size);
                    m
                }
                Slot::Spilled { offset, len } => self.read(offset, len)?,
            };
            return Ok(Some(m));
        }
        Ok(None)
    }

    /// Batches still waiting; non-zero at the end means a batch never arrived.
    pub fn waiting(&self) -> usize {
        self.pending.len()
    }

    fn write(&mut self, m: &Msg) -> Result<Slot> {
        if self.spill.is_none() {
            self.spill = Some(spill_file()?);
        }
        let spill = self.spill.as_mut().expect("just set");
        let (offset, len) = spill.append(&msg_header(m), &m.batch)?;
        Ok(Slot::Spilled { offset, len })
    }

    fn read(&mut self, offset: u64, len: u64) -> Result<Msg> {
        let spill = self
            .spill
            .as_mut()
            .ok_or_else(|| Error::Storage("reorder spill file is gone".into()))?;
        let (header, batch) = spill.read(offset, len)?;
        spill.free(offset, len);
        msg_from_spill(&header, batch)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array, RecordBatch};

    use super::*;
    use crate::execution::edge::MsgExt;

    fn msg(v: i64, rows: usize) -> Msg {
        Msg::rows(
            RecordBatch::try_from_iter([(
                "x",
                Arc::new(Int64Array::from(vec![v; rows])) as ArrayRef,
            )])
            .unwrap(),
            true,
            None,
        )
    }

    fn first(m: &Msg) -> i64 {
        m.batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0)
    }

    #[test]
    fn delivers_in_order_and_spills_past_the_budget() {
        let budget = Budget::new(64 << 10);
        let mut rb = ReorderBuffer::new(&budget);
        // Batch 0 is slow; 1..=200 finish first (about 8 KB each: most must spill).
        for s in 1..=200u64 {
            rb.insert(s, Some(msg(s as i64, 1000))).unwrap();
            assert!(rb.pop().unwrap().is_none());
            assert!(rb.mem_bytes() <= 64 << 10);
        }
        assert!(rb.spilled());
        rb.insert(0, Some(msg(0, 1000))).unwrap();
        let mut out = Vec::new();
        while let Some(m) = rb.pop().unwrap() {
            assert!(
                rb.mem_bytes() <= 64 << 10,
                "delivery reads one batch at a time"
            );
            out.push(first(&m));
        }
        assert_eq!(out, (0..=200).collect::<Vec<_>>());
        assert_eq!(rb.waiting(), 0);
        assert_eq!(rb.mem_bytes(), 0);
        assert!(!rb.spilled());
    }

    #[test]
    fn empty_results_advance_the_order() {
        let budget = Budget::new(1 << 20);
        let mut rb = ReorderBuffer::new(&budget);
        rb.insert(1, Some(msg(1, 1))).unwrap();
        rb.insert(2, None).unwrap();
        assert!(rb.pop().unwrap().is_none());
        rb.insert(0, None).unwrap();
        assert_eq!(rb.pop().unwrap().map(|m| first(&m)), Some(1));
        assert!(rb.pop().unwrap().is_none());
        rb.insert(3, Some(msg(3, 1))).unwrap();
        assert_eq!(rb.pop().unwrap().map(|m| first(&m)), Some(3));
    }
}
