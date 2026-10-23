//! The reorder buffer in front of ordered readers (design §7): batches finish out of order,
//! and an ordered reader (a streaming call reading the table) gets them back in input order.
//! Batches waiting for an earlier one stay in memory while the node's budget has room; past
//! it they spill to a local file (the next batch always stays), so one slow batch holds back
//! delivery but never memory.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};

use arrow::array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use fg_core::{Budget, Error, Holder, Result};

use crate::edge::Msg;

enum Slot {
    Empty,
    Mem(Msg),
    Spilled { offset: u64, len: u64, flags: u8 },
}

pub struct ReorderBuffer {
    next: u64,
    pending: BTreeMap<u64, Slot>,
    mem_bytes: usize,
    holder: Holder,
    spill: Option<(File, tempfile::TempPath)>,
    spill_end: u64,
}

impl ReorderBuffer {
    pub fn new(budget: &Budget) -> ReorderBuffer {
        ReorderBuffer {
            next: 0,
            pending: BTreeMap::new(),
            mem_bytes: 0,
            holder: budget.holder(),
            spill: None,
            spill_end: 0,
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
        self.spill_end > 0
    }

    /// Hand in the result of batch `seq` (`None`: the batch produced no rows).
    pub fn insert(&mut self, seq: u64, msg: Option<Msg>) -> Result<()> {
        let slot = match msg {
            None => Slot::Empty,
            Some(m) => {
                let size = m.batch.get_array_memory_size();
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
                    let size = m.batch.get_array_memory_size();
                    self.mem_bytes -= size;
                    self.holder.release(size);
                    m
                }
                Slot::Spilled { offset, len, flags } => self.read(offset, len, flags)?,
            };
            if self.pending.is_empty() && self.spill.is_some() {
                // Nothing waits: the spill file starts over.
                self.spill = None;
                self.spill_end = 0;
            }
            return Ok(Some(m));
        }
        Ok(None)
    }

    /// Batches still waiting; non-zero at the end means a batch never arrived.
    pub fn waiting(&self) -> usize {
        self.pending.len()
    }

    fn write(&mut self, m: &Msg) -> Result<Slot> {
        let mut body = Vec::new();
        {
            let mut w =
                StreamWriter::try_new(&mut body, &m.batch.schema()).map_err(Error::storage)?;
            w.write(&m.batch).map_err(Error::storage)?;
            w.finish().map_err(Error::storage)?;
        }
        if self.spill.is_none() {
            // A named file in the temp dir (`TMPDIR`), so a spill can be seen and measured.
            let f = tempfile::Builder::new().prefix("fg-reorder-").tempfile()?;
            self.spill = Some(f.into_parts());
        }
        let f = &mut self.spill.as_mut().unwrap().0;
        f.seek(SeekFrom::Start(self.spill_end))?;
        f.write_all(&body)?;
        let slot = Slot::Spilled {
            offset: self.spill_end,
            len: body.len() as u64,
            flags: m.fresh as u8 | (m.deleted as u8) << 1,
        };
        self.spill_end += body.len() as u64;
        Ok(slot)
    }

    fn read(&mut self, offset: u64, len: u64, flags: u8) -> Result<Msg> {
        let f = &mut self
            .spill
            .as_mut()
            .ok_or_else(|| Error::Storage("reorder spill file is gone".into()))?
            .0;
        f.seek(SeekFrom::Start(offset))?;
        let mut body = vec![0u8; len as usize];
        f.read_exact(&mut body)?;
        let mut r =
            StreamReader::try_new(std::io::Cursor::new(body), None).map_err(Error::storage)?;
        let batch: RecordBatch = r
            .next()
            .ok_or_else(|| Error::Storage("empty reorder spill record".into()))?
            .map_err(Error::storage)?;
        Ok(Msg {
            batch,
            fresh: flags & 1 != 0,
            deleted: flags & 2 != 0,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array};

    use super::*;

    fn msg(v: i64, rows: usize) -> Msg {
        Msg::rows(
            RecordBatch::try_from_iter([(
                "x",
                Arc::new(Int64Array::from(vec![v; rows])) as ArrayRef,
            )])
            .unwrap(),
            true,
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
