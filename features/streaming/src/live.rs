//! The live log of a table produced in this job: the rows its producer emits, in table
//! order, readable from any offset by any number of readers (each pass of each call). It
//! holds a bounded number of batches in memory and spills older ones to a local file, so a
//! slow reader never holds the producer back and memory stays bounded.
//!
//! Edits of rows already in the log (a live editable table's deletes and updates) rewrite
//! it: deleted rows go, an updated row (deleted, then pushed again) returns at its `_pos`.
//! Each rewrite bumps the log's epoch and records the first offset it changed, so a running
//! call that read past it rewinds (design §3.5).

use std::collections::HashSet;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Mutex;

use arrow::array::{Array, AsArray, RecordBatch, UInt32Array};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use fg_core::{Error, QueueBound, Result};
use tokio::sync::{Notify, watch};

enum Place {
    Memory(RecordBatch),
    Disk { at: u64, len: u64 },
}

struct Segment {
    start: u64,
    rows: u64,
    bytes: usize,
    place: Place,
}

struct State {
    segments: Vec<Segment>,
    rows: u64,
    in_memory: usize,
    mem_rows: usize,
    mem_bytes: usize,
    file: Option<File>,
    file_len: u64,
    closed: bool,
    /// Rows deleted from the log: one pushed again is an update and returns at its `_pos`.
    deleted: HashSet<String>,
    /// `(epoch, first offset changed)` of every rewrite.
    edits: Vec<(u64, u64)>,
}

pub struct LiveLog {
    bound: QueueBound,
    state: Mutex<State>,
    grew: Notify,
    epoch: watch::Sender<u64>,
}

impl LiveLog {
    /// A log keeping at most `bound` rows and bytes in memory (the newest batch always).
    pub fn new(bound: QueueBound) -> LiveLog {
        LiveLog {
            bound,
            state: Mutex::new(State {
                segments: Vec::new(),
                rows: 0,
                in_memory: 0,
                mem_rows: 0,
                mem_bytes: 0,
                file: None,
                file_len: 0,
                closed: false,
                deleted: HashSet::new(),
                edits: Vec::new(),
            }),
            grew: Notify::new(),
            epoch: watch::Sender::new(0),
        }
    }

    pub fn push(&self, batch: RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let mut st = self.state.lock().unwrap();
        let updated = !st.deleted.is_empty()
            && batch.column_by_name("_id").is_some_and(|c| {
                let c = c.as_string::<i32>();
                (0..c.len()).any(|i| !c.is_null(i) && st.deleted.contains(c.value(i)))
            });
        if !updated {
            self.append(&mut st, batch)?;
        } else {
            let c = batch.column_by_name("_id").unwrap().as_string::<i32>();
            for i in 0..c.len() {
                if !c.is_null(i) {
                    st.deleted.remove(c.value(i));
                }
            }
            let mut rows = all_rows(&mut st)?;
            let old: Vec<Vec<u64>> = rows.iter().flat_map(positions).collect();
            rows.push(batch);
            let merged = sort_by_pos(&rows)?;
            let changed = merged
                .iter()
                .flat_map(positions)
                .zip(old.iter())
                .position(|(a, b)| &a != b)
                .unwrap_or(old.len()) as u64;
            self.rewrite(&mut st, merged, changed)?;
        }
        drop(st);
        self.grew.notify_waiters();
        Ok(())
    }

    /// Drop the rows with these `_id`s (deleted from a live input).
    pub fn delete(&self, ids: &HashSet<String>) -> Result<()> {
        let mut st = self.state.lock().unwrap();
        let rows = all_rows(&mut st)?;
        let mut first = None;
        let mut kept = Vec::new();
        let mut offset = 0u64;
        for b in rows {
            let keep: Vec<u32> = match b.column_by_name("_id") {
                Some(c) => {
                    let c = c.as_string::<i32>();
                    (0..b.num_rows() as u32)
                        .filter(|i| c.is_null(*i as usize) || !ids.contains(c.value(*i as usize)))
                        .collect()
                }
                None => (0..b.num_rows() as u32).collect(),
            };
            if keep.len() < b.num_rows()
                && let Some(c) = b.column_by_name("_id")
            {
                let c = c.as_string::<i32>();
                for i in (0..b.num_rows() as u32).filter(|i| !keep.contains(i)) {
                    st.deleted.insert(c.value(i as usize).to_string());
                }
            }
            if keep.len() < b.num_rows() && first.is_none() {
                let gone = (0..b.num_rows() as u32)
                    .find(|i| !keep.contains(i))
                    .unwrap_or(0);
                first = Some(offset + gone as u64);
            }
            offset += b.num_rows() as u64;
            let taken = arrow::compute::take_record_batch(&b, &UInt32Array::from(keep))
                .map_err(Error::storage)?;
            kept.push(taken);
        }
        let Some(first) = first else {
            return Ok(());
        };
        self.rewrite(&mut st, kept, first)?;
        drop(st);
        self.grew.notify_waiters();
        Ok(())
    }

    /// The epoch, which changes on every rewrite.
    pub fn epochs(&self) -> watch::Receiver<u64> {
        self.epoch.subscribe()
    }

    /// The first offset any rewrite after `epoch` changed.
    pub fn changed_since(&self, epoch: u64) -> Option<u64> {
        let st = self.state.lock().unwrap();
        st.edits
            .iter()
            .filter(|(e, _)| *e > epoch)
            .map(|(_, o)| *o)
            .min()
    }

    fn rewrite(&self, st: &mut State, rows: Vec<RecordBatch>, changed: u64) -> Result<()> {
        self.rewrite_quiet(st, rows)?;
        let epoch = *self.epoch.borrow() + 1;
        st.edits.push((epoch, changed));
        self.epoch.send_replace(epoch);
        Ok(())
    }

    fn rewrite_quiet(&self, st: &mut State, rows: Vec<RecordBatch>) -> Result<()> {
        st.segments.clear();
        st.rows = 0;
        st.in_memory = 0;
        st.mem_rows = 0;
        st.mem_bytes = 0;
        st.file = None;
        st.file_len = 0;
        for b in rows {
            if b.num_rows() > 0 {
                self.append(st, b)?;
            }
        }
        Ok(())
    }

    fn append(&self, st: &mut State, batch: RecordBatch) -> Result<()> {
        let rows = batch.num_rows() as u64;
        let bytes = batch.get_array_memory_size();
        let start = st.rows;
        st.segments.push(Segment {
            start,
            rows,
            bytes,
            place: Place::Memory(batch),
        });
        st.rows += rows;
        st.in_memory += 1;
        st.mem_rows += rows as usize;
        st.mem_bytes += bytes;
        while st.in_memory > 1 && (st.mem_rows > self.bound.rows || st.mem_bytes > self.bound.bytes)
        {
            spill_oldest(st)?;
        }
        Ok(())
    }

    /// No more rows: readers at the end get `None`.
    pub fn close(&self) {
        self.state.lock().unwrap().closed = true;
        self.grew.notify_waiters();
    }

    pub fn rows(&self) -> u64 {
        self.state.lock().unwrap().rows
    }

    pub fn is_closed(&self) -> bool {
        self.state.lock().unwrap().closed
    }

    /// Rows from `offset` (up to the end of one stored batch), waiting until they exist;
    /// `None` once the log is closed and `offset` is at its end.
    pub async fn read(&self, offset: u64) -> Result<Option<RecordBatch>> {
        loop {
            let notified = self.grew.notified();
            {
                let mut st = self.state.lock().unwrap();
                if offset < st.rows {
                    return read_at(&mut st, offset).map(Some);
                }
                if st.closed {
                    return Ok(None);
                }
            }
            notified.await;
        }
    }

    /// Wait until the log holds more than `offset` rows or is closed.
    pub async fn wait_beyond(&self, offset: u64) {
        loop {
            let notified = self.grew.notified();
            {
                let st = self.state.lock().unwrap();
                if st.rows > offset || st.closed {
                    return;
                }
            }
            notified.await;
        }
    }
}

/// Every row of the log, batch by batch.
fn all_rows(st: &mut State) -> Result<Vec<RecordBatch>> {
    let starts: Vec<u64> = st.segments.iter().map(|s| s.start).collect();
    starts.into_iter().map(|s| read_at(st, s)).collect()
}

/// `_pos` of each row (empty when the batch has none).
fn positions(b: &RecordBatch) -> Vec<Vec<u64>> {
    let Some(c) = b.column_by_name("_pos") else {
        return vec![Vec::new(); b.num_rows()];
    };
    let l = c.as_list::<i32>();
    (0..l.len())
        .map(|i| {
            l.value(i)
                .as_primitive::<arrow::datatypes::UInt64Type>()
                .values()
                .to_vec()
        })
        .collect()
}

fn sort_by_pos(batches: &[RecordBatch]) -> Result<Vec<RecordBatch>> {
    let schema = batches[0].schema();
    let all = arrow::compute::concat_batches(&schema, batches).map_err(Error::storage)?;
    let pos = positions(&all);
    let mut order: Vec<u32> = (0..all.num_rows() as u32).collect();
    order.sort_by(|a, b| pos[*a as usize].cmp(&pos[*b as usize]));
    let sorted = arrow::compute::take_record_batch(&all, &UInt32Array::from(order))
        .map_err(Error::storage)?;
    Ok(vec![sorted])
}

fn spill_oldest(st: &mut State) -> Result<()> {
    let Some(i) = st
        .segments
        .iter()
        .position(|s| matches!(s.place, Place::Memory(_)))
    else {
        return Ok(());
    };
    if st.file.is_none() {
        st.file = Some(tempfile::tempfile()?);
    }
    let Place::Memory(batch) = &st.segments[i].place else {
        unreachable!()
    };
    let mut bytes = Vec::new();
    {
        let mut w = StreamWriter::try_new(&mut bytes, &batch.schema()).map_err(Error::storage)?;
        w.write(batch).map_err(Error::storage)?;
        w.finish().map_err(Error::storage)?;
    }
    let at = st.file_len;
    let file = st.file.as_mut().unwrap();
    file.seek(SeekFrom::Start(at))?;
    file.write_all(&bytes)?;
    st.file_len += bytes.len() as u64;
    st.segments[i].place = Place::Disk {
        at,
        len: bytes.len() as u64,
    };
    st.in_memory -= 1;
    st.mem_rows -= st.segments[i].rows as usize;
    st.mem_bytes -= st.segments[i].bytes;
    Ok(())
}

fn read_at(st: &mut State, offset: u64) -> Result<RecordBatch> {
    let i = st.segments.partition_point(|s| s.start + s.rows <= offset);
    let seg = &st.segments[i];
    let skip = (offset - seg.start) as usize;
    let batch = match &seg.place {
        Place::Memory(b) => b.clone(),
        Place::Disk { at, len } => {
            let (at, len) = (*at, *len);
            let file = st.file.as_mut().expect("spilled segments have a file");
            file.seek(SeekFrom::Start(at))?;
            let mut buf = vec![0u8; len as usize];
            file.read_exact(&mut buf)?;
            let mut r =
                StreamReader::try_new(std::io::Cursor::new(buf), None).map_err(Error::storage)?;
            r.next()
                .ok_or_else(|| Error::Storage("empty live log segment".into()))?
                .map_err(Error::storage)?
        }
    };
    Ok(batch.slice(skip, batch.num_rows() - skip))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array};
    use std::collections::HashSet;

    use super::*;

    fn batch(start: i64, n: i64) -> RecordBatch {
        RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from((start..start + n).collect::<Vec<_>>())) as ArrayRef,
        )])
        .unwrap()
    }

    fn values(b: &RecordBatch) -> Vec<i64> {
        b.column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .to_vec()
    }

    #[tokio::test]
    async fn readers_read_any_offset_after_spilling() {
        let log = LiveLog::new(QueueBound {
            rows: 6,
            bytes: usize::MAX,
        });
        for i in 0..10 {
            log.push(batch(i * 3, 3)).unwrap();
        }
        log.close();
        assert_eq!(log.state.lock().unwrap().in_memory, 2);
        let mut got = Vec::new();
        let mut off = 4;
        while let Some(b) = log.read(off).await.unwrap() {
            off += b.num_rows() as u64;
            got.extend(values(&b));
        }
        assert_eq!(got, (4..30).collect::<Vec<_>>());
    }

    fn rows_at(ids: &[(&str, u64)]) -> RecordBatch {
        let mut pos = arrow::array::ListBuilder::new(arrow::array::UInt64Builder::new());
        for (_, p) in ids {
            pos.values().append_value(*p);
            pos.append(true);
        }
        RecordBatch::try_from_iter([
            (
                "_id",
                Arc::new(arrow::array::StringArray::from(
                    ids.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
                )) as ArrayRef,
            ),
            ("_pos", Arc::new(pos.finish()) as ArrayRef),
        ])
        .unwrap()
    }

    async fn ids(log: &LiveLog) -> Vec<String> {
        let mut out = Vec::new();
        while let Some(b) = log.read(out.len() as u64).await.unwrap() {
            let c = b.column_by_name("_id").unwrap().as_string::<i32>();
            out.extend((0..b.num_rows()).map(|i| c.value(i).to_string()));
            if log.is_closed() && out.len() as u64 == log.rows() {
                break;
            }
        }
        out
    }

    #[tokio::test]
    async fn edits_rewrite_the_log_and_name_the_first_offset_changed() {
        let log = LiveLog::new(QueueBound {
            rows: 2,
            bytes: usize::MAX,
        });
        log.push(rows_at(&[("a", 0), ("b", 1)])).unwrap();
        log.push(rows_at(&[("c", 2), ("d", 3)])).unwrap();
        let epoch = *log.epochs().borrow();
        log.delete(&HashSet::from(["x".to_string()])).unwrap();
        assert_eq!(
            log.changed_since(epoch),
            None,
            "a row never read changes nothing"
        );
        log.delete(&HashSet::from(["b".to_string()])).unwrap();
        assert_eq!(log.changed_since(epoch), Some(1));
        let e2 = *log.epochs().borrow();
        // An updated row comes back at its position.
        log.push(rows_at(&[("b", 1)])).unwrap();
        assert_eq!(log.changed_since(e2), Some(1));
        log.push(rows_at(&[("e", 4)])).unwrap();
        log.close();
        assert_eq!(ids(&log).await, ["a", "b", "c", "d", "e"]);
    }

    #[tokio::test]
    async fn a_reader_waits_for_rows() {
        let log = Arc::new(LiveLog::new(QueueBound {
            rows: 12,
            bytes: usize::MAX,
        }));
        let reader = {
            let log = log.clone();
            tokio::spawn(async move { log.read(0).await.unwrap().map(|b| values(&b)) })
        };
        log.push(batch(7, 1)).unwrap();
        assert_eq!(reader.await.unwrap(), Some(vec![7]));
        log.close();
        assert!(log.read(1).await.unwrap().is_none());
    }
}
