//! The live log of a table produced in this job: the rows its producers emit, as they
//! arrive (table order from one producer; a `UNION ALL` of live inputs interleaves them, and
//! `LiveLog::order` says so), readable from any offset by any number of readers (each pass
//! of each call). Its batches draw on the node's memory budget (`fg_core::Budget`), up to `STORED_WINDOW`
//! bytes: past that the oldest batches spill to a local file and the newest stays in memory
//! (a live pass reads it next), so a slow reader never holds the producer back and memory
//! stays bounded.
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
use fg_core::{Budget, Error, Holder, Result, STORED_WINDOW};

use crate::streaming::cursor::ReadOrder;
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
    /// Every rewrite: its epoch, the first offset it changed and the rows it touched
    /// (deleted, or written back by an update).
    edits: Vec<Edit>,
    /// Whether every row so far came after the rows before it in `_pos`, and the last one.
    order: ReadOrder,
    last_pos: Vec<i64>,
}

struct Edit {
    epoch: u64,
    first: u64,
    rows: RecordBatch,
}

/// What rewrites after an epoch changed: the first offset, and the rows they touched.
pub struct Changed {
    pub first: u64,
    pub rows: Vec<RecordBatch>,
}

pub struct LiveLog {
    holder: Holder,
    state: Mutex<State>,
    grew: Notify,
    epoch: watch::Sender<u64>,
}

impl LiveLog {
    /// A log drawing on `budget` (its newest batch always in memory).
    pub fn new(budget: &Budget) -> LiveLog {
        LiveLog {
            holder: budget.holder_within(STORED_WINDOW),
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
                order: ReadOrder::Table,
                last_pos: Vec::new(),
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
        // The table stage sends an update as a delete, then the row again.
        let deleted = std::mem::take(&mut st.deleted);
        let updated = !deleted.is_empty()
            && batch.column_by_name("_id").is_some_and(|c| {
                let c = c.as_string::<i32>();
                (0..c.len()).any(|i| !c.is_null(i) && deleted.contains(c.value(i)))
            });
        if updated {
            self.insert_at_positions(&mut st, batch)?;
        } else {
            self.append(&mut st, batch)?;
        }
        drop(st);
        self.grew.notify_waiters();
        Ok(())
    }

    /// Drop the rows with these `_id`s (deleted from a live input).
    pub fn delete(&self, ids: &HashSet<String>) -> Result<()> {
        let gone = |b: &RecordBatch| -> Vec<bool> {
            match b.column_by_name("_id") {
                Some(c) => {
                    let c = c.as_string::<i32>();
                    (0..b.num_rows())
                        .map(|i| !c.is_null(i) && ids.contains(c.value(i)))
                        .collect()
                }
                None => vec![false; b.num_rows()],
            }
        };
        let mut st = self.state.lock().unwrap();
        let mut first = None;
        let starts: Vec<u64> = st.segments.iter().map(|s| s.start).collect();
        for start in starts {
            let b = read_at(&mut st, start)?;
            if let Some(i) = gone(&b).iter().position(|g| *g) {
                first = Some(start + i as u64);
                break;
            }
        }
        let Some(first) = first else {
            return Ok(());
        };
        let mut removed = HashSet::new();
        let mut touched = Vec::new();
        self.rebuild(&mut st, |b, _| {
            let g = gone(&b);
            let hit = arrow::array::BooleanArray::from(g.clone());
            touched.push(arrow::compute::filter_record_batch(&b, &hit).map_err(Error::storage)?);
            let c = b
                .column_by_name("_id")
                .map(|c| c.as_string::<i32>().clone());
            if let Some(c) = &c {
                for (i, _) in g.iter().enumerate().filter(|(_, g)| **g) {
                    removed.insert(c.value(i).to_string());
                }
            }
            let keep = arrow::array::BooleanArray::from(g.iter().map(|g| !g).collect::<Vec<_>>());
            Ok(vec![
                arrow::compute::filter_record_batch(&b, &keep).map_err(Error::storage)?,
            ])
        })?;
        st.deleted = removed;
        let touched = arrow::compute::concat_batches(&touched[0].schema(), &touched)
            .map_err(Error::storage)?;
        self.edited(&mut st, first, touched);
        drop(st);
        self.grew.notify_waiters();
        Ok(())
    }

    /// Updated rows go back before the first row whose `_pos` is greater.
    fn insert_at_positions(&self, st: &mut State, batch: RecordBatch) -> Result<()> {
        let pos = positions(&batch);
        let mut order: Vec<usize> = (0..batch.num_rows()).collect();
        order.sort_by(|a, b| pos[*a].cmp(&pos[*b]));
        let mut next = 0usize;
        let mut first: Option<u64> = None;
        self.rebuild(st, |b, start| {
            let old = positions(&b);
            let mut idx: Vec<(usize, usize)> = Vec::with_capacity(b.num_rows());
            for (i, p) in old.iter().enumerate() {
                while next < order.len() && pos[order[next]] < *p {
                    first.get_or_insert(start + idx.len() as u64);
                    idx.push((1, order[next]));
                    next += 1;
                }
                idx.push((0, i));
            }
            Ok(vec![
                arrow::compute::interleave_record_batch(&[&b, &batch], &idx)
                    .map_err(Error::storage)?,
            ])
        })?;
        if next < order.len() {
            first.get_or_insert(st.rows);
            let rest: Vec<u32> = order[next..].iter().map(|i| *i as u32).collect();
            let rest = arrow::compute::take_record_batch(&batch, &UInt32Array::from(rest))
                .map_err(Error::storage)?;
            self.append(st, rest)?;
        }
        if let Some(f) = first {
            self.edited(st, f, batch);
        }
        Ok(())
    }

    /// Rewrite the log segment by segment through `f` (a batch and its offset), into fresh
    /// segments and a fresh spill file: memory stays within the bound.
    fn rebuild(
        &self,
        st: &mut State,
        mut f: impl FnMut(RecordBatch, u64) -> Result<Vec<RecordBatch>>,
    ) -> Result<()> {
        let order = st.order;
        let mut old = std::mem::replace(
            st,
            State {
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
                order,
                last_pos: Vec::new(),
            },
        );
        st.closed = old.closed;
        st.edits = std::mem::take(&mut old.edits);
        self.forget(&old);
        let starts: Vec<u64> = old.segments.iter().map(|s| s.start).collect();
        for start in starts {
            let b = read_at(&mut old, start)?;
            for out in f(b, start)? {
                if out.num_rows() > 0 {
                    self.append(st, out)?;
                }
            }
        }
        Ok(())
    }

    fn edited(&self, st: &mut State, first: u64, rows: RecordBatch) {
        let epoch = *self.epoch.borrow() + 1;
        st.edits.push(Edit { epoch, first, rows });
        self.epoch.send_replace(epoch);
    }

    /// The epoch, which changes on every rewrite.
    pub fn epochs(&self) -> watch::Receiver<u64> {
        self.epoch.subscribe()
    }

    /// What the rewrites after `epoch` changed, if any.
    pub fn changed_since(&self, epoch: u64) -> Option<Changed> {
        let st = self.state.lock().unwrap();
        let after: Vec<&Edit> = st.edits.iter().filter(|e| e.epoch > epoch).collect();
        Some(Changed {
            first: after.iter().map(|e| e.first).min()?,
            rows: after.iter().map(|e| e.rows.clone()).collect(),
        })
    }

    /// The `_pos` of the row at `offset`.
    pub fn pos_at(&self, offset: u64) -> Result<Option<Vec<u64>>> {
        let mut st = self.state.lock().unwrap();
        if offset >= st.rows {
            return Ok(None);
        }
        Ok(positions(&read_at(&mut st, offset)?).into_iter().next())
    }

    /// Rows whose `_pos` is at most `pos`: where a reader that had read through `pos`
    /// goes on after a rewrite.
    pub fn rows_through(&self, pos: &[u64]) -> Result<u64> {
        let mut st = self.state.lock().unwrap();
        let starts: Vec<u64> = st.segments.iter().map(|s| s.start).collect();
        let mut n = 0u64;
        for start in starts {
            let b = read_at(&mut st, start)?;
            let ps = positions(&b);
            let k = ps.partition_point(|p| p.as_slice() <= pos);
            n += k as u64;
            if k < ps.len() {
                break;
            }
        }
        Ok(n)
    }

    fn append(&self, st: &mut State, batch: RecordBatch) -> Result<()> {
        if st.order == ReadOrder::Table
            && let Some(c) = batch.column_by_name("_pos")
        {
            let l = c.as_list::<i32>();
            let values = l
                .values()
                .as_primitive::<arrow::datatypes::Int64Type>()
                .values();
            let offsets = l.value_offsets();
            let at = |i: usize| &values[offsets[i] as usize..offsets[i + 1] as usize];
            let mut last = std::mem::take(&mut st.last_pos);
            for i in 0..l.len() {
                if at(i) < &last[..] {
                    st.order = ReadOrder::Arrival;
                    break;
                }
                last.clear();
                last.extend_from_slice(at(i));
            }
            st.last_pos = last;
        }
        let rows = batch.num_rows() as u64;
        let bytes = batch.get_array_memory_size();
        let start = st.rows;
        // Room is made from the oldest batches; the newest always stays.
        while !self.holder.try_take(bytes) {
            let freed = spill_oldest(st)?;
            if freed == 0 {
                self.holder.take_floor(bytes);
                break;
            }
            self.holder.release(freed);
        }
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
        Ok(())
    }

    /// Give back the memory of a state being replaced.
    fn forget(&self, st: &State) {
        for seg in &st.segments {
            if matches!(seg.place, Place::Memory(_)) {
                self.holder.release(seg.bytes);
            }
        }
    }

    /// No more rows: readers at the end get `None`.
    pub fn close(&self) {
        self.state.lock().unwrap().closed = true;
        self.grew.notify_waiters();
    }

    /// The order of the rows pushed so far: `Arrival` once a row came before one pushed
    /// earlier (rows of several producers, or of a scan out of table order).
    pub fn order(&self) -> ReadOrder {
        self.state.lock().unwrap().order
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

/// `_pos` of each row (empty when the batch has none).
fn positions(b: &RecordBatch) -> Vec<Vec<u64>> {
    let Some(c) = b.column_by_name("_pos") else {
        return vec![Vec::new(); b.num_rows()];
    };
    let l = c.as_list::<i32>();
    (0..l.len())
        .map(|i| {
            let v = l.value(i);
            let v = v.as_primitive::<arrow::datatypes::Int64Type>();
            v.values().iter().map(|p| *p as u64).collect()
        })
        .collect()
}

/// Spill the oldest batch in memory; the bytes it frees.
fn spill_oldest(st: &mut State) -> Result<usize> {
    let Some(i) = st
        .segments
        .iter()
        .position(|s| matches!(s.place, Place::Memory(_)))
    else {
        return Ok(0);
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
    Ok(st.segments[i].bytes)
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

    fn at(pos: &[[i64; 2]]) -> RecordBatch {
        let l = arrow::array::ListArray::from_iter_primitive::<arrow::datatypes::Int64Type, _, _>(
            pos.iter()
                .map(|p| Some(p.iter().copied().map(Some).collect::<Vec<_>>())),
        );
        RecordBatch::try_from_iter([("_pos", Arc::new(l) as ArrayRef)]).unwrap()
    }

    #[test]
    fn a_row_before_one_pushed_earlier_makes_the_log_arrival_order() {
        let log = LiveLog::new(&Budget::new(1 << 20));
        log.push(at(&[[1, 0], [1, 1]])).unwrap();
        log.push(at(&[[2, 0]])).unwrap();
        assert_eq!(log.order(), ReadOrder::Table);
        log.push(at(&[[1, 2]])).unwrap();
        assert_eq!(log.order(), ReadOrder::Arrival);
        log.push(at(&[[3, 0]])).unwrap();
        assert_eq!(log.order(), ReadOrder::Arrival);
    }

    #[tokio::test]
    async fn readers_read_any_offset_after_spilling() {
        // Room for two batches of 3 rows: the newest and one more.
        let log = LiveLog::new(&Budget::new(2 * batch(0, 3).get_array_memory_size()));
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

    #[tokio::test]
    async fn a_log_keeps_at_most_its_window_in_memory_whatever_the_budget() {
        let budget = Budget::new(1 << 40);
        let log = LiveLog::new(&budget);
        let rows = 1 << 20;
        for i in 0..16 {
            log.push(batch(i * rows, rows)).unwrap();
        }
        assert!(
            budget.used() <= STORED_WINDOW,
            "{} bytes held",
            budget.used()
        );
        assert!(log.state.lock().unwrap().file.is_some(), "the rest spilled");
        let first = log.read(0).await.unwrap().unwrap();
        assert_eq!(values(&first)[..3], [0, 1, 2]);
    }

    fn rows_at(ids: &[(&str, u64)]) -> RecordBatch {
        let mut pos = arrow::array::ListBuilder::new(arrow::array::Int64Builder::new());
        for (_, p) in ids {
            pos.values().append_value(*p as i64);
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
        let log = LiveLog::new(&Budget::new(
            2 * rows_at(&[("a", 0)]).get_array_memory_size(),
        ));
        log.push(rows_at(&[("a", 0), ("b", 1)])).unwrap();
        log.push(rows_at(&[("c", 2), ("d", 3)])).unwrap();
        let epoch = *log.epochs().borrow();
        log.delete(&HashSet::from(["x".to_string()])).unwrap();
        assert!(
            log.changed_since(epoch).is_none(),
            "a row never read changes nothing"
        );
        log.delete(&HashSet::from(["b".to_string()])).unwrap();
        let c = log.changed_since(epoch).unwrap();
        assert_eq!(c.first, 1);
        assert_eq!(
            c.rows.iter().map(|b| b.num_rows()).sum::<usize>(),
            1,
            "the deleted row"
        );
        let e2 = *log.epochs().borrow();
        // An updated row comes back at its position.
        log.push(rows_at(&[("b", 1)])).unwrap();
        let c = log.changed_since(e2).unwrap();
        assert_eq!(
            (c.first, c.rows[0].num_rows()),
            (1, 1),
            "the row written back"
        );
        log.push(rows_at(&[("e", 4)])).unwrap();
        log.close();
        assert_eq!(ids(&log).await, ["a", "b", "c", "d", "e"]);
    }

    #[tokio::test]
    async fn a_reader_finds_its_place_again_after_a_rewrite() {
        let log = LiveLog::new(&Budget::new(
            2 * rows_at(&[("a", 0)]).get_array_memory_size(),
        ));
        log.push(rows_at(&[("a", 0), ("b", 1)])).unwrap();
        log.push(rows_at(&[("c", 2), ("d", 3)])).unwrap();
        let last = log.pos_at(2).unwrap().unwrap(); // read through "c"
        log.delete(&HashSet::from(["a".to_string()])).unwrap();
        log.push(rows_at(&[("e", 4)])).unwrap();
        let at = log.rows_through(&last).unwrap();
        assert_eq!(at, 2, "b and c are before it now");
        assert_eq!(log.pos_at(at).unwrap(), Some(vec![3]));
    }

    #[tokio::test]
    async fn rewriting_a_spilled_log_stays_within_the_budget() {
        let budget = Budget::new(4 * rows_at(&[("a", 0)]).get_array_memory_size());
        let log = LiveLog::new(&budget);
        for i in 0..50u64 {
            let id = format!("r{i:02}");
            log.push(rows_at(&[(id.as_str(), i)])).unwrap();
        }
        log.delete(&HashSet::from(["r10".to_string()])).unwrap();
        assert!(budget.used() <= budget.limit());
        log.push(rows_at(&[("r10", 10)])).unwrap();
        assert!(budget.used() <= budget.limit());
        log.close();
        let want: Vec<String> = (0..50).map(|i| format!("r{i:02}")).collect();
        assert_eq!(ids(&log).await, want);
    }

    #[tokio::test]
    async fn a_reader_waits_for_rows() {
        let log = Arc::new(LiveLog::new(&Budget::new(
            12 * rows_at(&[("a", 0)]).get_array_memory_size(),
        )));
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
