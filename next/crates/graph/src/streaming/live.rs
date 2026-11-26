//! The live log of a table produced in this job: the rows its producers emit, as they
//! arrive (table order from one producer; a `UNION ALL` of live inputs interleaves them, and
//! `LiveLog::order` says so), readable from any offset by any number of readers (each pass
//! of each call). Its batches draw on the node's memory budget (`fg_core::Budget`), up to
//! `STORED_WINDOW` bytes: past that the oldest batches spill to a local file and the newest
//! stays in memory, so a slow reader never holds the producer back and memory stays bounded.
//!
//! Edits of rows already in the log (a live editable table's deletes and updates) rewrite
//! it: deleted rows go, an updated row (deleted, then pushed again) returns at its `_pos`.
//! Each rewrite bumps the log's epoch and records the first offset it changed, so a running
//! call that read past it rewinds (design §3.5).
//!
//! Segments a `Committed` notice covers are evicted (spec 4.4): later reads of them come
//! from the committed fragments of the version `evicted` names.

use std::collections::HashSet;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, StringArray, UInt32Array};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use fg_core::{Budget, Error, Holder, Result, STORED_WINDOW};
use fg_protocol::{Msg, ProducerRange, RowKind};
use parking_lot::Mutex;
use tokio::sync::{Notify, watch};

use crate::streaming::cursor::ReadOrder;

enum Place {
    Memory(Vec<RecordBatch>),
    Disk {
        offset: u64,
        len: u64,
    },
    /// Evicted: its rows are in a committed version.
    Committed,
}

struct Segment {
    start: u64,
    rows: u64,
    bytes: usize,
    place: Place,
    /// Lowest and highest first `_pos` element of its rows; lo > hi when it has none.
    first_pos: (u64, u64),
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
    /// Every rewrite: its epoch, the first offset it changed and the rows it touched.
    edits: Vec<Edit>,
    /// Whether every row so far came after the rows before it in `_pos`, and the last one.
    order: ReadOrder,
    last_pos: Vec<i64>,
    /// Producer ranges of this table that `Committed` notices named.
    committed: Vec<ProducerRange>,
    /// (rows evicted from the start, version to read them at).
    evicted: Option<(u64, u64)>,
}

impl State {
    fn empty(order: ReadOrder) -> State {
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
            committed: Vec::new(),
            evicted: None,
        }
    }

    /// Starts of the segments still in the log (not evicted).
    fn live_starts(&self) -> Vec<u64> {
        self.segments
            .iter()
            .filter(|s| !matches!(s.place, Place::Committed))
            .map(|s| s.start)
            .collect()
    }
}

struct Edit {
    epoch: u64,
    first: u64,
    rows: RecordBatch,
}

/// What rewrites after an epoch changed: the first offset, and the rows they touched. The
/// default (no rows) means nothing changed.
#[derive(Clone, Debug, Default)]
pub struct Changed {
    pub first: u64,
    pub rows: Vec<RecordBatch>,
}

/// The in-job log a pass reads; spills past `STORED_WINDOW`; evicts committed segments.
pub struct LiveLog {
    table: String,
    holder: Holder,
    state: Mutex<State>,
    grew: Notify,
    epoch: watch::Sender<u64>,
}

impl LiveLog {
    /// A log of `table` drawing on `budget` (its newest batch always in memory).
    pub fn new(table: &str, budget: &Budget) -> LiveLog {
        LiveLog {
            table: table.to_string(),
            holder: budget.holder_within(STORED_WINDOW),
            state: Mutex::new(State::empty(ReadOrder::Table)),
            grew: Notify::new(),
            epoch: watch::Sender::new(0),
        }
    }

    /// Appends a Fresh or Replayed batch; a Deleted batch removes its `_id`s. Settled and
    /// ParentEnded markers carry no rows a pass reads; cells, fragment ends and blobs never
    /// reach a log.
    pub fn push(&self, msg: &Msg) -> Result<()> {
        match &msg.kind {
            RowKind::Fresh | RowKind::Replayed => self.push_rows(msg.batch.clone()),
            RowKind::Deleted => match msg.batch.column_by_name("_id") {
                Some(c) => match c.as_any().downcast_ref::<StringArray>() {
                    Some(ids) => self.delete(ids),
                    None => Err(Error::Protocol(
                        "a Deleted batch's _id is not a string".into(),
                    )),
                },
                None => Ok(()),
            },
            _ => Ok(()),
        }
    }

    fn push_rows(&self, batch: RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let mut st = self.state.lock();
        // The table stage sends an update as a delete, then the row again.
        let updated = !st.deleted.is_empty()
            && batch.column_by_name("_id").is_some_and(|c| {
                let c = c.as_string::<i32>();
                (0..c.len()).any(|i| !c.is_null(i) && st.deleted.contains(c.value(i)))
            });
        if updated {
            if let Some(c) = batch.column_by_name("_id") {
                let c = c.as_string::<i32>();
                for i in 0..c.len() {
                    if !c.is_null(i) {
                        st.deleted.remove(c.value(i));
                    }
                }
            }
            self.insert_at_positions(&mut st, batch)?;
        } else {
            st.deleted.clear();
            self.append(&mut st, batch)?;
        }
        drop(st);
        self.grew.notify_waiters();
        Ok(())
    }

    /// Removes the rows with these `_id`s (deleted from a live input); readers see an edit
    /// epoch.
    pub fn delete(&self, ids: &StringArray) -> Result<()> {
        let ids: HashSet<&str> = (0..ids.len())
            .filter(|i| !ids.is_null(*i))
            .map(|i| ids.value(i))
            .collect();
        if ids.is_empty() {
            return Ok(());
        }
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
        let mut st = self.state.lock();
        let mut first = None;
        for start in st.live_starts() {
            let b = read_at(&mut st, start)?;
            if let Some(i) = gone(&b).iter().position(|g| *g) {
                first = Some(start + i as u64);
                break;
            }
        }
        let Some(mut first) = first else {
            if st.evicted.is_none() {
                return Ok(());
            }
            let mut missing: Vec<&str> = ids.iter().copied().collect();
            missing.sort_unstable();
            st.deleted.extend(missing.iter().map(|s| (*s).to_string()));
            let touched = RecordBatch::try_from_iter([(
                "_id",
                Arc::new(StringArray::from(missing)) as ArrayRef,
            )])
            .map_err(Error::storage)?;
            self.edited(&mut st, 0, touched);
            drop(st);
            self.grew.notify_waiters();
            return Ok(());
        };
        let mut removed = HashSet::new();
        let mut touched = Vec::new();
        self.rebuild(&mut st, |b, _| {
            let g = gone(&b);
            let hit = arrow::array::BooleanArray::from(g.clone());
            touched.push(arrow::compute::filter_record_batch(&b, &hit).map_err(Error::storage)?);
            if let Some(c) = b.column_by_name("_id") {
                let c = c.as_string::<i32>();
                for (i, _) in g.iter().enumerate().filter(|(_, g)| **g) {
                    removed.insert(c.value(i).to_string());
                }
            }
            let keep = arrow::array::BooleanArray::from(g.iter().map(|g| !g).collect::<Vec<_>>());
            Ok(vec![
                arrow::compute::filter_record_batch(&b, &keep).map_err(Error::storage)?,
            ])
        })?;
        if st.evicted.is_some() {
            let missing: Vec<&str> = ids
                .iter()
                .copied()
                .filter(|id| !removed.contains(*id))
                .collect();
            if !missing.is_empty() {
                first = 0;
                st.deleted.extend(missing.into_iter().map(str::to_string));
            }
        }
        st.deleted.extend(removed);
        let touched = arrow::compute::concat_batches(&touched[0].schema(), &touched)
            .map_err(Error::storage)?;
        self.edited(&mut st, first, touched);
        drop(st);
        self.grew.notify_waiters();
        Ok(())
    }

    /// No more rows: readers at the end get `None`, waiters `false`.
    pub fn close(&self) {
        self.state.lock().closed = true;
        self.grew.notify_waiters();
    }

    /// Up to `max_rows` rows from offset `from` (within one stored batch); None when there
    /// are none yet. Rows below the evicted prefix are read from the committed fragments:
    /// `VersionGone("evicted: read version <v>")`.
    pub fn read(&self, from: u64, max_rows: usize) -> Result<Option<RecordBatch>> {
        let mut st = self.state.lock();
        if from >= st.rows {
            return Ok(None);
        }
        let b = read_at(&mut st, from)?;
        let n = b.num_rows().min(max_rows.max(1));
        Ok(Some(b.slice(0, n)))
    }

    /// Waits until rows beyond `pos` exist (true) or the log closed without them (false).
    pub async fn wait_beyond(&self, pos: u64) -> bool {
        loop {
            let notified = self.grew.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let st = self.state.lock();
                if st.rows > pos {
                    return true;
                }
                if st.closed {
                    return false;
                }
            }
            notified.await;
        }
    }

    /// What the rewrites after `epoch` changed; an empty `Changed` when nothing did.
    pub fn changed_since(&self, epoch: u64) -> Changed {
        let st = self.state.lock();
        let after: Vec<&Edit> = st.edits.iter().filter(|e| e.epoch > epoch).collect();
        match after.iter().map(|e| e.first).min() {
            Some(first) => Changed {
                first,
                rows: after.iter().map(|e| e.rows.clone()).collect(),
            },
            None => Changed::default(),
        }
    }

    /// The order of the rows pushed so far: `Arrival` once a row came before one pushed
    /// earlier (rows of several producers, or of a scan out of table order).
    pub fn order(&self) -> ReadOrder {
        self.state.lock().order
    }

    /// Evicts the leading segments whose rows' first `_pos` elements all lie in one range of
    /// this table among the ranges committed so far; later reads of them come from
    /// `version`'s fragments (spec 4.4).
    pub fn committed(&self, ranges: &[ProducerRange], version: u64) {
        let mut st = self.state.lock();
        st.committed
            .extend(ranges.iter().filter(|r| r.table == self.table).cloned());
        let mut end = None;
        for i in 0..st.segments.len() {
            if matches!(st.segments[i].place, Place::Committed) {
                continue;
            }
            let (lo, hi) = st.segments[i].first_pos;
            let covered = lo <= hi && st.committed.iter().any(|r| r.lo <= lo && hi < r.hi);
            if !covered {
                break;
            }
            let seg = &mut st.segments[i];
            let was_memory = matches!(seg.place, Place::Memory(_));
            seg.place = Place::Committed;
            let (rows, bytes) = (seg.rows, seg.bytes);
            end = Some(seg.start + seg.rows);
            if was_memory {
                self.holder.release(bytes);
                st.in_memory -= 1;
                st.mem_rows -= rows as usize;
                st.mem_bytes -= bytes;
            }
        }
        if let Some(end) = end {
            st.evicted = Some((end, version));
        }
    }

    /// (rows evicted from the start, version to read them at).
    pub fn evicted(&self) -> Option<(u64, u64)> {
        self.state.lock().evicted
    }

    /// The epoch, which changes on every rewrite.
    pub fn epochs(&self) -> watch::Receiver<u64> {
        self.epoch.subscribe()
    }

    /// The `_pos` of the row at `offset`.
    pub fn pos_at(&self, offset: u64) -> Result<Option<Vec<u64>>> {
        let mut st = self.state.lock();
        if offset >= st.rows {
            return Ok(None);
        }
        Ok(positions(&read_at(&mut st, offset)?).into_iter().next())
    }

    /// Rows whose `_pos` is at most `pos`: where a reader that had read through `pos` goes
    /// on after a rewrite. Evicted rows come before every row still in the log.
    pub fn rows_through(&self, pos: &[u64]) -> Result<u64> {
        let mut st = self.state.lock();
        let mut n: u64 = st
            .segments
            .iter()
            .filter(|s| matches!(s.place, Place::Committed))
            .map(|s| s.rows)
            .sum();
        for start in st.live_starts() {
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

    pub fn rows(&self) -> u64 {
        self.state.lock().rows
    }

    pub fn is_closed(&self) -> bool {
        self.state.lock().closed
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

    /// Rewrites the log segment by segment through `f` (a batch and its offset), into fresh
    /// segments and a fresh spill file: memory stays within the bound. Evicted segments stay
    /// as they are. `f` takes the offset and may keep state (an insert needs both), so it is
    /// `FnMut(RecordBatch, u64)`.
    fn rebuild(
        &self,
        st: &mut State,
        mut f: impl FnMut(RecordBatch, u64) -> Result<Vec<RecordBatch>>,
    ) -> Result<()> {
        let order = st.order;
        let mut old = std::mem::replace(st, State::empty(order));
        st.closed = old.closed;
        st.deleted = std::mem::take(&mut old.deleted);
        st.edits = std::mem::take(&mut old.edits);
        st.committed = std::mem::take(&mut old.committed);
        st.evicted = old.evicted;
        self.forget(&old);
        for seg in &old.segments {
            if matches!(seg.place, Place::Committed) {
                st.segments.push(Segment {
                    start: seg.start,
                    rows: seg.rows,
                    bytes: seg.bytes,
                    place: Place::Committed,
                    first_pos: seg.first_pos,
                });
                st.rows = seg.start + seg.rows;
            }
        }
        for start in old.live_starts() {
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
        let firsts: Vec<u64> = positions(&batch)
            .iter()
            .filter_map(|p| p.first().copied())
            .collect();
        let first_pos = match (firsts.iter().min(), firsts.iter().max()) {
            (Some(lo), Some(hi)) => (*lo, *hi),
            _ => (1, 0),
        };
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
            place: Place::Memory(vec![batch]),
            first_pos,
        });
        st.rows += rows;
        st.in_memory += 1;
        st.mem_rows += rows as usize;
        st.mem_bytes += bytes;
        Ok(())
    }

    /// Gives back the memory of a state being replaced.
    fn forget(&self, st: &State) {
        for seg in &st.segments {
            if matches!(seg.place, Place::Memory(_)) {
                self.holder.release(seg.bytes);
            }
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

/// The batches of a segment in memory as one batch.
fn joined(batches: &[RecordBatch]) -> Result<RecordBatch> {
    match batches {
        [one] => Ok(one.clone()),
        _ => arrow::compute::concat_batches(&batches[0].schema(), batches).map_err(Error::storage),
    }
}

/// Spills the oldest batch in memory; the bytes it frees.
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
    let Place::Memory(batches) = &st.segments[i].place else {
        unreachable!()
    };
    let mut bytes = Vec::new();
    {
        let mut w =
            StreamWriter::try_new(&mut bytes, &batches[0].schema()).map_err(Error::storage)?;
        for b in batches {
            w.write(b).map_err(Error::storage)?;
        }
        w.finish().map_err(Error::storage)?;
    }
    let offset = st.file_len;
    let file = st.file.as_mut().expect("a spill file was just made");
    file.seek(SeekFrom::Start(offset))?;
    file.write_all(&bytes)?;
    st.file_len += bytes.len() as u64;
    st.segments[i].place = Place::Disk {
        offset,
        len: bytes.len() as u64,
    };
    st.in_memory -= 1;
    st.mem_rows -= st.segments[i].rows as usize;
    st.mem_bytes -= st.segments[i].bytes;
    Ok(st.segments[i].bytes)
}

/// The rows of the segment holding `offset`, from `offset` to the segment's end.
fn read_at(st: &mut State, offset: u64) -> Result<RecordBatch> {
    let i = st.segments.partition_point(|s| s.start + s.rows <= offset);
    let seg = &st.segments[i];
    let skip = (offset - seg.start) as usize;
    let batch = match &seg.place {
        Place::Memory(b) => joined(b)?,
        Place::Committed => {
            let v = st.evicted.map_or(0, |(_, v)| v);
            return Err(Error::VersionGone(format!("evicted: read version {v}")));
        }
        Place::Disk { offset: at, len } => {
            let (at, len) = (*at, *len);
            let file = st.file.as_mut().expect("spilled segments have a file");
            file.seek(SeekFrom::Start(at))?;
            let mut buf = vec![0u8; len as usize];
            file.read_exact(&mut buf)?;
            let r =
                StreamReader::try_new(std::io::Cursor::new(buf), None).map_err(Error::storage)?;
            let batches: Vec<RecordBatch> = r
                .collect::<std::result::Result<_, _>>()
                .map_err(Error::storage)?;
            if batches.is_empty() {
                return Err(Error::Storage("empty live log segment".into()));
            }
            joined(&batches)?
        }
    };
    Ok(batch.slice(skip, batch.num_rows() - skip))
}

#[cfg(test)]
mod tests {
    use arrow::array::Int64Array;

    use super::*;

    fn fresh(batch: RecordBatch) -> Msg {
        Msg {
            batch,
            kind: RowKind::Fresh,
            fragment: None,
        }
    }

    fn ids_of(ids: &[&str]) -> StringArray {
        StringArray::from(ids.to_vec())
    }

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

    fn all(log: &LiveLog, from: u64) -> Vec<i64> {
        let mut got = Vec::new();
        let mut off = from;
        while let Some(b) = log.read(off, usize::MAX).unwrap() {
            off += b.num_rows() as u64;
            got.extend(values(&b));
        }
        got
    }

    #[test]
    fn a_row_before_one_pushed_earlier_makes_the_log_arrival_order() {
        let log = LiveLog::new("t", &Budget::new(1 << 20));
        log.push(&fresh(at(&[[1, 0], [1, 1]]))).unwrap();
        log.push(&fresh(at(&[[2, 0]]))).unwrap();
        assert_eq!(log.order(), ReadOrder::Table);
        log.push(&fresh(at(&[[1, 2]]))).unwrap();
        assert_eq!(log.order(), ReadOrder::Arrival);
        log.push(&fresh(at(&[[3, 0]]))).unwrap();
        assert_eq!(log.order(), ReadOrder::Arrival);
    }

    #[test]
    fn readers_read_any_offset_after_spilling() {
        // Room for two batches of 3 rows: the newest and one more.
        let log = LiveLog::new("t", &Budget::new(2 * batch(0, 3).get_array_memory_size()));
        for i in 0..10 {
            log.push(&fresh(batch(i * 3, 3))).unwrap();
        }
        log.close();
        assert_eq!(log.state.lock().in_memory, 2);
        assert_eq!(all(&log, 4), (4..30).collect::<Vec<_>>());
        assert_eq!(
            log.read(0, 2).unwrap().unwrap().num_rows(),
            2,
            "max_rows caps a read"
        );
    }

    #[test]
    fn a_log_keeps_at_most_its_window_in_memory_whatever_the_budget() {
        let budget = Budget::new(1 << 40);
        let log = LiveLog::new("t", &budget);
        let rows = 1 << 20;
        for i in 0..16 {
            log.push(&fresh(batch(i * rows, rows))).unwrap();
        }
        assert!(
            budget.used() <= STORED_WINDOW,
            "{} bytes held",
            budget.used()
        );
        assert!(log.state.lock().file.is_some(), "the rest spilled");
        let first = log.read(0, usize::MAX).unwrap().unwrap();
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
                Arc::new(StringArray::from(
                    ids.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
                )) as ArrayRef,
            ),
            ("_pos", Arc::new(pos.finish()) as ArrayRef),
        ])
        .unwrap()
    }

    fn ids(log: &LiveLog) -> Vec<String> {
        let mut out = Vec::new();
        while let Some(b) = log.read(out.len() as u64, usize::MAX).unwrap() {
            let c = b.column_by_name("_id").unwrap().as_string::<i32>();
            out.extend((0..b.num_rows()).map(|i| c.value(i).to_string()));
        }
        out
    }

    #[test]
    fn edits_rewrite_the_log_and_name_the_first_offset_changed() {
        let log = LiveLog::new(
            "t",
            &Budget::new(2 * rows_at(&[("a", 0)]).get_array_memory_size()),
        );
        log.push(&fresh(rows_at(&[("a", 0), ("b", 1)]))).unwrap();
        log.push(&fresh(rows_at(&[("c", 2), ("d", 3)]))).unwrap();
        let epoch = *log.epochs().borrow();
        log.delete(&ids_of(&["x"])).unwrap();
        assert!(
            log.changed_since(epoch).rows.is_empty(),
            "a row never read changes nothing"
        );
        log.push(&Msg {
            batch: rows_at(&[("b", 1)]),
            kind: RowKind::Deleted,
            fragment: None,
        })
        .unwrap();
        let c = log.changed_since(epoch);
        assert_eq!(c.first, 1);
        assert_eq!(
            c.rows.iter().map(|b| b.num_rows()).sum::<usize>(),
            1,
            "the deleted row"
        );
        let e2 = *log.epochs().borrow();
        // An updated row comes back at its position.
        log.push(&fresh(rows_at(&[("b", 1)]))).unwrap();
        let c = log.changed_since(e2);
        assert_eq!(
            (c.first, c.rows[0].num_rows()),
            (1, 1),
            "the row written back"
        );
        log.push(&fresh(rows_at(&[("e", 4)]))).unwrap();
        log.close();
        assert_eq!(ids(&log), ["a", "b", "c", "d", "e"]);
    }

    #[test]
    fn a_reader_finds_its_place_again_after_a_rewrite() {
        let log = LiveLog::new(
            "t",
            &Budget::new(2 * rows_at(&[("a", 0)]).get_array_memory_size()),
        );
        log.push(&fresh(rows_at(&[("a", 0), ("b", 1)]))).unwrap();
        log.push(&fresh(rows_at(&[("c", 2), ("d", 3)]))).unwrap();
        let last = log.pos_at(2).unwrap().unwrap(); // read through "c"
        log.delete(&ids_of(&["a"])).unwrap();
        log.push(&fresh(rows_at(&[("e", 4)]))).unwrap();
        let at = log.rows_through(&last).unwrap();
        assert_eq!(at, 2, "b and c are before it now");
        assert_eq!(log.pos_at(at).unwrap(), Some(vec![3]));
    }

    #[test]
    fn rewriting_a_spilled_log_stays_within_the_budget() {
        let budget = Budget::new(4 * rows_at(&[("a", 0)]).get_array_memory_size());
        let log = LiveLog::new("t", &budget);
        for i in 0..50u64 {
            let id = format!("r{i:02}");
            log.push(&fresh(rows_at(&[(id.as_str(), i)]))).unwrap();
        }
        log.delete(&ids_of(&["r10"])).unwrap();
        assert!(budget.used() <= budget.limit());
        log.push(&fresh(rows_at(&[("r10", 10)]))).unwrap();
        assert!(budget.used() <= budget.limit());
        log.close();
        let want: Vec<String> = (0..50).map(|i| format!("r{i:02}")).collect();
        assert_eq!(ids(&log), want);
    }

    #[tokio::test]
    async fn a_reader_waits_for_rows() {
        let log = Arc::new(LiveLog::new("t", &Budget::new(1 << 20)));
        let waiter = {
            let log = log.clone();
            tokio::spawn(async move { log.wait_beyond(0).await })
        };
        log.push(&fresh(batch(7, 1))).unwrap();
        assert!(waiter.await.unwrap());
        assert_eq!(values(&log.read(0, 10).unwrap().unwrap()), vec![7]);
        log.close();
        assert!(!log.wait_beyond(1).await, "closed without more rows");
        assert!(log.read(1, 10).unwrap().is_none());
    }

    #[test]
    fn committed_segments_are_evicted_and_read_from_the_version() {
        let log = LiveLog::new("t", &Budget::new(1 << 20));
        log.push(&fresh(rows_at(&[("a", 0), ("b", 1)]))).unwrap();
        log.push(&fresh(rows_at(&[("c", 5)]))).unwrap();
        let range = |table: &str, lo, hi| ProducerRange {
            table: table.into(),
            producer: "p".into(),
            lo,
            hi,
        };
        log.committed(&[range("other", 0, 10)], 3);
        assert_eq!(log.evicted(), None, "another table's notice evicts nothing");
        log.committed(&[range("t", 0, 2)], 4);
        assert_eq!(log.evicted(), Some((2, 4)));
        assert!(matches!(log.read(0, 10), Err(Error::VersionGone(_))));
        assert_eq!(ids_from(&log, 2), ["c"]);
    }

    fn ids_from(log: &LiveLog, from: u64) -> Vec<String> {
        let b = log.read(from, usize::MAX).unwrap().unwrap();
        let c = b.column_by_name("_id").unwrap().as_string::<i32>();
        (0..b.num_rows()).map(|i| c.value(i).to_string()).collect()
    }

    #[test]
    fn rows_after_the_evicted_prefix_stay_readable() {
        let log = LiveLog::new("t", &Budget::new(1 << 20));
        log.push(&fresh(rows_at(&[("a", 0)]))).unwrap();
        log.push(&fresh(rows_at(&[("c", 5)]))).unwrap();
        log.committed(
            &[ProducerRange {
                table: "t".into(),
                producer: "p".into(),
                lo: 0,
                hi: 1,
            }],
            2,
        );
        assert_eq!(ids_from(&log, 1), ["c"]);
    }

    #[test]
    fn consecutive_deletes_accumulate_for_subsequent_updates() {
        let log = LiveLog::new("t", &Budget::new(1 << 20));
        log.push(&fresh(rows_at(&[("a", 0), ("b", 1), ("c", 2), ("d", 3)])))
            .unwrap();
        log.delete(&ids_of(&["b"])).unwrap();
        log.delete(&ids_of(&["c"])).unwrap();
        assert_eq!(ids(&log), ["a", "d"]);
        // Both updated rows return to their original positions.
        log.push(&fresh(rows_at(&[("b", 1)]))).unwrap();
        log.push(&fresh(rows_at(&[("c", 2)]))).unwrap();
        log.close();
        assert_eq!(ids(&log), ["a", "b", "c", "d"]);
    }

    #[test]
    fn deleting_evicted_ids_bumps_epoch_and_records_edit() {
        let log = LiveLog::new("t", &Budget::new(1 << 20));
        log.push(&fresh(rows_at(&[("a", 0), ("b", 1)]))).unwrap();
        log.push(&fresh(rows_at(&[("c", 5), ("d", 6)]))).unwrap();
        log.committed(
            &[ProducerRange {
                table: "t".into(),
                producer: "p".into(),
                lo: 0,
                hi: 2,
            }],
            4,
        );
        let e0 = *log.epochs().borrow();
        log.delete(&ids_of(&["a"])).unwrap();
        let e1 = *log.epochs().borrow();
        assert!(e1 > e0, "deleting an evicted id must bump epoch");
        let changed = log.changed_since(e0);
        assert_eq!(changed.first, 0);
        assert_eq!(
            changed.rows.iter().map(|b| b.num_rows()).sum::<usize>(),
            1,
            "evicted delete records touched id"
        );
        // Deleting a mix of evicted and live ids sets first=0 and removes the live row.
        log.delete(&ids_of(&["b", "c"])).unwrap();
        let e2 = *log.epochs().borrow();
        assert!(e2 > e1);
        let changed2 = log.changed_since(e1);
        assert_eq!(changed2.first, 0);
        assert!(!changed2.rows.is_empty());
        assert_eq!(ids_from(&log, 2), ["d"]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wait_beyond_does_not_lose_concurrent_wakeups() {
        for _ in 0..200 {
            let log = Arc::new(LiveLog::new("t", &Budget::new(1 << 20)));
            let w = log.clone();
            let waiter = tokio::spawn(async move { w.wait_beyond(0).await });
            let p = log.clone();
            let pusher = tokio::spawn(async move {
                p.push(&fresh(batch(1, 1))).unwrap();
            });
            let got = tokio::time::timeout(std::time::Duration::from_secs(5), waiter)
                .await
                .expect("wait_beyond must not deadlock on concurrent push")
                .unwrap();
            pusher.await.unwrap();
            assert!(got);
        }
    }
}
