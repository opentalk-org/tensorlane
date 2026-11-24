//! Edges between stages, drawing on the node's memory budget (`fg_core::Budget`, design
//! §7). Each edge keeps the next `FLOOR_BATCHES` batches at its read head in memory whatever
//! their size; the rest it takes from the budget while there is room, a stored edge up to
//! `STORED_WINDOW` bytes.
//!
//! - A stored edge never blocks its producer: past the budget it writes the batches that
//!   will be read last (each new batch at its tail) to a local Arrow IPC file, and the
//!   reader reads them back in order, the next spilled batch ahead of time.
//! - A `store=False` edge blocks its sender when the budget has no room past its floor.
//!   The stall travels upstream until it reaches a stored step.
//!
//! No cycle of stages can deadlock on memory: every edge can always take its floor, so a
//! reader that runs always gets a batch, and only `store=False` edges ever wait. A cycle made
//! only of `store=False` edges does not exist: feedback loops close through live logs and
//! stored tables.

use std::collections::VecDeque;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::sync::{Arc, Mutex};

use arrow::array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use fg_core::{Budget, Error, FLOOR_BATCHES, Holder, Result, STORED_WINDOW};
use tokio::sync::Notify;

/// One message: a batch of rows in table order.
#[derive(Clone, Debug)]
pub struct Msg {
    pub batch: RecordBatch,
    pub kind: Kind,
}

/// What a message's rows are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// Rows written or changed now.
    Fresh,
    /// Rows replayed from committed data (cache hits): derived stored outputs need no
    /// rewrite.
    Replayed,
    /// Rows gone from a live input (their `_id`s, or their full rows): readers drop what
    /// they derived from them.
    Deleted,
}

impl Kind {
    pub fn is_deleted(self) -> bool {
        self == Kind::Deleted
    }

    /// Rows that are not replays: written now, or deleted.
    pub fn is_fresh(self) -> bool {
        self != Kind::Replayed
    }

    pub(crate) fn to_byte(self) -> u8 {
        match self {
            Kind::Replayed => 0,
            Kind::Fresh => 1,
            Kind::Deleted => 2,
        }
    }

    pub(crate) fn from_byte(b: u8) -> Kind {
        match b {
            0 => Kind::Replayed,
            1 => Kind::Fresh,
            _ => Kind::Deleted,
        }
    }
}

impl Msg {
    pub fn rows(batch: RecordBatch, fresh: bool) -> Msg {
        let kind = if fresh { Kind::Fresh } else { Kind::Replayed };
        Msg { batch, kind }
    }

    /// Rows gone from a live input, as their full rows: a reader that derives its own `_id`
    /// from them (a view selecting another `_id`) finds which of its rows go.
    pub fn deleted_rows(batch: RecordBatch) -> Msg {
        Msg {
            batch,
            kind: Kind::Deleted,
        }
    }

    /// Rows gone from a live input: a batch of their `_id`s.
    pub fn deleted(ids: Vec<String>) -> Msg {
        let batch = RecordBatch::try_from_iter([(
            "_id",
            Arc::new(arrow::array::StringArray::from(ids)) as arrow::array::ArrayRef,
        )])
        .expect("one string column");
        Msg {
            batch,
            kind: Kind::Deleted,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EdgeKind {
    Stored,
    Bounded,
}

/// Where a queued batch is.
enum Place {
    Memory(Msg),
    Disk {
        at: u64,
        len: u64,
    },
    /// Being read back from the spill file.
    Loading,
}

struct Slot {
    place: Place,
    bytes: usize,
}

struct State {
    queue: VecDeque<Slot>,
    /// The sequence number of `queue[0]`.
    front: u64,
    file: Option<Arc<File>>,
    file_len: u64,
    /// Read-backs running.
    loading: usize,
    senders: usize,
}

struct Inner {
    kind: EdgeKind,
    holder: Holder,
    state: Mutex<State>,
    readable: Notify,
}

pub struct Sender {
    inner: Arc<Inner>,
    /// The reader needs rows in table order (a streaming call); a per-row reader takes them
    /// as they finish.
    ordered: bool,
}

pub struct Receiver {
    inner: Arc<Inner>,
    /// A message `recv_batch` took but could not join; it is the next one delivered.
    held: Option<Msg>,
}

pub fn edge(kind: EdgeKind, budget: &Budget) -> (Sender, Receiver) {
    let inner = Arc::new(Inner {
        kind,
        holder: match kind {
            EdgeKind::Stored => budget.holder_within(STORED_WINDOW),
            EdgeKind::Bounded => budget.holder(),
        },
        state: Mutex::new(State {
            queue: VecDeque::new(),
            front: 0,
            file: None,
            file_len: 0,
            loading: 0,
            senders: 1,
        }),
        readable: Notify::new(),
    });
    (
        Sender {
            inner: inner.clone(),
            ordered: false,
        },
        Receiver { inner, held: None },
    )
}

impl Clone for Sender {
    fn clone(&self) -> Self {
        self.inner.state.lock().unwrap().senders += 1;
        Sender {
            inner: self.inner.clone(),
            ordered: self.ordered,
        }
    }
}

impl Drop for Sender {
    fn drop(&mut self) {
        self.inner.state.lock().unwrap().senders -= 1;
        self.inner.readable.notify_waiters();
        self.inner.readable.notify_one();
    }
}

fn encode(msg: &Msg) -> Result<Vec<u8>> {
    let mut body = vec![msg.kind.to_byte()];
    {
        let mut w =
            StreamWriter::try_new(&mut body, &msg.batch.schema()).map_err(Error::storage)?;
        w.write(&msg.batch).map_err(Error::storage)?;
        w.finish().map_err(Error::storage)?;
    }
    Ok(body)
}

fn decode(bytes: Vec<u8>) -> Result<Msg> {
    let flags = bytes[0];
    let mut sr =
        StreamReader::try_new(std::io::Cursor::new(&bytes[1..]), None).map_err(Error::storage)?;
    let batch = sr
        .next()
        .ok_or_else(|| Error::Storage("empty spill record".into()))?
        .map_err(Error::storage)?;
    Ok(Msg {
        batch,
        kind: Kind::from_byte(flags),
    })
}

impl Sender {
    pub fn into_ordered(mut self) -> Sender {
        self.ordered = true;
        self
    }

    pub fn is_ordered(&self) -> bool {
        self.ordered
    }

    pub async fn send(&self, msg: Msg) -> Result<()> {
        let bytes = msg.batch.get_array_memory_size();
        let inner = &self.inner;
        loop {
            let room = inner.holder.room();
            {
                let mut st = inner.state.lock().unwrap();
                let in_memory = if st.queue.len() < FLOOR_BATCHES {
                    inner.holder.take_floor(bytes);
                    true
                } else {
                    inner.holder.try_take(bytes)
                };
                if in_memory {
                    st.queue.push_back(Slot {
                        place: Place::Memory(msg),
                        bytes,
                    });
                    drop(st);
                    inner.readable.notify_one();
                    return Ok(());
                }
                if inner.kind == EdgeKind::Stored {
                    // The new batch is read last: it goes to disk.
                    if st.file.is_none() {
                        st.file = Some(Arc::new(tempfile::tempfile()?));
                    }
                    let body = encode(&msg)?;
                    let at = st.file_len;
                    st.file.as_ref().unwrap().write_all_at(&body, at)?;
                    st.file_len += body.len() as u64;
                    st.queue.push_back(Slot {
                        place: Place::Disk {
                            at,
                            len: body.len() as u64,
                        },
                        bytes,
                    });
                    drop(st);
                    inner.readable.notify_one();
                    return Ok(());
                }
            }
            room.await;
        }
    }
}

impl Inner {
    /// Take the head batch if it is in memory, and read back the next spilled batch ahead of
    /// the reader. `Err(true)`: the edge is drained and closed.
    fn take(self: &Arc<Self>) -> Result<std::result::Result<Msg, bool>> {
        let mut st = self.state.lock().unwrap();
        let out = match st.queue.front().map(|s| &s.place) {
            Some(Place::Memory(_)) => {
                let slot = st.queue.pop_front().unwrap();
                st.front += 1;
                self.holder.release(slot.bytes);
                let Place::Memory(m) = slot.place else {
                    unreachable!()
                };
                Ok(m)
            }
            _ => Err(st.queue.is_empty() && st.senders == 0),
        };
        if st.queue.is_empty() && st.loading == 0 {
            st.file = None;
            st.file_len = 0;
        }
        // The head, and the batch after it, come back from disk ahead of the reader.
        for i in 0..st.queue.len().min(2) {
            if let Place::Disk { at, len } = st.queue[i].place {
                st.queue[i].place = Place::Loading;
                st.loading += 1;
                let seq = st.front + i as u64;
                let file = st.file.clone().expect("a spilled batch has a file");
                let me = self.clone();
                tokio::spawn(async move {
                    let read = tokio::task::spawn_blocking(move || -> Result<Msg> {
                        let mut buf = vec![0u8; len as usize];
                        file.read_exact_at(&mut buf, at)?;
                        decode(buf)
                    })
                    .await
                    .map_err(Error::worker)
                    .and_then(|r| r);
                    let mut st = me.state.lock().unwrap();
                    st.loading -= 1;
                    let i = (seq - st.front) as usize;
                    let slot = &mut st.queue[i];
                    match read {
                        Ok(m) => {
                            // Read-backs are floor batches: the reader is about to take them.
                            me.holder.take_floor(slot.bytes);
                            slot.place = Place::Memory(m);
                        }
                        Err(e) => {
                            tracing::warn!("edge read-back: {e}");
                            slot.place = Place::Disk { at, len };
                        }
                    }
                    drop(st);
                    me.readable.notify_waiters();
                    me.readable.notify_one();
                });
            }
        }
        Ok(out)
    }
}

impl Receiver {
    /// The next message, or `None` once every sender is gone and the edge is drained.
    pub async fn recv(&mut self) -> Result<Option<Msg>> {
        if let Some(m) = self.held.take() {
            return Ok(Some(m));
        }
        loop {
            let notified = self.inner.readable.notified();
            match self.inner.take()? {
                Ok(m) => return Ok(Some(m)),
                Err(true) => return Ok(None),
                Err(false) => notified.await,
            }
        }
    }

    /// The next message already queued and in memory, without waiting.
    fn try_next(&mut self) -> Result<Option<Msg>> {
        if let Some(m) = self.held.take() {
            return Ok(Some(m));
        }
        Ok(self.inner.take()?.ok())
    }

    /// The next message, with the row messages queued right behind it appended (same
    /// schema and freshness, up to `max_rows` rows): a stage fed one row at a time (live
    /// producers, loop players) still processes batches. Order is kept.
    pub async fn recv_batch(&mut self, max_rows: usize) -> Result<Option<Msg>> {
        let Some(first) = self.recv().await? else {
            return Ok(None);
        };
        if first.kind.is_deleted() {
            return Ok(Some(first));
        }
        let mut parts = vec![first.batch];
        let mut rows = parts[0].num_rows();
        let mut bytes = parts[0].get_array_memory_size();
        // Only small batches are joined: joining copies, and large buffers (tensors handed
        // over in shared memory) go on as they are.
        while rows < max_rows && bytes < COALESCE_MAX_BYTES {
            let Some(next) = self.try_next()? else { break };
            if next.kind.is_deleted()
                || next.kind.is_fresh() != first.kind.is_fresh()
                || next.batch.schema() != parts[0].schema()
                || rows + next.batch.num_rows() > max_rows
            {
                self.held = Some(next);
                break;
            }
            rows += next.batch.num_rows();
            bytes += next.batch.get_array_memory_size();
            parts.push(next.batch);
        }
        if parts.len() == 1 {
            return Ok(Some(Msg::rows(parts.pop().unwrap(), first.kind.is_fresh())));
        }
        let batch = arrow::compute::concat_batches(&parts[0].schema(), &parts)
            .map_err(fg_core::Error::storage)?;
        Ok(Some(Msg::rows(batch, first.kind.is_fresh())))
    }
}

/// Batches are joined in `recv_batch` until they hold this many bytes.
const COALESCE_MAX_BYTES: usize = 1 << 20;

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use arrow::array::{ArrayRef, Int64Array};

    use super::*;

    fn big(mb: usize) -> Msg {
        Msg::rows(
            RecordBatch::try_from_iter([(
                "x",
                Arc::new(Int64Array::from(vec![7i64; mb << 17])) as ArrayRef,
            )])
            .unwrap(),
            true,
        )
    }

    fn msg(v: i64) -> Msg {
        Msg::rows(
            RecordBatch::try_from_iter([("x", Arc::new(Int64Array::from(vec![v])) as ArrayRef)])
                .unwrap(),
            true,
        )
    }

    fn value(m: &Msg) -> i64 {
        m.batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0)
    }

    #[tokio::test]
    async fn a_stored_edge_spills_its_tail_past_the_budget_and_reads_in_order() {
        let one = big(4).batch.get_array_memory_size();
        let budget = Budget::new(6 * one);
        let (tx, mut rx) = edge(EdgeKind::Stored, &budget);
        for i in 0..16 {
            tx.send(Msg::rows(big(4).batch, i % 2 == 0)).await.unwrap();
        }
        // 4 floor batches and 2 more fit; the rest, read last, are on disk.
        assert_eq!(budget.used(), 6 * one);
        {
            let st = tx.inner.state.lock().unwrap();
            assert!(matches!(st.queue[5].place, Place::Memory(_)));
            assert!(matches!(st.queue[6].place, Place::Disk { .. }));
        }
        drop(tx);
        let mut fresh = Vec::new();
        while let Some(m) = rx.recv().await.unwrap() {
            fresh.push(m.kind.is_fresh());
        }
        assert_eq!(fresh, (0..16).map(|i| i % 2 == 0).collect::<Vec<_>>());
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn big_batches_flow_through_memory_when_the_budget_has_room() {
        let budget = Budget::new(1 << 30);
        let (tx, mut rx) = edge(EdgeKind::Stored, &budget);
        for _ in 0..3 {
            tx.send(big(64)).await.unwrap();
        }
        assert!(
            tx.inner.state.lock().unwrap().file.is_none(),
            "nothing spilled"
        );
        drop(tx);
        for _ in 0..3 {
            assert!(rx.recv().await.unwrap().is_some());
        }
    }

    #[tokio::test]
    async fn a_stored_edge_keeps_at_most_its_window_in_memory_whatever_the_budget() {
        let budget = Budget::new(1 << 40);
        let (tx, mut rx) = edge(EdgeKind::Stored, &budget);
        for _ in 0..16 {
            tx.send(big(8)).await.unwrap();
        }
        assert!(
            budget.used() <= STORED_WINDOW,
            "{} bytes held",
            budget.used()
        );
        assert!(
            tx.inner.state.lock().unwrap().file.is_some(),
            "the rest spilled"
        );
        drop(tx);
        for _ in 0..16 {
            assert!(rx.recv().await.unwrap().is_some());
        }
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn store_false_edges_hold_four_batches_then_wait_for_room() {
        let budget = Budget::new(10);
        let (tx, mut rx) = edge(EdgeKind::Bounded, &budget);
        for i in 0..FLOOR_BATCHES as i64 {
            tx.send(msg(i)).await.unwrap();
        }
        let blocked = tokio::time::timeout(Duration::from_millis(50), tx.send(msg(9))).await;
        assert!(blocked.is_err(), "past its floor the edge waits");
        assert_eq!(value(&rx.recv().await.unwrap().unwrap()), 0);
        tx.send(msg(4)).await.unwrap();
    }

    #[tokio::test]
    async fn recv_batch_joins_queued_rows_in_order_and_stops_at_deletes() {
        let budget = Budget::new(1 << 30);
        let (tx, mut rx) = edge(EdgeKind::Stored, &budget);
        for i in 0..3 {
            tx.send(msg(i)).await.unwrap();
        }
        tx.send(Msg::deleted(vec!["a".into()])).await.unwrap();
        tx.send(msg(3)).await.unwrap();
        drop(tx);
        let first = rx.recv_batch(100).await.unwrap().unwrap();
        let xs = first
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(xs.values().to_vec(), vec![0, 1, 2]);
        assert!(rx.recv_batch(100).await.unwrap().unwrap().kind.is_deleted());
        assert_eq!(
            rx.recv_batch(100).await.unwrap().unwrap().batch.num_rows(),
            1
        );
        assert!(rx.recv_batch(100).await.unwrap().is_none());
    }
}
