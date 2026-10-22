//! Edges between stages. A stored edge never blocks its producer: past its in-memory
//! capacity it spills batches to a local Arrow IPC file and the reader drains them in order.
//! A `store=False` edge is a bounded queue: a full queue blocks the sender, and the stall
//! travels upstream until it reaches a stored step (design §7).

use std::collections::VecDeque;
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::sync::{Arc, Mutex};

use arrow::array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use fg_core::{Error, QueueBound, Result};
use tokio::sync::Notify;

/// One message: a batch of rows in table order. `fresh` is false when the rows were
/// replayed from committed data (cache hits), so derived stored outputs need no rewrite.
/// With `deleted`, the batch holds only the `_id`s of rows that are gone (a live editable
/// table's delete), and readers drop what they derived from them.
#[derive(Clone, Debug)]
pub struct Msg {
    pub batch: RecordBatch,
    pub fresh: bool,
    pub deleted: bool,
}

impl Msg {
    pub fn rows(batch: RecordBatch, fresh: bool) -> Msg {
        Msg {
            batch,
            fresh,
            deleted: false,
        }
    }

    /// Rows gone from a live input, as their full rows: a reader that derives its own `_id`
    /// from them (a view selecting another `_id`) finds which of its rows go.
    pub fn deleted_rows(batch: RecordBatch) -> Msg {
        Msg {
            batch,
            fresh: true,
            deleted: true,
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
            fresh: true,
            deleted: true,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EdgeKind {
    Stored,
    Bounded,
}

struct Spill {
    file: File,
    write_pos: u64,
    read_pos: u64,
    count: usize,
}

struct State {
    mem: VecDeque<Msg>,
    mem_rows: usize,
    mem_bytes: usize,
    spill: Option<Spill>,
    senders: usize,
}

impl State {
    fn pop(&mut self) -> Option<Msg> {
        let m = self.mem.pop_front()?;
        self.mem_rows -= m.batch.num_rows();
        self.mem_bytes -= m.batch.get_array_memory_size();
        Some(m)
    }
}

struct Inner {
    kind: EdgeKind,
    bound: QueueBound,
    state: Mutex<State>,
    readable: Notify,
    writable: Notify,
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

pub fn edge(kind: EdgeKind, bound: QueueBound) -> (Sender, Receiver) {
    let inner = Arc::new(Inner {
        kind,
        bound,
        state: Mutex::new(State {
            mem: VecDeque::new(),
            mem_rows: 0,
            mem_bytes: 0,
            spill: None,
            senders: 1,
        }),
        readable: Notify::new(),
        writable: Notify::new(),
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
    let mut body = Vec::new();
    {
        let mut w =
            StreamWriter::try_new(&mut body, &msg.batch.schema()).map_err(Error::storage)?;
        w.write(&msg.batch).map_err(Error::storage)?;
        w.finish().map_err(Error::storage)?;
    }
    let mut out = Vec::with_capacity(body.len() + 9);
    out.extend_from_slice(&(body.len() as u64).to_le_bytes());
    out.push(msg.fresh as u8 | (msg.deleted as u8) << 1);
    out.extend_from_slice(&body);
    Ok(out)
}

fn read_spilled(sp: &mut Spill) -> Result<Msg> {
    sp.file.seek(SeekFrom::Start(sp.read_pos))?;
    let mut r = BufReader::new(&sp.file);
    let mut len = [0u8; 8];
    r.read_exact(&mut len)?;
    let mut fresh = [0u8; 1];
    r.read_exact(&mut fresh)?;
    let n = u64::from_le_bytes(len) as usize;
    let mut body = vec![0u8; n];
    r.read_exact(&mut body)?;
    sp.read_pos += 9 + n as u64;
    sp.count -= 1;
    let mut sr = StreamReader::try_new(std::io::Cursor::new(body), None).map_err(Error::storage)?;
    let batch = sr
        .next()
        .ok_or_else(|| Error::Storage("empty spill record".into()))?
        .map_err(Error::storage)?;
    Ok(Msg {
        batch,
        fresh: fresh[0] & 1 != 0,
        deleted: fresh[0] & 2 != 0,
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
        loop {
            {
                let mut st = self.inner.state.lock().unwrap();
                let spilling = st.spill.as_ref().is_some_and(|s| s.count > 0);
                let (rows, bytes) = (msg.batch.num_rows(), msg.batch.get_array_memory_size());
                if !spilling
                    && self
                        .inner
                        .bound
                        .admits(st.mem_rows, st.mem_bytes, rows, bytes)
                {
                    st.mem_rows += rows;
                    st.mem_bytes += bytes;
                    st.mem.push_back(msg);
                    drop(st);
                    self.inner.readable.notify_one();
                    return Ok(());
                }
                if self.inner.kind == EdgeKind::Stored {
                    if st.spill.is_none() {
                        st.spill = Some(Spill {
                            file: tempfile::tempfile()?,
                            write_pos: 0,
                            read_pos: 0,
                            count: 0,
                        });
                    }
                    let sp = st.spill.as_mut().unwrap();
                    let bytes = encode(&msg)?;
                    sp.file.seek(SeekFrom::Start(sp.write_pos))?;
                    let mut w = BufWriter::new(&sp.file);
                    w.write_all(&bytes)?;
                    w.flush()?;
                    drop(w);
                    sp.write_pos += bytes.len() as u64;
                    sp.count += 1;
                    drop(st);
                    self.inner.readable.notify_one();
                    return Ok(());
                }
            }
            self.inner.writable.notified().await;
        }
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
            {
                let mut st = self.inner.state.lock().unwrap();
                if let Some(m) = st.pop() {
                    drop(st);
                    self.inner.writable.notify_one();
                    return Ok(Some(m));
                }
                if let Some(sp) = st.spill.as_mut()
                    && sp.count > 0
                {
                    let m = read_spilled(sp)?;
                    if sp.count == 0 {
                        st.spill = None;
                    }
                    return Ok(Some(m));
                }
                if st.senders == 0 {
                    return Ok(None);
                }
            }
            notified.await;
        }
    }
}

impl Receiver {
    /// The next message already queued (in memory or spilled), without waiting.
    fn try_next(&mut self) -> Result<Option<Msg>> {
        if let Some(m) = self.held.take() {
            return Ok(Some(m));
        }
        let mut st = self.inner.state.lock().unwrap();
        if let Some(m) = st.pop() {
            drop(st);
            self.inner.writable.notify_one();
            return Ok(Some(m));
        }
        if let Some(sp) = st.spill.as_mut()
            && sp.count > 0
        {
            let m = read_spilled(sp)?;
            if sp.count == 0 {
                st.spill = None;
            }
            return Ok(Some(m));
        }
        Ok(None)
    }

    /// The next message, with the row messages queued right behind it appended (same
    /// schema and freshness, up to `max_rows` rows): a stage fed one row at a time (live
    /// producers, loop players) still processes batches. Order is kept.
    pub async fn recv_batch(&mut self, max_rows: usize) -> Result<Option<Msg>> {
        let Some(first) = self.recv().await? else {
            return Ok(None);
        };
        if first.deleted {
            return Ok(Some(first));
        }
        let mut parts = vec![first.batch];
        let mut rows = parts[0].num_rows();
        let mut bytes = parts[0].get_array_memory_size();
        // Only small batches are joined: joining copies, and large buffers (tensors handed
        // over in shared memory) go on as they are.
        while rows < max_rows && bytes < COALESCE_MAX_BYTES {
            let Some(next) = self.try_next()? else { break };
            if next.deleted
                || next.fresh != first.fresh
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
            return Ok(Some(Msg::rows(parts.pop().unwrap(), first.fresh)));
        }
        let batch = arrow::compute::concat_batches(&parts[0].schema(), &parts)
            .map_err(fg_core::Error::storage)?;
        Ok(Some(Msg::rows(batch, first.fresh)))
    }
}

/// Batches are joined in `recv_batch` until they hold this many bytes.
const COALESCE_MAX_BYTES: usize = 1 << 20;

/// Deliver one message to every reader of an output.
pub async fn broadcast(outs: &[Sender], msg: Msg) -> Result<()> {
    for o in outs {
        o.send(msg.clone()).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array};

    use super::*;

    fn rows(n: usize) -> QueueBound {
        QueueBound {
            rows: n,
            bytes: usize::MAX,
        }
    }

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

    #[tokio::test]
    async fn bytes_bound_memory_whatever_the_row_count() {
        let bound = QueueBound {
            rows: 1 << 30,
            bytes: 8 << 20,
        };
        // Stored: 16 batches of 4 MB; what exceeds 8 MB spills.
        let (tx, mut rx) = edge(EdgeKind::Stored, bound);
        for _ in 0..16 {
            tx.send(big(4)).await.unwrap();
        }
        {
            let st = tx.inner.state.lock().unwrap();
            assert!(st.mem_bytes <= 8 << 20, "{} bytes in memory", st.mem_bytes);
            assert_eq!(st.mem.len() + st.spill.as_ref().unwrap().count, 16);
            assert!(st.spill.as_ref().unwrap().count >= 14);
        }
        drop(tx);
        let mut n = 0;
        while rx.recv().await.unwrap().is_some() {
            n += 1;
        }
        assert_eq!(n, 16);
        // store=False: a batch over the bound alone still moves; a second one waits.
        let (tx, mut rx) = edge(EdgeKind::Bounded, bound);
        tx.send(big(16)).await.unwrap();
        let blocked =
            tokio::time::timeout(std::time::Duration::from_millis(50), tx.send(big(1))).await;
        assert!(blocked.is_err(), "over the byte bound: the sender waits");
        assert!(rx.recv().await.unwrap().is_some());
        tx.send(big(1)).await.unwrap();
    }

    fn msg(v: i64) -> Msg {
        Msg::rows(
            RecordBatch::try_from_iter([("x", Arc::new(Int64Array::from(vec![v])) as ArrayRef)])
                .unwrap(),
            true,
        )
    }

    #[tokio::test]
    async fn recv_batch_joins_queued_rows_in_order_and_stops_at_deletes() {
        let (tx, mut rx) = edge(EdgeKind::Stored, rows(16));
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
        assert!(rx.recv_batch(100).await.unwrap().unwrap().deleted);
        assert_eq!(
            rx.recv_batch(100).await.unwrap().unwrap().batch.num_rows(),
            1
        );
        assert!(rx.recv_batch(100).await.unwrap().is_none());

        // Messages that spilled to disk join too.
        let (tx, mut rx) = edge(EdgeKind::Stored, rows(2));
        for i in 0..10 {
            tx.send(msg(i)).await.unwrap();
        }
        drop(tx);
        assert_eq!(
            rx.recv_batch(100).await.unwrap().unwrap().batch.num_rows(),
            10
        );
    }

    #[tokio::test]
    async fn stored_edge_spills_in_order_without_blocking() {
        let (tx, mut rx) = edge(EdgeKind::Stored, rows(2));
        for i in 0..10 {
            tx.send(msg(i)).await.unwrap();
        }
        drop(tx);
        let mut got = Vec::new();
        while let Some(m) = rx.recv().await.unwrap() {
            got.push(
                m.batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
            );
        }
        assert_eq!(got, (0..10).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn bounded_edge_blocks_until_read() {
        let (tx, mut rx) = edge(EdgeKind::Bounded, rows(1));
        tx.send(msg(1)).await.unwrap();
        let blocked =
            tokio::time::timeout(std::time::Duration::from_millis(50), tx.send(msg(2))).await;
        assert!(blocked.is_err(), "a full bounded edge blocks the sender");
        assert!(rx.recv().await.unwrap().is_some());
        tx.send(msg(3)).await.unwrap();
    }
}
