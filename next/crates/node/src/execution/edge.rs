//! Edges between stages (design §7, spec 7.8-7.10): in-node edges, routes, remote edges, inboxes.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{ArrayRef, RecordBatch, StringArray};
use fg_core::{Budget, Error, FLOOR_BATCHES, Holder, Result, STORED_WINDOW};
use fg_protocol::transport::{Lane, Peer};
use fg_protocol::{
    EDGE_GRACE, Env, FragmentRef, Frame, LeaseRoute, Message, Pipe, PipeOpts, PipeSend, Retry,
    Window,
};
use futures::future::BoxFuture;
use parking_lot::{Mutex, RwLock};
use tokio::sync::Notify;

use crate::execution::runtime::Routes;
use crate::execution::util::{SpillFile, batch_bytes, gather, positions, spill_file, unify};

/// The edge identity, the message kinds and `Msg{batch, kind, fragment}` come from fg-protocol.
pub use fg_protocol::{EdgeId, Msg, RowKind as Kind};

/// Constructors of edge messages (inherent methods cannot be added to the fg-protocol type).
pub trait MsgExt {
    fn rows(batch: RecordBatch, fresh: bool, fragment: Option<FragmentRef>) -> Msg;
    fn deleted_rows(batch: RecordBatch) -> Msg;
    fn deleted(ids: Vec<String>) -> Msg;
    fn marker(kind: Kind, fragment: Option<FragmentRef>) -> Msg;
    fn cells(fragment: FragmentRef, batch: RecordBatch) -> Msg;
    fn is_rows(&self) -> bool;
}

impl MsgExt for Msg {
    fn rows(batch: RecordBatch, fresh: bool, fragment: Option<FragmentRef>) -> Msg {
        Msg {
            batch,
            kind: if fresh { Kind::Fresh } else { Kind::Replayed },
            fragment,
        }
    }

    fn deleted_rows(batch: RecordBatch) -> Msg {
        Msg {
            batch,
            kind: Kind::Deleted,
            fragment: None,
        }
    }

    fn deleted(ids: Vec<String>) -> Msg {
        let batch =
            RecordBatch::try_from_iter([("_id", Arc::new(StringArray::from(ids)) as ArrayRef)])
                .expect("one column");
        Msg {
            batch,
            kind: Kind::Deleted,
            fragment: None,
        }
    }

    /// A marker with an empty batch (`Settled`, `ParentEnded`, `FragmentEnd`).
    fn marker(kind: Kind, fragment: Option<FragmentRef>) -> Msg {
        Msg {
            batch: RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::empty())),
            kind,
            fragment,
        }
    }

    fn cells(fragment: FragmentRef, batch: RecordBatch) -> Msg {
        Msg {
            batch,
            kind: Kind::Cells { fragment },
            fragment: Some(fragment),
        }
    }

    fn is_rows(&self) -> bool {
        matches!(self.kind, Kind::Fresh | Kind::Replayed | Kind::Deleted)
    }
}

/// The spill header of a message: its kind and fragment (spec 7.3).
pub(crate) fn msg_header(m: &Msg) -> serde_json::Value {
    serde_json::json!({ "kind": m.kind, "fragment": m.fragment })
}

pub(crate) fn msg_from_spill(header: &serde_json::Value, batch: RecordBatch) -> Result<Msg> {
    let kind: Kind = serde_json::from_value(header["kind"].clone()).map_err(Error::storage)?;
    let fragment: Option<FragmentRef> =
        serde_json::from_value(header["fragment"].clone()).map_err(Error::storage)?;
    Ok(Msg {
        batch,
        kind,
        fragment,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EdgeKind {
    Stored,
    Bounded,
}

/// Where a queued batch is (`Loading`: being read back from the spill file).
enum Place {
    Memory(Msg),
    Disk { at: u64, len: u64 },
    Loading,
}

struct Slot {
    place: Place,
    bytes: usize,
}

// plan gap: `spill` behind its own lock (`append` takes `&mut`); `failed` carries a pipe error to `send` (spec 3.8).
struct State {
    queue: VecDeque<Slot>,
    front: u64,
    spill: Option<Arc<Mutex<SpillFile>>>,
    loading: usize,
    spilling: usize,
    senders: usize,
    failed: Option<String>,
}

struct Inner {
    kind: EdgeKind,
    holder: Holder,
    state: Mutex<State>,
    readable: Notify,
    failed_notify: Notify,
}

/// The writing half of an edge; `ordered`: the reader needs rows in table order.
pub struct Sender {
    inner: Arc<Inner>,
    ordered: bool,
}

/// `held`: a message `recv_batch` took but could not join; it is the next one delivered.
pub struct Receiver {
    inner: Arc<Inner>,
    held: Option<Msg>,
}

pub fn edge(kind: EdgeKind, budget: &Budget) -> (Sender, Receiver) {
    let holder = if kind == EdgeKind::Stored {
        budget.holder_within(STORED_WINDOW)
    } else {
        budget.holder()
    };
    let state = State {
        queue: VecDeque::new(),
        front: 0,
        spill: None,
        loading: 0,
        spilling: 0,
        senders: 1,
        failed: None,
    };
    let inner = Arc::new(Inner {
        kind,
        holder,
        state: Mutex::new(state),
        readable: Notify::new(),
        failed_notify: Notify::new(),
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
        self.inner.state.lock().senders += 1;
        Sender {
            inner: self.inner.clone(),
            ordered: self.ordered,
        }
    }
}

impl Drop for Sender {
    fn drop(&mut self) {
        self.inner.state.lock().senders -= 1;
        self.inner.readable.notify_waiters();
        self.inner.readable.notify_one();
    }
}

impl Sender {
    pub fn into_ordered(mut self) -> Sender {
        self.ordered = true;
        self
    }

    pub fn is_ordered(&self) -> bool {
        self.ordered
    }

    /// Queue in memory within the floor or budget, else spill (`Stored`) or wait for room (`Bounded`).
    pub async fn send(&self, msg: Msg) -> Result<()> {
        let (bytes, inner, mut msg) = (batch_bytes(&msg.batch), &self.inner, Some(msg));
        loop {
            let room = inner.holder.room();
            let failed_woke = inner.failed_notify.notified();
            tokio::pin!(failed_woke);
            failed_woke.as_mut().enable();
            let spill_out = {
                let mut st = inner.state.lock();
                if let Some(e) = &st.failed {
                    return Err(Error::Worker(e.clone()));
                }
                let in_memory = if st.queue.len() < FLOOR_BATCHES {
                    inner.holder.take_floor(bytes);
                    true
                } else {
                    inner.holder.try_take(bytes)
                };
                if in_memory {
                    let place = Place::Memory(msg.take().expect("sent once"));
                    st.queue.push_back(Slot { place, bytes });
                    drop(st);
                    inner.readable.notify_one();
                    return Ok(());
                } else if inner.kind == EdgeKind::Stored {
                    if st.spill.is_none() {
                        st.spill = Some(Arc::new(Mutex::new(spill_file()?)))
                    }
                    st.spilling += 1;
                    Some(st.spill.as_ref().expect("just set").clone())
                } else {
                    None
                }
            };
            if let Some(spill) = spill_out {
                struct SpillGuard<'a>(&'a Inner);
                impl Drop for SpillGuard<'_> {
                    fn drop(&mut self) {
                        let mut st = self.0.state.lock();
                        st.spilling = st.spilling.saturating_sub(1);
                        if st.queue.is_empty() && st.loading == 0 && st.spilling == 0 {
                            st.spill = None;
                        }
                    }
                }
                let _guard = SpillGuard(inner);
                let spill_keep = spill.clone();
                let m = msg.take().expect("sent once");
                let (at, len) = tokio::task::spawn_blocking(move || {
                    spill.lock().append(&msg_header(&m), &m.batch)
                })
                .await
                .map_err(Error::worker)??;
                let mut st = inner.state.lock();
                if let Some(e) = &st.failed {
                    if let Some(sp) = st.spill.as_ref() {
                        sp.lock().free(at, len);
                    }
                    return Err(Error::Worker(e.clone()));
                }
                st.spill.get_or_insert(spill_keep);
                st.queue.push_back(Slot {
                    place: Place::Disk { at, len },
                    bytes,
                });
                drop(st);
                inner.readable.notify_one();
                return Ok(());
            }
            tokio::select! {
                _ = room => {}
                _ = failed_woke => {}
            }
        }
    }

    /// Marks the edge failed: wakes any blocked senders and readers immediately.
    pub(crate) fn fail(&self, reason: String) {
        let mut st = self.inner.state.lock();
        st.failed = Some(reason);
        drop(st);
        self.inner.readable.notify_waiters();
        self.inner.failed_notify.notify_waiters();
    }
}

impl Inner {
    /// The head batch if in memory; reads back the next two spilled ones. `Err(true)`: drained and closed.
    fn take(self: &Arc<Self>) -> Result<std::result::Result<Msg, bool>> {
        let mut st = self.state.lock();
        // A failed merge or pipe ends the reader with its error once the queue is drained.
        if let (true, Some(e)) = (st.queue.is_empty(), &st.failed) {
            return Err(Error::Storage(e.clone()));
        }
        let out = if let Some(Place::Memory(_)) = st.queue.front().map(|s| &s.place) {
            let slot = st.queue.pop_front().expect("front exists");
            st.front += 1;
            self.holder.release(slot.bytes);
            let Place::Memory(m) = slot.place else {
                unreachable!()
            };
            Ok(m)
        } else {
            Err(st.queue.is_empty() && st.senders == 0)
        };
        if st.queue.is_empty() && st.loading == 0 && st.spilling == 0 {
            st.spill = None
        }
        for i in 0..st.queue.len().min(2) {
            let Place::Disk { at, len } = st.queue[i].place else {
                continue;
            };
            st.queue[i].place = Place::Loading;
            st.loading += 1;
            let (seq, spill, me) = (
                st.front + i as u64,
                st.spill.clone().expect("a spilled batch has a file"),
                self.clone(),
            );
            tokio::spawn(async move {
                let read = tokio::task::spawn_blocking(move || -> Result<Msg> {
                    let mut f = spill.lock();
                    let (header, batch) = f.read(at, len)?;
                    f.free(at, len);
                    msg_from_spill(&header, batch)
                });
                let read = read.await.map_err(Error::worker).and_then(|r| r);
                let mut st = me.state.lock();
                st.loading -= 1;
                if let Some(idx) = seq.checked_sub(st.front).map(|d| d as usize)
                    && idx < st.queue.len()
                {
                    match read {
                        // Read-backs are floor batches: the reader is about to take them.
                        Ok(m) => {
                            me.holder.take_floor(st.queue[idx].bytes);
                            st.queue[idx].place = Place::Memory(m);
                        }
                        Err(e) => {
                            tracing::warn!("edge read-back: {e}");
                            st.failed.get_or_insert_with(|| format!("edge read-back: {e}"));
                            st.queue.clear();
                            me.failed_notify.notify_waiters();
                        }
                    }
                }
                drop(st);
                me.readable.notify_waiters();
                me.readable.notify_one();
            });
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
            tokio::pin!(notified);
            notified.as_mut().enable();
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

    /// The next message joined with the like row messages queued behind it (≤ `max_rows`, `COALESCE_MAX_BYTES`).
    pub async fn recv_batch(&mut self, max_rows: usize) -> Result<Option<Msg>> {
        Ok(self.recv_batch_counted(max_rows).await?.map(|(m, _)| m))
    }

    /// Like [`Self::recv_batch`], also returning how many raw messages were coalesced into the result
    /// so paced stages return every `Pace` credit consumed by the joined chunks.
    pub async fn recv_batch_counted(&mut self, max_rows: usize) -> Result<Option<(Msg, u32)>> {
        let Some(first) = self.recv().await? else {
            return Ok(None);
        };
        if !matches!(first.kind, Kind::Fresh | Kind::Replayed) {
            return Ok(Some((first, 1)));
        }
        let (mut rows, mut bytes) = (first.batch.num_rows(), batch_bytes(&first.batch));
        let mut last_pos = batch_pos_at(&first.batch, first.batch.num_rows().saturating_sub(1));
        let mut parts = vec![first.batch];
        // Only small batches are joined: joining copies (large tensor buffers go on as they are).
        while rows < max_rows && bytes < COALESCE_MAX_BYTES {
            let Some(next) = self.try_next()? else { break };
            let next_first = batch_pos_at(&next.batch, 0);
            let ordered_join = match (&last_pos, &next_first) {
                (Some(prev), Some(curr)) => prev < curr,
                _ => true,
            };
            let joins = ordered_join
                && next.kind == first.kind
                && next.fragment == first.fragment
                && next.batch.schema() == parts[0].schema();
            if !joins || rows + next.batch.num_rows() > max_rows {
                self.held = Some(next);
                break;
            }
            if let Some(p) = batch_pos_at(&next.batch, next.batch.num_rows().saturating_sub(1)) {
                last_pos = Some(p);
            }
            (rows, bytes) = (
                rows + next.batch.num_rows(),
                bytes + batch_bytes(&next.batch),
            );
            parts.push(next.batch);
        }
        let count = parts.len() as u32;
        let batch = if parts.len() == 1 {
            parts.pop().expect("one part")
        } else {
            arrow::compute::concat_batches(&parts[0].schema(), &parts).map_err(Error::storage)?
        };
        Ok(Some((
            Msg {
                batch,
                kind: first.kind,
                fragment: first.fragment,
            },
            count,
        )))
    }
}

/// Batches are joined in `recv_batch` until they hold this many bytes.
const COALESCE_MAX_BYTES: usize = 1 << 20;

fn batch_pos_at(batch: &RecordBatch, row: usize) -> Option<Vec<i64>> {
    if batch.num_rows() == 0 || row >= batch.num_rows() || batch.column_by_name("_pos").is_none() {
        return None;
    }
    positions(&batch.slice(row, 1)).into_iter().next()
}

// ---- routes (spec 7.8)

/// `Id(f)` → `fragment_class(f) mod p`; `Job{g, n}` → `fragment_class(xxh3(g, n)) mod p`.
pub(crate) fn fragment_partition(fragment: FragmentRef, p: u32) -> u32 {
    let id = match fragment {
        FragmentRef::Id(f) => f,
        FragmentRef::Job { generation, n } => {
            let mut b = [0u8; 12];
            b[..8].copy_from_slice(&generation.to_le_bytes());
            b[8..].copy_from_slice(&n.to_le_bytes());
            xxhash_rust::xxh3::xxh3_64(&b)
        }
    };
    fg_core::fragment_class(id) % p.max(1)
}

/// Spec 7.8: the entry holding the partition with the greatest `after` below the row's `_pos` (`row` in row mode).
pub fn route<'a>(
    routes: &'a [LeaseRoute],
    set: &str,
    fragment: FragmentRef,
    row: Option<(u32, &[i64])>,
    p: u32,
) -> Option<&'a LeaseRoute> {
    let part = row.map_or_else(
        || fragment_partition(fragment, p),
        |(partition, _)| partition,
    );
    let pos = row.map(|(_, pos)| pos);
    let mut best: Option<(&LeaseRoute, Option<&[i64]>)> = None;
    for r in routes {
        for s in r
            .sets
            .iter()
            .filter(|s| s.set == set && s.lo <= part && part <= s.hi)
        {
            let after = s.after.as_deref();
            // A rebalance lease holds only rows strictly after its `after`.
            let before = matches!((after, pos), (Some(a), Some(p)) if p <= a);
            if !before && best.is_none_or(|(_, b)| after > b) {
                best = Some((r, after))
            }
        }
    }
    best.map(|(r, _)| r)
}

/// The writer of `fragment`'s op file for `set` (spec 7.8, 5.9): the entry with `after` None holding its partition.
pub fn writer<'a>(
    routes: &'a [LeaseRoute],
    set: &str,
    fragment: FragmentRef,
    p: u32,
) -> Option<&'a LeaseRoute> {
    let part = fragment_partition(fragment, p);
    routes.iter().find(|r| {
        r.sets
            .iter()
            .any(|s| s.set == set && s.after.is_none() && s.lo <= part && part <= s.hi)
    })
}

// ---- remote edges (spec 7.10, 3.17-3.19)

/// A peer handle shared by the edge pipes to one other node; `repoint` swaps it on a new address.
pub type PeerSlot = Arc<RwLock<Arc<Peer>>>;

/// When the oldest unacked push of a remote edge was sent, for `Progress.edges_down` (UC029).
#[derive(Default)]
pub(crate) struct EdgeHealth {
    waiting_since: Mutex<Option<Instant>>,
}

impl EdgeHealth {
    /// A push has waited past `DEAD_PEER` (crate-private in fg-protocol: the edge deadline less `EDGE_GRACE`).
    pub(crate) fn down(&self) -> bool {
        let dead_peer = Retry::EDGE
            .deadline
            .map_or(Duration::from_secs(10), |d| d.saturating_sub(EDGE_GRACE));
        self.waiting_since
            .lock()
            .is_some_and(|t| t.elapsed() > dead_peer)
    }
}

/// An in-node edge whose receiver `forward` drains into one `Pipe<EdgePush>` per (edge, generation).
pub fn remote_edge(
    peer: PeerSlot,
    job: &str,
    id: EdgeId,
    generation: u64,
    kind: EdgeKind,
    budget: &Budget,
) -> Sender {
    remote_edge_with_health(peer, job, id, generation, kind, budget).0
}

// plan gap: `remote_edge` returns no ack state, which `edges_down` needs; the runtime calls this form.
pub(crate) fn remote_edge_with_health(
    peer: PeerSlot,
    job: &str,
    id: EdgeId,
    generation: u64,
    kind: EdgeKind,
    budget: &Budget,
) -> (Sender, Arc<EdgeHealth>) {
    let (tx, rx) = edge(kind, budget);
    let health = Arc::new(EdgeHealth::default());
    // `pipe` is drawn once per stream and survives redials (spec 3.18).
    let h = blake3::hash(fg_core::new_store_id().as_bytes());
    let (pipe_id, job, hl) = (
        u64::from_le_bytes(h.as_bytes()[..8].try_into().expect("8 bytes")),
        job.to_string(),
        health.clone(),
    );
    let connect: Arc<dyn Fn() -> BoxFuture<'static, Result<Arc<EdgePush>>> + Send + Sync> =
        Arc::new(move || {
            let (peer, job, health) = (peer.read().clone(), job.clone(), hl.clone());
            Box::pin(async move {
                if peer.is_closed() {
                    return Err(Error::transient(None, "edge peer closed"));
                }
                Ok(Arc::new(EdgePush {
                    peer,
                    job,
                    generation,
                    pipe: pipe_id,
                    health,
                }))
            })
        });
    // plan gap: no `PipeBudget` reaches here (cap unbounded); a Bounded floor < 1 MiB ack credit would stall: 2 MiB.
    let floor = if kind == EdgeKind::Stored {
        STORED_WINDOW as u64
    } else {
        2 << 20
    };
    let window = Window::Bytes {
        floor,
        cap: u64::MAX,
    };
    let pipe = Pipe::new(
        connect,
        PipeOpts {
            window,
            retry: Retry::EDGE,
            start: None,
            stripe: true,
            link: "EdgePush",
        },
    );
    // Not a `Sender`: holding one would keep the edge open.
    let (inner, name) = (
        tx.inner.clone(),
        format!("{} → {} ({})", id.from, id.to, id.table),
    );
    tokio::spawn(async move {
        if let Err(e) = forward(rx, pipe, id).await {
            tracing::warn!("edge {name}: {e}");
            let mut st = inner.state.lock();
            st.failed = Some(format!("edge {name} is cut: {e}"));
            let mut released = 0usize;
            for slot in st.queue.drain(..) {
                if matches!(slot.place, Place::Memory(_)) {
                    released += slot.bytes;
                }
            }
            drop(st);
            if released > 0 {
                inner.holder.release(released);
            }
            inner.failed_notify.notify_waiters();
            inner.readable.notify_waiters();
        }
    });
    (tx, health)
}

/// Pushes the edge's messages in order, then the end (`msg: None`), then waits for the pipe's drain.
async fn forward(mut rx: Receiver, pipe: Pipe<EdgePush>, edge: EdgeId) -> Result<()> {
    let mut pushed = 0usize;
    while let Some(m) = rx.recv_batch(8192).await? {
        pipe.push(PushBatch {
            edge: edge.clone(),
            msg: Some(m),
        })
        .await?;
        pushed += 1;
        // Results already in are taken every 64 pushes, so the first error stops the stream early.
        while pushed % 64 == 0
            && let Ok(Some(r)) = tokio::time::timeout(Duration::ZERO, pipe.next()).await
        {
            r?;
        }
    }
    pipe.push(PushBatch { edge, msg: None }).await?;
    pipe.drain().await?;
    Ok(())
}

/// One batch on an edge stream; `msg: None` is the end message (`Push.end`).
#[derive(Clone)]
pub struct PushBatch {
    pub edge: EdgeId,
    pub msg: Option<Msg>,
}

// plan gap: `pipe` (spec 3.18 stream id, kept across redials) and `health` are not signature fields.
pub struct EdgePush {
    peer: Arc<Peer>,
    job: String,
    generation: u64,
    pipe: u64,
    health: Arc<EdgeHealth>,
}

impl PipeSend for EdgePush {
    type Req = PushBatch;
    type Resp = ();

    fn bytes(&self, req: &PushBatch) -> u64 {
        req.msg
            .as_ref()
            .map_or(1, |m| batch_bytes(&m.batch).max(1) as u64)
    }

    /// Sends `Push` with the batch as body on a bulk lane; resolves once the cumulative `Ack` covers `key`.
    fn send<'a>(&'a self, key: u64, req: &'a PushBatch) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let mut acked = self.peer.acked(self.pipe);
            let from = *acked.borrow() + 1;
            self.health
                .waiting_since
                .lock()
                .get_or_insert_with(Instant::now);
            let (kind, fragment, body) = match &req.msg {
                Some(m) => (m.kind.clone(), m.fragment, Some(m.batch.clone())),
                None => (Kind::Fresh, None, None),
            };
            let (env, job, edge) = (
                Env {
                    pipe: self.pipe,
                    key,
                    from: from.min(key),
                },
                self.job.clone(),
                req.edge.clone(),
            );
            let message = Message::Push {
                env,
                job,
                generation: self.generation,
                edge,
                kind,
                end: req.msg.is_none(),
                fragment,
            };
            let env = message.env();
            let lane = if body
                .as_ref()
                .is_some_and(|b| batch_bytes(b) > fg_protocol::PATH_MAX)
            {
                Lane::Bulk
            } else {
                Lane::Path
            };
            loop {
                let mut drops = self.peer.socket_drops();
                let sent = self
                    .peer
                    .send(
                        Frame {
                            message: message.clone(),
                            body: body.clone(),
                        },
                        lane,
                        env,
                    )
                    .await;
                if let Err(e) = sent {
                    if e.is_transient() && !self.peer.is_closed() {
                        tokio::select! {
                            biased;
                            r = acked.wait_for(|k| *k >= key) => {
                                r.map_err(|_| Error::transient(None, "edge peer closed before its ack"))?;
                                *self.health.waiting_since.lock() = None;
                                return Ok(());
                            }
                            _ = tokio::time::sleep(Duration::from_millis(50)) => continue,
                        }
                    }
                    return Err(Error::transient(None, e.text()));
                }
                tokio::select! {
                    biased;
                    r = acked.wait_for(|k| *k >= key) => {
                        r.map_err(|_| Error::transient(None, "edge peer closed before its ack"))?;
                        *self.health.waiting_since.lock() = None;
                        return Ok(());
                    }
                    r = drops.changed() => {
                        if r.is_err() {
                            return Err(Error::transient(None, "edge peer closed before its ack"));
                        }
                        tracing::warn!(
                            pipe = self.pipe,
                            key,
                            "peer socket dropped while edge push in flight; resending"
                        );
                    }
                }
            }
        })
    }
}

// ---- the inbox of a remote input edge (spec 7.9)

/// Spec 7.9 on the pushes of one remote input edge, in push order; acks ≤ once per MiB and on an end.
// plan gap: `out` is behind a lock (the signature's plain `Option<Sender>`), so the end can drop it.
pub struct Inbox {
    table: String,
    set: String,
    memory: Budget,
    routes: Routes,
    streams: Mutex<HashMap<(String, u64), InStream>>,
    out: Mutex<Option<Sender>>,
    wake: Notify,
    unacked: Mutex<u64>,
    ordered: bool,
}

/// One producer stream; `last` is the last `_pos` passed on, `rx` is taken by `merge`.
struct InStream {
    tx: Option<Sender>,
    rx: Option<Receiver>,
    ended: bool,
    last: Option<Vec<i64>>,
}

// plan gap: a new lease may push before `Peers` names it; dropping would lose acked rows, so it waits this long.
const UNROUTED_WAIT: Duration = Duration::from_secs(10);

impl Inbox {
    /// The inbox of an edge of `table` from set `set`, and the reader's receiver (`merge`'s output if ordered).
    pub fn new(
        table: &str,
        set: &str,
        routes: Routes,
        ordered: bool,
        batch_rows: usize,
        memory: &Budget,
    ) -> (Arc<Inbox>, Receiver) {
        let (tx, rx) = edge(EdgeKind::Stored, memory);
        let tx = if ordered { tx.into_ordered() } else { tx };
        let (table, set, memory, streams) = (
            table.to_string(),
            set.to_string(),
            memory.clone(),
            Mutex::new(HashMap::new()),
        );
        let out = Mutex::new((!ordered).then(|| tx.clone()));
        let inbox = Arc::new(Inbox {
            table,
            set,
            memory,
            routes,
            streams,
            out,
            wake: Notify::new(),
            unacked: Mutex::new(0),
            ordered,
        });
        if ordered {
            let i = inbox.clone();
            tokio::spawn(async move {
                if let Err(e) = merge(i.clone(), tx.clone(), batch_rows).await {
                    tracing::warn!("{}: {e}", i.table);
                    tx.fail(e.text());
                }
            });
        }
        (inbox, rx)
    }

    /// The (node, generation) of every route entry holding the producing set.
    fn expected(&self) -> Vec<(String, u64)> {
        let routes = self.routes.read().clone();
        routes
            .iter()
            .filter(|r| r.sets.iter().any(|s| s.set == self.set))
            .map(|r| (r.node.clone(), r.generation))
            .collect()
    }

    /// Wakes `merge` and waiting pushes (the route table changed).
    pub fn routes_changed(&self) {
        self.wake.notify_waiters();
        self.end_if_done();
    }

    /// Applies 7.9 to one push (`None`: the end), queues it, and returns whether an `Ack` is due.
    pub async fn deliver(&self, from: &str, generation: u64, msg: Option<Msg>) -> Result<bool> {
        let (bytes, end) = (
            msg.as_ref().map_or(0, |m| batch_bytes(&m.batch) as u64),
            msg.is_none(),
        );
        let Some(from) = self.accepted(from, generation).await else {
            return Ok(self.ack_due(bytes, end));
        };
        let (tx, msg) = {
            let mut streams = self.streams.lock();
            let s = streams
                .entry((from, generation))
                .or_insert_with(|| {
                    let (tx, rx) = if self.ordered {
                        let (t, r) = edge(EdgeKind::Stored, &self.memory);
                        (Some(t), Some(r))
                    } else {
                        (None, None)
                    };
                    InStream {
                        tx,
                        rx,
                        ended: false,
                        last: None,
                    }
                });
            if s.ended {
                return Ok(self.ack_due(bytes, end));
            }
            match msg {
                None => {
                    (s.ended, s.tx) = (true, None);
                    (None, None)
                }
                Some(m) => (
                    if self.ordered {
                        s.tx.clone()
                    } else {
                        self.out.lock().clone()
                    },
                    self.in_order(s, m)?,
                ),
            }
        };
        self.wake.notify_waiters();
        if let (Some(tx), Some(m)) = (tx, msg) {
            tx.send(m).await?
        }
        if end {
            self.end_if_done()
        }
        Ok(self.ack_due(bytes, end))
    }

    /// The producer node when the routes name (from, generation) for the set; a newer
    /// generation waits `UNROUTED_WAIT`. `Push` names no node (spec 3 message table), so
    /// `from` is the node id or the producer's data address (its `Hello.listen`, the
    /// `LeaseRoute.address` the coordinator sends), resolved against each route table seen.
    async fn accepted(&self, from: &str, generation: u64) -> Option<String> {
        let deadline = Instant::now() + UNROUTED_WAIT;
        loop {
            let woken = self.wake.notified();
            tokio::pin!(woken);
            woken.as_mut().enable();
            let routes = self.routes.read().clone();
            let mine: Vec<&LeaseRoute> = routes
                .iter()
                .filter(|r| r.sets.iter().any(|s| s.set == self.set))
                .collect();
            let named = |r: &&LeaseRoute| {
                r.node == from || (!r.address.is_empty() && r.address == from)
            };
            if let Some(r) = mine
                .iter()
                .find(|r| r.generation == generation && named(r))
            {
                return Some(r.node.clone());
            }
            let newest = mine
                .iter()
                .filter(|r| named(r))
                .map(|r| r.generation)
                .max()
                .unwrap_or_else(|| mine.iter().map(|r| r.generation).max().unwrap_or(0));
            if generation <= newest || Instant::now() >= deadline {
                if !mine.iter().any(named) {
                    tracing::warn!(set = %self.set, "a push from {from}, which no route names, is dropped");
                }
                return None;
            }
            let _ = tokio::time::timeout_at(deadline.into(), woken).await;
        }
    }

    fn ack_due(&self, bytes: u64, end: bool) -> bool {
        let mut u = self.unacked.lock();
        *u += bytes.max(1);
        let due = end || *u >= 1 << 20;
        if due {
            *u = 0
        }
        due
    }

    /// Unordered readers: drops the output edge once every expected stream ended.
    fn end_if_done(&self) {
        let expected = self.expected();
        let streams = self.streams.lock();
        let done = !expected.is_empty()
            && expected
                .iter()
                .all(|k| streams.get(k).is_some_and(|s| s.ended));
        if !self.ordered && done {
            self.out.lock().take();
        }
    }

    /// Drops rows at or before `last`, fails rows out of `_pos` order, advances `last`; markers pass.
    fn in_order(&self, s: &mut InStream, msg: Msg) -> Result<Option<Msg>> {
        if !matches!(msg.kind, Kind::Fresh | Kind::Replayed)
            || msg.batch.column_by_name("_pos").is_none()
        {
            return Ok(Some(msg));
        }
        let pos = positions(&msg.batch);
        let at = if self.ordered {
            pos.partition_point(|p| s.last.as_ref().is_some_and(|q| p <= q))
        } else {
            0
        };
        if !pos[at..].windows(2).all(|w| w[0] < w[1]) {
            return Err(Error::Storage(format!(
                "{}: rows of {} are out of table order",
                self.table, self.set
            )));
        }
        if at == pos.len() {
            return Ok(None);
        }
        if self.ordered {
            s.last = pos.last().cloned();
        }
        Ok(Some(if at == 0 {
            msg
        } else {
            Msg {
                batch: msg.batch.slice(at, pos.len() - at),
                ..msg
            }
        }))
    }
}

/// One producer stream as `merge` reads it.
struct Head {
    rx: Receiver,
    msg: Option<(Msg, Vec<Vec<i64>>, usize)>,
    markers: VecDeque<Msg>,
    ended: bool,
}

/// K-way merge by `_pos` of every expected stream (≤ `batch_rows` per batch); one stream passes through.
async fn merge(inbox: Arc<Inbox>, out: Sender, batch_rows: usize) -> Result<()> {
    let mut heads: HashMap<(String, u64), Head> = HashMap::new();
    loop {
        let woken = inbox.wake.notified();
        tokio::pin!(woken);
        woken.as_mut().enable();
        let expected = inbox.expected();
        heads.retain(|k, _| expected.contains(k));
        // Take the receivers of streams that arrived.
        for k in &expected {
            let rx = inbox.streams.lock().get_mut(k).and_then(|s| s.rx.take());
            if let Some(rx) = rx {
                heads.insert(
                    k.clone(),
                    Head {
                        rx,
                        msg: None,
                        markers: VecDeque::new(),
                        ended: false,
                    },
                );
            }
        }
        if !expected.is_empty()
            && expected.iter().all(|k| {
                heads
                    .get(k)
                    .is_some_and(|h| h.ended && h.msg.is_none() && h.markers.is_empty())
            })
        {
            return Ok(());
        }
        // Every open expected stream needs a head before a row can go.
        if expected.is_empty() || expected.iter().any(|k| !heads.contains_key(k)) {
            woken.await;
            continue;
        }
        let single = expected.len() == 1;
        let mut route_changed = false;
        for k in &expected {
            let h = heads.get_mut(k).expect("checked above");
            while h.msg.is_none() && !h.ended {
                let got = tokio::select! {
                    r = h.rx.recv() => r?,
                    _ = &mut woken => {
                        route_changed = true;
                        break;
                    }
                };
                match got {
                    None => h.ended = true,
                    Some(m) if single => out.send(m).await?,
                    Some(m)
                        if !matches!(m.kind, Kind::Fresh | Kind::Replayed)
                            || m.batch.num_rows() == 0 =>
                    {
                        h.markers.push_back(m);
                    }
                    Some(m) => {
                        let p = positions(&m.batch);
                        h.msg = Some((m, p, 0));
                    }
                }
            }
            if route_changed {
                break;
            }
        }
        if route_changed {
            continue;
        }
        // Pick rows in `_pos` order while every open stream has a head.
        let keys: Vec<(String, u64)> = expected
            .iter()
            .filter(|k| heads[*k].msg.is_some())
            .cloned()
            .collect();
        let (mut picks, mut kind): (Vec<(usize, usize)>, Option<Kind>) = (Vec::new(), None);
        while !keys.is_empty()
            && picks.len() < batch_rows
            && expected
                .iter()
                .all(|k| heads[k].msg.is_some() || heads[k].ended)
        {
            let head = |i: usize| {
                heads[&keys[i]]
                    .msg
                    .as_ref()
                    .filter(|(_, p, at)| *at < p.len())
                    .map(|(_, p, at)| p[*at].clone())
            };
            let Some(i) = (0..keys.len())
                .filter_map(|i| head(i).map(|p| (p, i)))
                .min()
                .map(|(_, i)| i)
            else {
                break;
            };
            let (m, p, at) = heads
                .get_mut(&keys[i])
                .expect("key")
                .msg
                .as_mut()
                .expect("has rows");
            if kind.as_ref().is_some_and(|k| *k != m.kind) {
                break;
            }
            kind = Some(m.kind.clone());
            picks.push((i, *at));
            *at += 1;
            if *at == p.len() {
                break;
            }
        }
        if !picks.is_empty() {
            let msgs: Vec<&Msg> = keys
                .iter()
                .map(|k| &heads[k].msg.as_ref().expect("picked").0)
                .collect();
            let batch = gather(
                &unify(&msgs.iter().map(|m| m.batch.clone()).collect::<Vec<_>>())?,
                &picks,
            )?;
            let first = msgs[picks[0].0].fragment;
            let fragment = picks
                .iter()
                .all(|(i, _)| msgs[*i].fragment == first)
                .then_some(first)
                .flatten();
            out.send(Msg {
                batch,
                kind: kind.unwrap_or(Kind::Fresh),
                fragment,
            })
            .await?;
        }
        for k in &keys {
            let h = heads.get_mut(k).expect("key");
            if h.msg.as_ref().is_some_and(|(_, p, at)| *at == p.len()) {
                h.msg = None
            }
        }
        if expected.iter().all(|k| heads[k].msg.is_none()) {
            for k in &expected {
                while let Some(m) = heads.get_mut(k).expect("key").markers.pop_front() {
                    out.send(m).await?;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use arrow::array::{ArrayRef, AsArray, Int64Array, UInt64Array};
    use arrow::datatypes::UInt64Type;
    use fg_protocol::SetRange;

    use super::*;

    fn big(mb: usize) -> Msg {
        Msg::rows(
            RecordBatch::try_from_iter([(
                "x",
                Arc::new(Int64Array::from(vec![7i64; mb << 17])) as ArrayRef,
            )])
            .unwrap(),
            true,
            None,
        )
    }

    fn msg(v: i64) -> Msg {
        Msg::rows(
            RecordBatch::try_from_iter([("x", Arc::new(Int64Array::from(vec![v])) as ArrayRef)])
                .unwrap(),
            true,
            None,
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
        let one = batch_bytes(&big(4).batch);
        let budget = Budget::new(6 * one);
        let (tx, mut rx) = edge(EdgeKind::Stored, &budget);
        for i in 0..16 {
            tx.send(Msg::rows(big(4).batch, i % 2 == 0, None))
                .await
                .unwrap();
        }
        assert_eq!(budget.used(), 6 * one);
        {
            let st = tx.inner.state.lock();
            assert!(matches!(st.queue[5].place, Place::Memory(_)));
            assert!(matches!(st.queue[6].place, Place::Disk { .. }));
        }
        drop(tx);
        let mut fresh = Vec::new();
        while let Some(m) = rx.recv().await.unwrap() {
            fresh.push(m.kind == Kind::Fresh);
        }
        assert_eq!(fresh, (0..16).map(|i| i % 2 == 0).collect::<Vec<_>>());
        assert_eq!(budget.used(), 0);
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
        assert!(tx.inner.state.lock().spill.is_some(), "the rest spilled");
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
        assert_eq!(
            rx.recv_batch(100).await.unwrap().unwrap().kind,
            Kind::Deleted
        );
        assert_eq!(
            rx.recv_batch(100).await.unwrap().unwrap().batch.num_rows(),
            1
        );
        assert!(rx.recv_batch(100).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn recv_batch_counted_reports_number_of_coalesced_messages() {
        let budget = Budget::new(1 << 30);
        let (tx, mut rx) = edge(EdgeKind::Stored, &budget);
        for i in 0..5 {
            tx.send(msg(i)).await.unwrap();
        }
        tx.send(Msg::deleted(vec!["a".into()])).await.unwrap();
        tx.send(msg(5)).await.unwrap();
        drop(tx);
        let (first, count) = rx.recv_batch_counted(100).await.unwrap().unwrap();
        assert_eq!(first.batch.num_rows(), 5);
        assert_eq!(count, 5);
        let (del, del_count) = rx.recv_batch_counted(100).await.unwrap().unwrap();
        assert_eq!(del.kind, Kind::Deleted);
        assert_eq!(del_count, 1);
        let (last, last_count) = rx.recv_batch_counted(100).await.unwrap().unwrap();
        assert_eq!(last.batch.num_rows(), 1);
        assert_eq!(last_count, 1);
        assert!(rx.recv_batch_counted(100).await.unwrap().is_none());
    }

    fn rows(pos: &[u64]) -> Msg {
        let p = fg_store::tables::columns::pos_array(pos.iter().map(|x| vec![*x as i64]));
        let x = UInt64Array::from(pos.to_vec());
        Msg::rows(
            RecordBatch::try_from_iter([("_pos", p), ("x", Arc::new(x) as ArrayRef)]).unwrap(),
            true,
            None,
        )
    }

    fn routes(entries: &[(&str, u64, u32, u32)]) -> Routes {
        let table = entries
            .iter()
            .map(|(node, generation, lo, hi)| LeaseRoute {
                node: node.to_string(),
                generation: *generation,
                address: String::new(),
                sets: vec![SetRange {
                    set: "s".into(),
                    lo: *lo,
                    hi: *hi,
                    after: None,
                    row_mode: false,
                }],
            })
            .collect();
        Arc::new(RwLock::new(Arc::new(table)))
    }

    async fn xs(rx: &mut Receiver) -> Vec<u64> {
        let mut got = Vec::new();
        while let Some(m) = rx.recv().await.unwrap() {
            got.extend(
                m.batch
                    .column_by_name("x")
                    .unwrap()
                    .as_primitive::<UInt64Type>()
                    .values()
                    .iter()
                    .copied(),
            );
        }
        got
    }

    #[tokio::test]
    async fn producer_streams_merge_in_order_and_a_fenced_generation_adds_nothing() {
        let budget = Budget::new(1 << 30);
        let r = routes(&[("a", 3, 0, 511), ("b", 2, 512, 1023)]);
        let (inbox, mut rx) = Inbox::new("t", "s", r, true, 100, &budget);
        inbox.deliver("a", 3, Some(rows(&[0, 3]))).await.unwrap();
        inbox.deliver("b", 2, Some(rows(&[1, 2, 4]))).await.unwrap();
        // Generation 1 of node a is not in the route table: dropped.
        inbox.deliver("a", 1, Some(rows(&[7]))).await.unwrap();
        // A resend at or before the last position passed is dropped.
        inbox.deliver("a", 3, Some(rows(&[3, 5]))).await.unwrap();
        inbox.deliver("a", 3, Some(rows(&[6]))).await.unwrap();
        assert!(
            inbox.deliver("a", 3, None).await.unwrap(),
            "an end is acked"
        );
        inbox.deliver("b", 2, Some(rows(&[8]))).await.unwrap();
        inbox.deliver("b", 2, None).await.unwrap();
        drop(inbox);
        assert_eq!(xs(&mut rx).await, vec![0, 1, 2, 3, 4, 5, 6, 8]);
    }

    #[tokio::test]
    async fn rows_of_a_producer_out_of_table_order_fail_the_delivery() {
        let budget = Budget::new(1 << 30);
        let r = routes(&[("a", 1, 0, 1023)]);
        let (inbox, _rx) = Inbox::new("t", "s", r, false, 100, &budget);
        inbox.deliver("a", 1, Some(rows(&[10]))).await.unwrap();
        let e = inbox.deliver("a", 1, Some(rows(&[12, 11]))).await;
        assert!(e.is_err_and(|e| e.to_string().contains("out of table order")));
    }

    #[tokio::test]
    async fn an_unordered_inbox_ends_when_every_producer_ended() {
        let budget = Budget::new(1 << 30);
        let r = routes(&[("a", 1, 0, 511), ("b", 2, 512, 1023)]);
        let (inbox, mut rx) = Inbox::new("t", "s", r, false, 100, &budget);
        inbox.deliver("a", 1, Some(rows(&[0]))).await.unwrap();
        inbox.deliver("a", 1, None).await.unwrap();
        inbox.deliver("b", 2, Some(rows(&[1]))).await.unwrap();
        inbox.deliver("b", 2, None).await.unwrap();
        let mut got = xs(&mut rx).await;
        got.sort();
        assert_eq!(got, vec![0, 1]);
    }

    #[test]
    fn a_row_mode_rebalance_routes_rows_after_its_after_to_the_new_lease() {
        let table = vec![
            LeaseRoute {
                node: "a".into(),
                generation: 1,
                address: String::new(),
                sets: vec![SetRange {
                    set: "s".into(),
                    lo: 0,
                    hi: 1023,
                    after: None,
                    row_mode: true,
                }],
            },
            LeaseRoute {
                node: "b".into(),
                generation: 2,
                address: String::new(),
                sets: vec![SetRange {
                    set: "s".into(),
                    lo: 512,
                    hi: 1023,
                    after: Some(vec![10]),
                    row_mode: true,
                }],
            },
        ];
        let f = FragmentRef::Id(1);
        assert_eq!(
            route(&table, "s", f, Some((600, &[5])), 1024).unwrap().node,
            "a"
        );
        assert_eq!(
            route(&table, "s", f, Some((600, &[11])), 1024)
                .unwrap()
                .node,
            "b"
        );
        assert_eq!(
            route(&table, "s", f, Some((100, &[11])), 1024)
                .unwrap()
                .node,
            "a"
        );
        assert_eq!(
            writer(&table, "s", FragmentRef::Id(1), 1).unwrap().node,
            "a"
        );
    }
}
