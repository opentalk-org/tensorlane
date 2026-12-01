//! The upload window, which is also the outbox (core-model §3, S23), and the push of output rows
//! to followers (O-D5).
//!
//! A file holds its bytes of the node-wide window from before its write until the coordinator acks
//! the part that published it, so the window bounds both uploads and unacked parts with no second
//! queue. When a file does not fit, the pending part asks for a round `now`, whose ack frees room.
//! A gen's file ids come from its id blocks: the lease grants the first, acks refill.
//!
//! Every wait here (window room, id refills, acks) is on the coordinator, so the outbox clocks it:
//! `stalled` resolves once a wait has gone a deadline with no ack, and the engine then fails the
//! lease (a lost coordinator never hangs a lease).

use fg_link::{Link, Stream};
use fg_model::ids::{FileId, GenId, TableId};
use fg_model::wire::ChainStart;
use fg_model::wire::{Follower, Msg, Push, Round};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use futures::future::{BoxFuture, join_all};
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc};
use tokio::time::Instant;

/// The node-wide upload window; clones share it.
#[derive(Clone)]
pub struct Window {
    bytes: Arc<Semaphore>,
    budget: u32,
}

/// Bytes of the window, held until the part that holds them is acked.
pub struct Held(#[allow(dead_code)] OwnedSemaphorePermit);

impl Window {
    /// `budget` bytes, at most 4 GiB; nodes size it with `fg_store::objstore::window`.
    pub fn new(budget: u64) -> Window {
        let budget = u32::try_from(budget).unwrap_or(u32::MAX);
        Window { bytes: Arc::new(Semaphore::new(budget as usize)), budget }
    }

    /// A file over the whole window holds all of it.
    fn clamp(&self, bytes: u64) -> u32 {
        u32::try_from(bytes).unwrap_or(u32::MAX).min(self.budget)
    }

    pub fn try_hold(&self, bytes: u64) -> Option<Held> {
        self.bytes.clone().try_acquire_many_owned(self.clamp(bytes)).ok().map(Held)
    }

    /// The share of the window held by unacked files, `0.0..=1.0`: the ingest queue's depth.
    pub fn depth(&self) -> f64 {
        1.0 - self.bytes.available_permits() as f64 / self.budget.max(1) as f64
    }

    pub async fn hold(&self, bytes: u64) -> Held {
        let permit = self.bytes.clone().acquire_many_owned(self.clamp(bytes)).await;
        Held(permit.expect("the window never closes"))
    }
}

/// One publish stream's share: the bytes each sent part holds, its acks, and the gen's file ids
/// (shared by the streams of a lease that writes several tables: an ack on any refills them).
pub struct Outbox {
    window: Window,
    state: Mutex<State>,
    acked: Notify,
    ids: Arc<(Mutex<VecDeque<Range<u64>>>, Notify)>,
    /// The gen's streams by table, so an ack on one applies the seqs it names for the others.
    siblings: Arc<Mutex<BTreeMap<TableId, Weak<Outbox>>>>,
}

#[derive(Default)]
struct State {
    held: BTreeMap<u64, Vec<Held>>,
    acked: u64,
    /// A file waited for room since the last part was sent.
    full: bool,
    /// Waits on the coordinator in progress, and since when they have had no ack.
    waits: usize,
    since: Option<Instant>,
}

/// One wait on the coordinator; it ends when dropped, so a cancelled wait ends too.
struct Wait<'a>(&'a Outbox);

impl Drop for Wait<'_> {
    fn drop(&mut self) {
        let mut s = self.0.state();
        s.waits -= 1;
        if s.waits == 0 {
            s.since = None;
        }
    }
}

impl Outbox {
    pub fn new(window: Window, ids: Range<u64>) -> Arc<Outbox> {
        let ids = Arc::new((Mutex::new(VecDeque::from([ids])), Notify::new()));
        let (state, siblings) = Default::default();
        Arc::new(Outbox { window, state, acked: Notify::new(), ids, siblings })
    }

    /// The outbox of another stream of the same gen: its own acks, the same file ids.
    pub fn sibling(&self) -> Arc<Outbox> {
        let (window, ids, siblings) = (self.window.clone(), self.ids.clone(), self.siblings.clone());
        Arc::new(Outbox { window, state: Mutex::default(), acked: Notify::new(), ids, siblings })
    }

    /// This outbox is table `t`'s stream: acks on the gen's other streams can name it.
    pub fn join(self: &Arc<Self>, t: TableId) {
        self.siblings.lock().unwrap().insert(t, Arc::downgrade(self));
    }

    /// An ack named other streams of the gen, each committed up to its seq.
    pub fn siblings_acked(&self, seqs: &[(TableId, u64)]) {
        let siblings = self.siblings.lock().unwrap();
        let found = seqs.iter().filter_map(|(t, s)| Some((siblings.get(t)?.upgrade()?, *s)));
        found.for_each(|(o, seq)| o.ack(seq, 0..0));
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    /// Holds `bytes` for a file; when they do not fit, `round` asks for `Now` until a part is sent.
    pub fn try_hold(&self, bytes: u64) -> Option<Held> {
        let held = self.window.try_hold(bytes);
        self.state().full |= held.is_none();
        held
    }

    pub async fn hold(&self, bytes: u64) -> Held {
        let _wait = self.wait();
        self.window.hold(bytes).await
    }

    /// Runs `send` as a wait on the coordinator: a send blocked on credit counts toward the
    /// deadline, and its credit is progress, like an ack.
    pub async fn waiting<T>(&self, send: impl Future<Output = T>) -> T {
        let wait = self.wait();
        let done = send.await;
        self.progress();
        drop(wait);
        done
    }

    /// The coordinator answered: waits in progress start their clock again.
    fn progress(&self) {
        let mut s = self.state();
        if s.waits > 0 {
            s.since = Some(Instant::now());
        }
    }

    fn wait(&self) -> Wait<'_> {
        let mut s = self.state();
        s.waits += 1;
        s.since.get_or_insert_with(Instant::now);
        Wait(self)
    }

    /// Resolves once a wait has gone `deadline` with no ack: the coordinator is lost.
    pub async fn stalled(&self, deadline: Duration) {
        loop {
            let since = self.state().since;
            match since.map(|t| deadline.saturating_sub(t.elapsed())) {
                Some(left) if left.is_zero() => return,
                Some(left) => tokio::time::sleep(left).await,
                None => tokio::time::sleep(deadline).await,
            }
        }
    }

    /// When the next part wants its round.
    pub fn round(&self) -> Round {
        if self.state().full { Round::Now } else { Round::Interval }
    }

    /// Part `seq` was sent holding `held`.
    pub fn sent(&self, seq: u64, held: Vec<Held>) {
        let mut s = self.state();
        s.held.insert(seq, held);
        s.full = false;
    }

    /// The coordinator committed parts up to `seq` and granted `ids`.
    pub fn ack(&self, seq: u64, ids: Range<u64>) {
        let mut s = self.state();
        let rest = s.held.split_off(&(seq + 1));
        drop(std::mem::replace(&mut s.held, rest));
        s.acked = s.acked.max(seq);
        drop(s);
        self.progress();
        if !ids.is_empty() {
            self.ids.0.lock().unwrap().push_back(ids);
            self.ids.1.notify_waiters();
        }
        self.acked.notify_waiters();
    }

    pub fn acked(&self) -> u64 {
        self.state().acked
    }

    /// Waits until parts up to `seq` are committed.
    pub async fn settled(&self, seq: u64) {
        let _wait = self.wait();
        loop {
            let acked = self.acked.notified();
            if self.acked() >= seq {
                return;
            }
            acked.await;
        }
    }

    pub fn try_id(&self) -> Option<FileId> {
        let mut ids = self.ids.0.lock().unwrap();
        ids.retain(|b| !b.is_empty());
        ids.front_mut()?.next().map(FileId)
    }

    /// Whether an id is left before a refill.
    pub fn has_id(&self) -> bool {
        self.ids.0.lock().unwrap().iter().any(|b| !b.is_empty())
    }

    /// The next file id, waiting for a refill once the blocks are used up.
    pub async fn id(&self) -> FileId {
        let _wait = self.wait();
        loop {
            let refilled = self.ids.1.notified();
            if let Some(id) = self.try_id() {
                return id;
            }
            refilled.await;
        }
    }
}

/// Opens a link to a peer's data address.
pub(crate) type Dial = Arc<dyn Fn(String) -> BoxFuture<'static, Result<Link>> + Send + Sync>;
/// The open `edge/` streams, by follower gen.
type Edges = Vec<(GenId, Stream)>;

/// Pushes the lease's output to the followers of its table (O-D5), then forwards it to `out`. Each
/// follower gets an `edge/<writer>/<table>/<follower>` stream that starts with `Push`; `followers`
/// replaces the set, closing the streams of followers that left. A follower's queue is its edge's
/// credit (bytes sent and not yet read): a slow follower holds the output there, so the writer's
/// lead stays within it. A follower that leaves meanwhile has its edge failed; it replays from the store.
pub(crate) async fn push(
    (writer, table): (GenId, TableId),
    dial: Dial,
    mut rows: mpsc::Receiver<Msg>,
    mut followers: mpsc::Receiver<Vec<Follower>>,
    out: mpsc::Sender<Msg>,
) {
    let (mut links, mut edges): (BTreeMap<String, Arc<Link>>, Edges) = Default::default();
    // Rows wait for the first follower set (the lease's, or the `Followers` that follows it): a
    // row taken earlier would reach no follower.
    let Some(first) = followers.recv().await else { return };
    let probe = |m: String| {
        use std::io::Write;
        if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open("/tmp/claude-1000/-home-coder-projects-fieldgraph/81420244-5e07-4975-bff5-dc61ed0afb55/scratchpad/nchain-keep/probe.log") { let _ = writeln!(f, "PROBE {:?} w{} t{} {m}", std::time::SystemTime::now(), writer.0, table.0); }
    };
    probe(format!("first {:?}", first.iter().map(|f| f.generation.0).collect::<Vec<_>>()));
    refollow((writer, table), &dial, (&mut links, &mut edges), first).await;
    probe(format!("edges {:?}", edges.iter().map(|e| e.0.0).collect::<Vec<_>>()));
    let mut pushed = false; // a follower joining later missed rows: it gets no edge (`Writers::take`)
    loop {
        let set = tokio::select! {
            msg = rows.recv() => {
                let Some(msg) = msg else { break };
                pushed |= matches!(msg, Msg::Rows { .. } | Msg::Void(_));
                let (mut set, mut sends) = (None, Box::pin(join_all(edges.iter().map(|e| e.1.send(msg.clone())))));
                let sent = loop {
                    tokio::select! {
                        sent = &mut sends => break sent,
                        Some(now) = followers.recv() => {
                            for e in edges.iter().filter(|e| !now.iter().any(|f| f.generation == e.0)) {
                                e.1.fail("the follower left").await;
                            }
                            set = Some(now);
                        }
                    }
                };
                drop(sends);
                edges = edges.into_iter().zip(sent).filter_map(|(e, sent)| sent.is_ok().then_some(e)).collect();
                drop(out.send(msg).await);
                set
            }
            Some(now) = followers.recv() => Some(now),
        };
        if let Some(now) = &set {
            probe(format!(
                "set {:?} pushed {pushed} edges {:?}",
                now.iter().map(|f| f.generation.0).collect::<Vec<_>>(),
                edges.iter().map(|e| e.0.0).collect::<Vec<_>>()
            ));
        }
        if let Some(now) = set {
            let now = now.into_iter().filter(|f| !pushed || edges.iter().any(|e| e.0 == f.generation));
            let now = now.collect();
            refollow((writer, table), &dial, (&mut links, &mut edges), now).await
        }
    }
    for (_, edge) in edges {
        edge.close().await;
    }
}

/// Replaces the follower set: closes the edges of followers that left, opens one per new one.
async fn refollow(
    (writer, table): (GenId, TableId),
    dial: &Dial,
    (links, edges): (&mut BTreeMap<String, Arc<Link>>, &mut Edges),
    now: Vec<Follower>,
) {
    let (gone, kept): (Edges, Edges) =
        std::mem::take(edges).into_iter().partition(|e| !now.iter().any(|f| f.generation == e.0));
    *edges = kept;
    for (_, edge) in gone {
        edge.close().await;
    }
    let new: Vec<Follower> = now.into_iter().filter(|f| !edges.iter().any(|e| e.0 == f.generation)).collect();
    for f in new {
        let link = match links.get(&f.addr) {
            Some(link) => link.clone(),
            None => match dial(f.addr.clone()).await {
                Ok(link) => links.entry(f.addr.clone()).or_insert(Arc::new(link)).clone(),
                Err(_) => continue,
            },
        };
        let name = format!("edge/{}/{}/{}", writer.0, table.0, f.generation.0);
        let Ok(edge) = link.open(&name).await else { continue };
        if edge.send(Msg::Push(Push { table, writer })).await.is_ok() {
            edges.push((f.generation, edge));
        }
    }
}

/// Dials a peer's data address: a unix socket path, else `host:port` over TCP+TLS trusting the
/// cluster's CA (`Link::dial_trusted`).
pub(crate) fn dial(addr: String) -> BoxFuture<'static, Result<Link>> {
    Box::pin(async move {
        match addr.strip_prefix("unix:").unwrap_or(&addr) {
            path if path.starts_with('/') => Link::dial(std::path::Path::new(path)).await,
            tcp => Link::dial_trusted(tcp).await,
        }
    })
}

/// A chain driver's host: its op's worker slots, checkpoints of the lease's stored chains and of
/// its own (`packed`), and second passes over its inputs (`rescan`).
pub(crate) struct Calls {
    pub(crate) slots: crate::procs::Slots<'static>,
    pub(crate) store: Store,
    pub(crate) lease: Arc<crate::engine::Lease>,
    pub(crate) packed: crate::publish::Packed,
    pub(crate) inputs: Vec<crate::engine::InputSpec>,
}

impl crate::bucket::Host for Calls {
    fn call(&self, call: fg_model::wire::Call) -> BoxFuture<'_, Result<Box<dyn crate::bucket::Reply>>> {
        Box::pin(async move { Ok(Box::new(self.slots.call(call).await?) as Box<dyn crate::bucket::Reply>) })
    }
    fn blob<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, Result<Vec<u8>>> {
        let packed = self.packed.lock().unwrap().get(hash).cloned();
        Box::pin(async move {
            let Some((span, put)) = packed else {
                return checkpoint(&self.store, &self.lease.state.chains, hash).await;
            };
            put.await.map_err(|e| Error::Failed(format!("checkpoint {hash}: {e}")))?;
            Ok(fg_store::blobs::read(&self.store, span, 0..span.len).await?.to_vec())
        })
    }
    fn give_back(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.slots.give_back())
    }
    fn actor(&self, init: fg_model::wire::Init) -> BoxFuture<'_, Result<Box<dyn crate::bucket::Reply>>> {
        Box::pin(async move { Ok(Box::new(self.slots.actor(init).await?) as Box<dyn crate::bucket::Reply>) })
    }
    /// A second pass over input `table`: its committed rows at the lease version, with the
    /// columns its first pass reads, then `Mark::End`; the lease's region applies to the first.
    fn rescan(&self, table: TableId) -> futures::stream::BoxStream<'static, Result<Msg>> {
        let spec = self.inputs.iter().find(|i| i.table == table).cloned();
        let spec = spec.unwrap_or(crate::engine::InputSpec { table, ordered: true, columns: vec![] });
        let region = self.inputs.first().is_some_and(|i| i.table == table);
        crate::feed::Rescan::new(self.store.clone(), self.lease.clone(), &spec, region).pass()
    }
}

/// The bytes of checkpoint `hash`, a stored chain's restart state, read from where `chains` place it.
pub(crate) async fn checkpoint(store: &Store, chains: &[ChainStart], hash: &str) -> Result<Vec<u8>> {
    let placed = chains.iter().flat_map(|c| c.links.iter().zip(&c.state_at));
    let at = placed.filter(|(l, _)| l.state.as_deref() == Some(hash)).find_map(|(_, at)| *at);
    let at = at.ok_or_else(|| Error::NotFound(format!("checkpoint {hash}")))?;
    let span = fg_model::formats::blob_span(&at);
    Ok(fg_store::blobs::read(store, span, 0..span.len).await?.to_vec())
}

#[cfg(test)]
#[path = "tests/upload.rs"]
mod tests;
