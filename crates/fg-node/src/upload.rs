//! Upload window / outbox (core-model §3, S23), live follower push (O-D5), and chain `Calls` host.

use fg_link::{Link, Stream};
use fg_model::{
    Error, Result,
    ids::{FileId, GenId, TableId},
    wire::{ChainStart, Follower, Msg, Push, Round},
};
use fg_store::objstore::Store;
use futures::{
    StreamExt, TryStreamExt,
    future::{BoxFuture, join_all},
};
use std::{
    collections::{BTreeMap, VecDeque},
    future::Future,
    ops::Range,
    sync::{Arc, Mutex, MutexGuard, Weak},
    time::Duration,
};
use tokio::{
    sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc},
    time::Instant,
};

#[derive(Clone)]
pub struct Window {
    bytes: Arc<Semaphore>,
    budget: u32,
}

pub struct Held(#[allow(dead_code)] OwnedSemaphorePermit);

impl Window {
    pub fn new(budget: u64) -> Window {
        let budget = u32::try_from(budget).unwrap_or(u32::MAX);
        Window { bytes: Arc::new(Semaphore::new(budget as usize)), budget }
    }

    fn clamp(&self, bytes: u64) -> u32 {
        u32::try_from(bytes).unwrap_or(u32::MAX).min(self.budget)
    }

    pub fn try_hold(&self, bytes: u64) -> Option<Held> {
        self.bytes.clone().try_acquire_many_owned(self.clamp(bytes)).ok().map(Held)
    }

    pub fn depth(&self) -> f64 {
        1.0 - self.bytes.available_permits() as f64 / self.budget.max(1) as f64
    }

    pub async fn hold(&self, bytes: u64) -> Held {
        Held(self.bytes.clone().acquire_many_owned(self.clamp(bytes)).await.expect("window open"))
    }
}

pub struct Outbox {
    window: Window,
    state: Mutex<State>,
    acked: Notify,
    ids: Arc<(Mutex<VecDeque<Range<u64>>>, Notify)>,
    siblings: Arc<Mutex<BTreeMap<TableId, Weak<Outbox>>>>,
}

#[derive(Default)]
struct State {
    held: BTreeMap<u64, Vec<Held>>,
    acked: u64,
    full: bool,
    waits: usize,
    since: Option<Instant>,
}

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

    pub fn sibling(&self) -> Arc<Outbox> {
        let (window, ids, siblings) = (self.window.clone(), self.ids.clone(), self.siblings.clone());
        Arc::new(Outbox { window, state: Mutex::default(), acked: Notify::new(), ids, siblings })
    }

    pub fn join(self: &Arc<Self>, t: TableId) {
        self.siblings.lock().unwrap().insert(t, Arc::downgrade(self));
    }

    pub fn siblings_acked(&self, seqs: &[(TableId, u64)]) {
        let siblings = self.siblings.lock().unwrap();
        seqs.iter()
            .filter_map(|(t, s)| Some((siblings.get(t)?.upgrade()?, *s)))
            .for_each(|(o, seq)| o.ack(seq, 0..0));
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    pub fn try_hold(&self, bytes: u64) -> Option<Held> {
        let held = self.window.try_hold(bytes);
        self.state().full |= held.is_none();
        held
    }

    pub async fn hold(&self, bytes: u64) -> Held {
        let _wait = self.wait();
        self.window.hold(bytes).await
    }

    pub async fn waiting<T>(&self, send: impl Future<Output = T>) -> T {
        let wait = self.wait();
        let done = send.await;
        self.progress();
        drop(wait);
        done
    }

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

    pub async fn stalled(&self, deadline: Duration) {
        loop {
            let left = self.state().since.map(|t| deadline.saturating_sub(t.elapsed()));
            match left {
                Some(left) if left.is_zero() => return,
                Some(left) => tokio::time::sleep(left).await,
                None => tokio::time::sleep(deadline).await,
            }
        }
    }

    pub fn round(&self) -> Round {
        if self.state().full { Round::Now } else { Round::Interval }
    }

    pub fn sent(&self, seq: u64, held: Vec<Held>) {
        let mut s = self.state();
        s.held.insert(seq, held);
        s.full = false;
    }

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

    pub async fn settled(&self, seq: u64) {
        let _wait = self.wait();
        loop {
            let acked = self.acked.notified();
            tokio::pin!(acked);
            acked.as_mut().enable();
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

    pub fn spare(&self) -> bool {
        self.ids.0.lock().unwrap().iter().map(|b| b.end - b.start).sum::<u64>() > 1
    }

    pub fn has_id(&self) -> bool {
        self.ids.0.lock().unwrap().iter().any(|b| !b.is_empty())
    }

    pub async fn id(&self) -> FileId {
        let _wait = self.wait();
        loop {
            let refilled = self.ids.1.notified();
            tokio::pin!(refilled);
            refilled.as_mut().enable();
            if let Some(id) = self.try_id() {
                return id;
            }
            refilled.await;
        }
    }
}

pub(crate) type Dial = Arc<dyn Fn(String) -> BoxFuture<'static, Result<Link>> + Send + Sync>;
type Edges = Vec<(GenId, Stream)>;

pub(crate) async fn push(
    (writer, table): (GenId, TableId),
    dial: Dial,
    mut rows: mpsc::Receiver<Msg>,
    mut followers: mpsc::Receiver<Vec<Follower>>,
    out: mpsc::Sender<Msg>,
) {
    let (mut links, mut edges): (BTreeMap<String, Arc<Link>>, Edges) = Default::default();
    let Some(first) = followers.recv().await else { return };
    refollow((writer, table), &dial, (&mut links, &mut edges), first).await;
    let mut pushed = false;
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
        if let Some(now) = set {
            let now =
                now.into_iter().filter(|f| !pushed || edges.iter().any(|e| e.0 == f.generation)).collect();
            refollow((writer, table), &dial, (&mut links, &mut edges), now).await
        }
    }
    for (_, edge) in edges {
        edge.close().await;
    }
}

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
    for f in now {
        if edges.iter().any(|e| e.0 == f.generation) {
            continue;
        }
        let link = match links.get(&f.addr) {
            Some(link) => link.clone(),
            None => match dial(f.addr.clone()).await {
                Ok(link) => links.entry(f.addr.clone()).or_insert(Arc::new(link)).clone(),
                Err(_) => continue,
            },
        };
        let Ok(edge) = link.open(&format!("edge/{}/{}/{}", writer.0, table.0, f.generation.0)).await else {
            continue;
        };
        if edge.send(Msg::Push(Push { table, writer })).await.is_ok() {
            edges.push((f.generation, edge));
        }
    }
}

pub(crate) fn dial(addr: String) -> BoxFuture<'static, Result<Link>> {
    Box::pin(async move {
        match addr.strip_prefix("unix:").unwrap_or(&addr) {
            path if path.starts_with('/') => Link::dial(std::path::Path::new(path)).await,
            tcp => Link::dial_trusted(tcp).await,
        }
    })
}

pub(crate) struct Calls {
    pub(crate) slots: crate::procs::Slots<'static>,
    pub(crate) store: Store,
    pub(crate) lease: Arc<crate::engine::Lease>,
    pub(crate) packed: crate::publish::Packed,
    pub(crate) inputs: Vec<crate::engine::InputSpec>,
    pub(crate) watched: crate::feed::merge::Watched,
}

impl crate::bucket::Host for Calls {
    fn call(&self, call: fg_model::wire::Call) -> BoxFuture<'_, Result<Box<dyn crate::bucket::Reply>>> {
        Box::pin(async move { Ok(Box::new(self.slots.call(call).await?) as Box<dyn crate::bucket::Reply>) })
    }
    fn blob<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, Result<Vec<u8>>> {
        let packed = self.packed.lock().unwrap().get(hash).cloned();
        Box::pin(async move {
            let Some((span, put, mem)) = packed else {
                return checkpoint(&self.store, &self.lease.state.chains, hash).await;
            };
            if let Some(bytes) = mem {
                return Ok(bytes.to_vec());
            }
            put.await.map_err(|e| Error::Failed(format!("checkpoint {hash}: {e}")))?;
            Ok(crate::storage::read_blob(&self.store, span, 0..span.len).await?.to_vec())
        })
    }
    fn give_back(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.slots.give_back())
    }
    fn actor(&self, init: fg_model::wire::Init) -> BoxFuture<'_, Result<Box<dyn crate::bucket::Reply>>> {
        Box::pin(async move { Ok(Box::new(self.slots.actor(init).await?) as Box<dyn crate::bucket::Reply>) })
    }
    fn rescan(&self, table: TableId) -> futures::stream::BoxStream<'static, Result<Msg>> {
        let lease_v = self.lease.lance.iter().find(|l| l.0 == table).map_or(0, |l| l.1);
        if let Some(v) = self.watched.lock().unwrap().get(&table).copied().filter(|&v| v > lease_v) {
            let store = self.store.clone();
            return futures::stream::once(async move {
                let schema = crate::storage::table_schema(&store, table, v).await?;
                let names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
                let cols: Vec<&str> = names.iter().map(String::as_str).collect();
                let rows = crate::storage::scan_after(&store, table, v, None, &cols).await?;
                Ok::<_, Error>(
                    rows.map(|r| r.map(|batch| Msg::Rows { batch, file: FileId(0) }))
                        .chain(futures::stream::once(async { Ok(Msg::Mark(fg_model::wire::Mark::End)) })),
                )
            })
            .try_flatten()
            .boxed();
        }
        let spec = self
            .inputs
            .iter()
            .find(|i| i.table == table)
            .cloned()
            .unwrap_or(crate::engine::InputSpec { table, ordered: true, columns: vec![] });
        let region = self.inputs.first().is_some_and(|i| i.table == table);
        crate::feed::Rescan::new(self.store.clone(), self.lease.clone(), &spec, region).pass()
    }
}

pub(crate) async fn checkpoint(store: &Store, chains: &[ChainStart], hash: &str) -> Result<Vec<u8>> {
    let at = chains
        .iter()
        .flat_map(|c| &c.links)
        .filter(|l| l.state.as_deref() == Some(hash))
        .find_map(|l| l.state_at)
        .ok_or_else(|| Error::NotFound(format!("checkpoint {hash}")))?;
    let span = fg_model::formats::blob_span(&at);
    Ok(crate::storage::read_blob(store, span, 0..span.len).await?.to_vec())
}
pub(crate) use crate::feed::inbox::spawn_acks;
#[cfg(test)]
#[path = "tests/upload.rs"]
mod tests;
