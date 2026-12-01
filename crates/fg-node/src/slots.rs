//! Worker calls (contracts §5.3, K2): a stage's `Slots` and one `CallStream` per call, each with
//! its temporary directory (`tmpdir`). Live scaling (`fg worker scale`) grows a stage's slots to
//! the node's target for its worker on the next call, and drains the newest beyond it.

use crate::budget::Gate;
use crate::procs::{CallStream, Procs, Shared, Tag, Worker};
use crate::tmpdir::Tmp;
use fg_link::Link;
use fg_model::ids::Key;
use fg_model::wire::{Call, Init, Msg};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use futures::{FutureExt, future::BoxFuture};
use std::collections::{BTreeMap, BTreeSet};
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::Instant;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Open calls per slot unless `depth` says otherwise: concurrency 1 × 4 (K2).
const IN_FLIGHT: usize = 4;

/// Starts a worker for a slot (K2).
pub(crate) type Start = Box<dyn Fn() -> BoxFuture<'static, Result<Worker>> + Send + Sync>;

/// What a caller hears of its call's turn: once it holds a slot (`roomed`), then once it is sent.
pub(crate) struct Turn {
    pub(crate) roomed: tokio::sync::oneshot::Sender<()>,
    pub(crate) sent: tokio::sync::oneshot::Sender<()>,
}

/// Node-local call stream numbers (`call/<n>`).
static CALLS: AtomicU64 = AtomicU64::new(0);

/// One slot: its open-call permits and its worker.
type Held = Arc<(Arc<Semaphore>, tokio::sync::Mutex<Slot>)>;

/// Where a live worker is, for the node's cap (`procs::tend`): out of any slot; in a stage's slot
/// whose calls hold permits of `room` (`depth` in all; none before its first call), last called
/// `since`; or stopped idle there by the cap, its slot starting a new one at its next call.
#[derive(Default)]
pub(crate) enum Use {
    #[default]
    Taken,
    Slot {
        room: Option<(Weak<Semaphore>, usize)>,
        since: Instant,
    },
    Stopped,
}

impl Use {
    /// Since when it waits in its slot with no call open there.
    pub(crate) fn idle(&self) -> Option<Instant> {
        let Use::Slot { room, since } = self else { return None };
        let free = |r: &(Weak<Semaphore>, usize)| r.0.upgrade().is_none_or(|s| s.available_permits() == r.1);
        room.as_ref().is_none_or(free).then_some(*since)
    }
}

impl Tag {
    /// A stage's slot holds it, and a call takes `room` there; false once the cap stopped it.
    fn enter(&self, room: Option<(&Arc<Semaphore>, u32)>) -> bool {
        let mut using = self.using.lock().unwrap();
        let up = !matches!(*using, Use::Stopped);
        if up {
            let room = room.map(|(s, n)| (Arc::downgrade(s), n as usize));
            *using = Use::Slot { room, since: Instant::now() };
        }
        up
    }

    /// Stops it while it waits in its slot with no call (the node's cap, `procs::tend`).
    pub(crate) fn stop_idle(&self) {
        let mut using = self.using.lock().unwrap();
        if using.idle().is_some() && (*using = Use::Stopped, self.kill_mark()).1 {
            self.signal(libc::SIGKILL);
        }
    }
}

/// A stage's worker slots. `call` (K2) gives each call its own stream on the next slot with room,
/// at most `depth` per slot. A slot whose worker was lost gets a new one from `spawn` before its
/// next call, and its old one is killed; when that start fails, the slot stays down rather than
/// retrying. A draining slot takes no new call.
#[derive(Default)]
pub(crate) struct Slots<'a> {
    slots: RwLock<Vec<Held>>,
    /// The worker name and the node's scale targets (`Procs::scale`) it grows to, one grower at
    /// a time.
    scale: Option<(String, Arc<Shared>)>,
    growing: tokio::sync::Mutex<()>,
    spawn: Option<Start>,
    next: AtomicUsize,
    depth: u32,
    tmp: Option<Arc<Tmp>>,
    gate: Option<Gate>,
    blobs: Option<(Store, crate::serve::Puts)>,
    /// The instances calls may name (`Call.instance`), sent as `Init` once per process.
    instances: Mutex<BTreeMap<Key, Init>>,
    /// Where its workers' output goes while it holds them, and the op it runs.
    logs: Option<crate::tmpdir::Owner>,
    /// The node's pool its idle workers go back to (`give_back`).
    pool: Option<Arc<Procs>>,
    feeds: Option<Arc<crate::range::pass::Feeds>>,
    _borrow: PhantomData<&'a ()>,
}

#[derive(Default)]
struct Slot {
    link: Option<Arc<Link>>,
    worker: Option<Worker>,
    lost: Arc<AtomicBool>,
    /// Why it takes no call: its worker could not start, drained or was released.
    down: Option<String>,
    /// The instances its process holds; a new process starts with none.
    held: Arc<Mutex<BTreeSet<Key>>>,
    /// Its worker while it starts (`Slots::starting`): the first call waits for it.
    starting: Option<tokio::task::JoinHandle<Result<Worker>>>,
    lazy: bool, // its worker starts at its first call (`Slots::starting`)
}

impl Slot {
    fn new(link: Option<Arc<Link>>, worker: Option<Worker>) -> Slot {
        let link = link.or_else(|| worker.as_ref().map(|w| w.link.clone()));
        Slot { link, worker, ..Slot::default() }
    }
}

impl<'a> Slots<'a> {
    /// `n` slots, the first `warm` of whose workers start in the background, so the lease reads its
    /// input meanwhile (a failed start fails the slot's first call with its error, and the slot
    /// stays down); the others start at their first call, so a stage that only hits starts none.
    pub(crate) fn starting(n: usize, warm: usize, start: Start) -> Slots<'a> {
        let begun = || tokio::spawn(start().map(|w| w.inspect(|w| _ = w.tag.enter(None))));
        let slot = |i| Slot { starting: (i < warm).then(&begun), lazy: i >= warm, ..Slot::default() };
        let slots: Vec<Slot> = (0..n).map(slot).collect();
        Slots::of(slots.into_iter(), Some(start))
    }

    /// Slots over worker links with no process: test fakes, and `drivers::refusing`.
    pub(crate) fn over(links: Vec<Link>) -> Slots<'a> {
        Slots::of(links.into_iter().map(|l| Slot::new(Some(Arc::new(l)), None)), None)
    }

    fn of(slots: impl Iterator<Item = Slot>, spawn: Option<Start>) -> Slots<'a> {
        let slot = |s| Arc::new((Arc::new(Semaphore::new(IN_FLIGHT)), tokio::sync::Mutex::new(s)));
        let slots = RwLock::new(slots.map(slot).collect());
        let mut s = Slots::default();
        (s.slots, s.spawn, s.depth) = (slots, spawn, IN_FLIGHT as u32);
        s
    }

    /// Its workers' output lines go to the running lease's logs (`tmpdir::lease_logs`) as `op`'s.
    pub(crate) fn op(mut self, op: &str) -> Slots<'a> {
        self.logs = crate::tmpdir::lease_logs().map(|l| (l, Arc::from(op)));
        self
    }

    /// At most `n` open calls per slot: the op's `concurrency` × 4.
    pub(crate) fn depth(mut self, n: u32) -> Slots<'a> {
        self.depth = n.max(1);
        for s in self.slots.get_mut().unwrap().iter_mut() {
            let slot = Arc::get_mut(s).expect("slots are not shared while built");
            slot.0 = Arc::new(Semaphore::new(self.depth as usize));
        }
        self
    }

    /// Grows to the node's scale target for worker `name` (`fg worker scale`) on the next call.
    pub(crate) fn scaled(mut self, shared: Arc<Shared>, name: Option<String>) -> Slots<'a> {
        self.scale = name.map(|n| (n, shared));
        self
    }

    fn slot(&self, i: usize) -> Arc<(Arc<Semaphore>, tokio::sync::Mutex<Slot>)> {
        self.slots.read().unwrap()[i].clone()
    }

    /// Starts slots up to the scale target of its worker, if one was set above its count.
    async fn grow(&self) {
        let Some((name, shared)) = &self.scale else { return };
        let target = shared.scales.lock().unwrap().get(name).copied().unwrap_or(0);
        if self.slots.read().unwrap().len() >= target {
            return;
        }
        let (_one, Some(spawn)) = (self.growing.lock().await, &self.spawn) else { return };
        while self.slots.read().unwrap().len() < target {
            let Ok(worker) = spawn().await else { return };
            let semaphore = Arc::new(Semaphore::new(self.depth as usize));
            let slot = (semaphore, tokio::sync::Mutex::new(Slot::new(None, Some(worker))));
            self.slots.write().unwrap().push(Arc::new(slot));
        }
    }

    /// Gives each call a `TMPDIR` under `tmp`.
    pub(crate) fn tmp(mut self, tmp: Arc<Tmp>) -> Slots<'a> {
        self.tmp = Some(tmp);
        self
    }

    /// Answers its calls' blob requests (`serve::past_blobs`) from `store`, keeping puts in `puts`.
    pub(crate) fn blobs(mut self, store: Store, puts: crate::serve::Puts) -> Slots<'a> {
        self.blobs = Some((store, puts));
        self
    }

    /// Its calls that take streams are fed each pass they open (`pass::Feeds`).
    pub(crate) fn fed(mut self, feeds: Option<Arc<crate::range::pass::Feeds>>) -> Slots<'a> {
        self.feeds = feeds;
        self
    }

    /// Its idle workers go back to `procs` (`give_back`).
    pub(crate) fn pooled(mut self, procs: Arc<Procs>) -> Slots<'a> {
        self.pool = Some(procs);
        self
    }

    /// Waits on the node's budget `gate` before each new call; open calls continue.
    pub(crate) fn gate(mut self, gate: Gate) -> Slots<'a> {
        self.gate = Some(gate);
        self
    }

    /// Registers the instance that calls naming `key` run on (a class op's `Init`).
    pub(crate) fn instance(&self, key: Key, init: Init) {
        self.instances.lock().unwrap().insert(key, init);
    }

    /// Opens `call`'s stream on the next slot with room and sends it, after the `Init` of its
    /// instance when the slot's process does not hold that yet.
    pub(crate) async fn call(&self, call: Call) -> Result<CallStream> {
        self.call_in_turn(call, None).await
    }

    /// `call`, telling `turn` once it holds a slot and once it is sent.
    pub(crate) async fn call_in_turn(&self, mut call: Call, turn: Option<Turn>) -> Result<CallStream> {
        futures::future::OptionFuture::from(self.gate.as_ref().map(|g| g.admit())).await;
        let fed = self.feeds.clone().filter(|_| !call.streams.is_empty()).map(crate::range::pass::Fed::new);
        let dir = self.tmp.as_ref().map(|t| t.call()).transpose()?;
        call.tmpdir = dir.as_ref().map(|d| d.path().display().to_string()).unwrap_or_default();
        if let Some((store, _)) = &self.blobs {
            fg_store::blobs::ahead(store, &call.args);
        }
        let init = call.instance.and_then(|k| Some((k, self.instances.lock().unwrap().get(&k)?.clone())));
        let mut stream = self.open(init, Some(Msg::Call(Box::new(call))), turn).await?;
        (stream._dir, stream.fed) = (dir, fed);
        Ok(stream)
    }

    /// Opens an actor's stream and sends its `Init`; its `ActorCall`s follow on it, and a raised
    /// method call does not end it.
    pub(crate) async fn actor(&self, init: Init) -> Result<CallStream> {
        let mut stream = self.open(Some((init.instance, init)), None, None).await?;
        stream.actor = true;
        Ok(stream)
    }

    async fn open(
        &self,
        init: Option<(Key, Init)>,
        call: Option<Msg>,
        turn: Option<Turn>,
    ) -> Result<CallStream> {
        let (i, _permit) = self.room().await?;
        let sent = turn.map(|t| (t.roomed.send(()).ok(), t.sent).1);
        let (link, lost, tag, held) = {
            let cell = self.slot(i);
            let mut slot = cell.1.lock().await;
            if std::mem::take(&mut slot.lazy) {
                slot.starting = self.spawn.as_ref().map(|s| tokio::spawn(s()));
            }
            if let Some(started) = slot.starting.take() {
                let started = started.await.map_err(|e| Error::Failed(format!("worker start: {e}")));
                match started.and_then(|w| w) {
                    Ok(worker) => *slot = Slot::new(None, Some(worker)),
                    Err(e) => return Err((slot.down = Some(e.to_string()), e).1),
                }
            }
            let room = || Some((&cell.0, self.depth));
            if slot.worker.as_ref().is_some_and(|w| !w.tag.enter(room())) || slot.lost.load(Relaxed) {
                self.respawn(&mut slot).await; // lost, or stopped idle by the node's cap (`procs::tend`)
                slot.worker.iter().for_each(|w| _ = w.tag.enter(room()));
            }
            let link = slot.link.clone().filter(|_| slot.down.is_none());
            let link = link.ok_or_else(|| Error::Transient("the slot's worker could not start".into()))?;
            (link, slot.lost.clone(), slot.worker.as_ref().map(|w| w.tag.clone()), slot.held.clone())
        };
        if let (Some(tag), Some(logs)) = (&tag, &self.logs) {
            tag.out.own(logs.clone());
            if let Some(Msg::Call(c)) = call.as_ref().filter(|_| tag.lang == "python") {
                logs.0.called(c.call_key.to_string()); // the Python worker marks each call's output
            }
        }
        let init = init.filter(|(k, _)| call.is_none() || held.lock().unwrap().insert(*k));
        let lose =
            |e: Error| (lost.store(true, Relaxed), Error::Transient(format!("the worker is lost: {e}"))).1;
        let stream = link.open(&format!("call/{}", CALLS.fetch_add(1, Relaxed))).await.map_err(lose)?;
        let bundle = tag.as_ref().and_then(|t| t.serving.lock().unwrap().bundle.clone());
        for mut m in init.map(|i| Msg::Init(i.1)).into_iter().chain(call) {
            match &mut m {
                Msg::Init(i) => i.bundle.clone_from(&bundle),
                Msg::Call(c) => c.bundle.clone_from(&bundle),
                _ => {}
            }
            stream.send(m).await.map_err(lose)?;
        }
        if let Some(s) = sent {
            s.send(()).ok();
        }
        let (done, blobs, stream) = (AtomicBool::new(false), self.blobs.clone(), Arc::new(stream));
        Ok(CallStream { stream, fed: None, lost, tag, done, actor: false, blobs, _permit, _dir: None })
    }

    /// The first slot from the round-robin start with room: an idle one whose worker is up or starting,
    /// then a cold one (a call meanwhile starts its own worker), then a busy one; else a wait.
    pub(crate) async fn room(&self) -> Result<(usize, OwnedSemaphorePermit)> {
        self.grow().await;
        let (n, start) = (self.slots.read().unwrap().len(), self.next.fetch_add(1, Relaxed));
        let (mut open, mut why, order) = (vec![], None, (0..n).map(|k| (start + k) % n));
        let passes = [(false, true), (true, false), (false, false)]; // (cold, idle only)
        for ((cold, idle), i) in passes.into_iter().flat_map(|p| order.clone().map(move |i| (p, i))) {
            let cell = self.slot(i);
            let Ok(mut slot) = cell.1.try_lock() else {
                _ = (!cold && !idle).then(|| open.push(i)); // a call holds it while its worker starts: busy
                continue;
            };
            if slot.down.is_some() {
                why = why.or(slot.down.clone());
                continue;
            }
            let free = cell.0.available_permits() == self.depth as usize;
            let draining = slot.worker.as_ref().is_some_and(|w| w.tag.draining.load(Relaxed));
            if draining && free {
                slot.worker.take().map(|w| tokio::spawn(w.kill()));
                slot.down = Some("its worker drained".into());
            }
            let stopped = |w: &Worker| matches!(*w.tag.using.lock().unwrap(), Use::Stopped);
            if draining || cold != (slot.lazy || slot.worker.as_ref().is_some_and(stopped)) || idle && !free {
                continue;
            }
            match cell.0.clone().try_acquire_owned() {
                Ok(permit) => return Ok((i, permit)),
                Err(_) => open.push(i),
            }
        }
        let i = *open.first().ok_or_else(|| {
            Error::Transient(format!("every worker slot is down: {}", why.unwrap_or_default()))
        })?;
        Ok((i, self.slot(i).0.clone().acquire_owned().await.expect("slot semaphores stay open")))
    }

    async fn respawn(&self, slot: &mut Slot) {
        let Some(spawn) = &self.spawn else { return slot.down = Some("it has no worker".into()) };
        if slot.down.is_some() {
            return;
        }
        let worker = match spawn().await {
            Ok(worker) => worker,
            Err(e) => return slot.down = Some(format!("its worker could not start: {e}")),
        };
        let old = std::mem::replace(slot, Slot::new(None, Some(worker))).worker;
        old.map(|w| tokio::spawn(w.kill()));
    }

    /// Takes the worker processes out, each with whether it is idle and works; the slots stay down.
    pub(crate) async fn release(&self) -> Vec<(Worker, bool)> {
        let mut out = vec![];
        let slots = self.slots.read().unwrap().clone();
        for cell in slots {
            let (open, slot) = &*cell;
            let mut s = slot.lock().await;
            if let Some(started) = s.starting.take()
                && let Ok(Ok(worker)) = started.await
            {
                *s = Slot::new(None, Some(worker));
            }
            let up = !s.lost.load(Relaxed) && open.available_permits() == self.depth as usize;
            out.extend((s.down = Some("its worker was released".into()), s.worker.take()).1.map(|w| (w, up)));
        }
        out
    }

    /// Gives the idle workers that work back to the pool now, rather than when the last holder of
    /// the slots drops them; the others are killed.
    pub(crate) async fn give_back(&self) {
        for (w, up) in self.release().await {
            match (&self.pool, up) {
                (Some(procs), true) => procs.give(w),
                _ => w.kill().await,
            }
        }
    }
}

#[cfg(test)]
#[path = "tests/slots.rs"]
mod tests;
