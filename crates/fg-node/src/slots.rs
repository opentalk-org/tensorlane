//! Worker calls (contracts §5.3, K2): a stage's `Slots` and one `CallStream` per call, each with
//! its temporary directory (`tmpdir`). Live scaling (`fg worker scale`) grows a stage's slots to
//! the node's target for its worker on the next call, and drains the newest beyond it.

use crate::budget::Gate;
use crate::procs::{Shared, Tag, Worker};
use crate::tmpdir::{CallDir, Tmp};
use fg_link::{Link, Stream};
use fg_model::ids::Key;
use fg_model::wire::{Call, Init, Mark, Msg};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use futures::future::BoxFuture;
use std::collections::{BTreeMap, BTreeSet};
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, RwLock};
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
    lazy: bool, // its worker starts at its first call (`Slots::lazy`)
}

impl Slot {
    fn new(link: Option<Arc<Link>>, worker: Option<Worker>) -> Slot {
        let link = link.or_else(|| worker.as_ref().map(|w| w.link.clone()));
        Slot { link, worker, ..Slot::default() }
    }
}

impl<'a> Slots<'a> {
    /// Slots over started workers; `start` replaces a lost one.
    #[cfg(test)]
    pub(crate) fn start(workers: Vec<Worker>, start: Start) -> Slots<'a> {
        Slots::of(workers.into_iter().map(|w| Slot::new(None, Some(w))), Some(start))
    }

    /// `n` slots whose workers start in the background, so the lease reads its input meanwhile; a
    /// failed start fails the slot's first call with its error, and the slot stays down.
    pub(crate) fn starting(n: usize, start: Start) -> Slots<'a> {
        let slot = |_| Slot { starting: Some(tokio::spawn(start())), ..Slot::new(None, None) };
        let slots: Vec<Slot> = (0..n).map(slot).collect();
        Slots::of(slots.into_iter(), Some(start))
    }

    /// `n` slots whose workers start at their first call, so a stage that only hits starts none.
    pub(crate) fn lazy(n: usize, start: Start) -> Slots<'a> {
        Slots::of((0..n).map(|_| Slot { lazy: true, ..Slot::default() }), Some(start))
    }

    /// Slots over worker links with no process: test fakes, and `drivers::refusing`.
    pub(crate) fn over(links: Vec<Link>) -> Slots<'a> {
        Slots::of(links.into_iter().map(|l| Slot::new(Some(Arc::new(l)), None)), None)
    }

    fn of(slots: impl Iterator<Item = Slot>, spawn: Option<Start>) -> Slots<'a> {
        let slot = |s| Arc::new((Arc::new(Semaphore::new(IN_FLIGHT)), tokio::sync::Mutex::new(s)));
        let slots = RwLock::new(slots.map(slot).collect());
        Slots { slots, spawn, depth: IN_FLIGHT as u32, ..Slots::default() }
    }

    /// Its workers' output lines go to the running lease's logs (`tmpdir::lease_logs`) as `op`'s.
    pub(crate) fn op(mut self, op: &str) -> Slots<'a> {
        self.logs = crate::tmpdir::lease_logs().map(|l| (l, Arc::from(op)));
        self
    }

    /// At most `n` open calls per slot: the op's `concurrency` × 4.
    pub(crate) fn depth(mut self, n: u32) -> Slots<'a> {
        self.depth = n.max(1);
        let slots = self.slots.get_mut().unwrap();
        for s in slots.iter_mut() {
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
        let _one = self.growing.lock().await;
        while self.slots.read().unwrap().len() < target {
            let Some(Ok(worker)) =
                futures::future::OptionFuture::from(self.spawn.as_ref().map(|s| s())).await
            else {
                return;
            };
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
        let dir = self.tmp.as_ref().map(|t| t.call()).transpose()?;
        call.tmpdir = dir.as_ref().map(|d| d.path().display().to_string()).unwrap_or_default();
        if let Some((store, _)) = &self.blobs {
            fg_store::blobs::ahead(store, &call.args);
        }
        let init = call.instance.and_then(|k| Some((k, self.instances.lock().unwrap().get(&k)?.clone())));
        let mut stream = self.open(init, Some(Msg::Call(Box::new(call))), turn).await?;
        stream._dir = dir;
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
        let (i, permit) = self.room().await?;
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
            if slot.lost.load(Relaxed) {
                self.respawn(&mut slot).await;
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
        for m in init.map(|i| Msg::Init(i.1)).into_iter().chain(call) {
            stream.send(m).await.map_err(lose)?;
        }
        if let Some(s) = sent {
            s.send(()).ok();
        }
        let done = AtomicBool::new(false);
        let blobs = self.blobs.clone();
        Ok(CallStream { stream, lost, tag, done, actor: false, blobs, _permit: permit, _dir: None })
    }

    /// The first slot from the round-robin start that has room, else a wait on the start slot.
    pub(crate) async fn room(&self) -> Result<(usize, OwnedSemaphorePermit)> {
        self.grow().await;
        let n = self.slots.read().unwrap().len();
        let start = self.next.fetch_add(1, Relaxed);
        let (mut open, mut why) = (vec![], None);
        for i in (0..n).map(|k| (start + k) % n) {
            let cell = self.slot(i);
            let mut slot = cell.1.lock().await;
            if slot.down.is_some() {
                why = why.or(slot.down.clone());
                continue;
            }
            if slot.worker.as_ref().is_some_and(|w| w.tag.draining.load(Relaxed)) {
                if cell.0.available_permits() == self.depth as usize {
                    slot.worker.take().map(|w| tokio::spawn(w.kill()));
                    slot.down = Some("its worker drained".into());
                }
                continue;
            }
            drop(slot);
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
}

/// One call's stream (K2). `recv` gives the reply messages and `None` after `Mark::End` or a
/// single `Error`. Dropping it closes the stream, which cancels an unfinished call, frees its
/// slot room and removes its `TMPDIR`.
pub(crate) struct CallStream {
    stream: Stream,
    lost: Arc<AtomicBool>,
    tag: Option<Arc<Tag>>,
    done: AtomicBool,
    /// An actor stream: only `Mark::End` or a close ends it.
    actor: bool,
    blobs: Option<(Store, crate::serve::Puts)>,
    _permit: OwnedSemaphorePermit,
    _dir: Option<CallDir>,
}

impl CallStream {
    pub(crate) async fn send(&self, m: Msg) -> Result<()> {
        match self.stream.send(m).await {
            Ok(()) => Ok(()),
            Err(e) => Err(self.lose(e).await),
        }
    }

    pub(crate) async fn recv(&self) -> Result<Option<Msg>> {
        if self.done.load(Relaxed) {
            return Ok(None);
        }
        let gone = Error::Transient("the worker closed the call stream before its end".into());
        match crate::serve::past_blobs(&self.stream, self.blobs.as_ref()).await {
            Ok(Some(Msg::Mark(Mark::End))) => (self.done.store(true, Relaxed), Ok(None)).1,
            Ok(Some(m @ Msg::Error { .. })) if !self.actor => (self.done.store(true, Relaxed), Ok(Some(m))).1,
            Ok(Some(m)) => Ok(Some(m)),
            Ok(None) => Err(self.lose(gone).await),
            Err(e) => Err(self.lose(e).await),
        }
    }

    /// Completes once an actor stream's process exited, whether or not the stream noticed.
    pub(crate) async fn exited(&self) {
        match self.tag.as_ref().filter(|_| self.actor) {
            Some(tag) => tag.exited().await,
            None => std::future::pending().await,
        }
    }

    /// Gives up on an unfinished call, as at its timeout: the slot replaces its worker before its
    /// next call, since a sync worker stuck in the call would hold up every later one. The other
    /// calls open on that worker fail as transient.
    pub(crate) fn abandon(self) {
        if !self.done.load(Relaxed) {
            self.lost.store(true, Relaxed);
        }
    }

    /// Marks the slot's worker lost; the error is `Oom` when the memory monitor, the kernel or the
    /// cgroup killed it.
    async fn lose(&self, e: Error) -> Error {
        self.lost.store(true, Relaxed);
        let oom = match &self.tag {
            Some(t) => t.oom.load(Relaxed) || t.killed_elsewhere().await,
            None => false,
        };
        match oom {
            true => Error::Oom(format!("the worker went over its memory limit: {e}")),
            false => Error::Transient(format!(
                "the worker is lost: {e}{}",
                self.tag.as_ref().map(|t| t.tail()).unwrap_or_default()
            )),
        }
    }
}

#[cfg(test)]
#[path = "tests/slots.rs"]
mod tests;
