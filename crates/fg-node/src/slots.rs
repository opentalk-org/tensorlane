//! Worker call slots (contracts §5.3, K2), scaling, and pooling.

pub(crate) use crate::procs::Use;
use crate::{
    budget::Gate,
    procs::{CallStream, Procs, Shared, Worker},
    tmpdir::Tmp,
};
use fg_link::Link;
use fg_model::{
    Error, Result,
    ids::Key,
    wire::{Call, Init, Msg},
};
use fg_store::objstore::Store;
use futures::{FutureExt, future::BoxFuture};
use std::collections::{BTreeMap, BTreeSet};
use std::marker::PhantomData;
use std::sync::{
    Arc, Mutex, RwLock,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const IN_FLIGHT: usize = 4;
pub(crate) type Start = Box<dyn Fn() -> BoxFuture<'static, Result<Worker>> + Send + Sync>;

pub(crate) struct Turn {
    pub(crate) roomed: tokio::sync::oneshot::Sender<()>,
    pub(crate) sent: tokio::sync::oneshot::Sender<()>,
}

static CALLS: AtomicU64 = AtomicU64::new(0);
type Held = Arc<(Arc<Semaphore>, tokio::sync::Mutex<Slot>)>;

#[derive(Default)]
pub(crate) struct Slots<'a> {
    slots: RwLock<Vec<Held>>,
    scale: Option<(String, Arc<Shared>)>,
    growing: tokio::sync::Mutex<()>,
    spawn: Option<Start>,
    next: AtomicUsize,
    depth: u32,
    tmp: Option<Arc<Tmp>>,
    gate: Option<Gate>,
    blobs: Option<(Store, crate::serve::Puts)>,
    instances: Mutex<BTreeMap<Key, Init>>,
    logs: Option<crate::tmpdir::Owner>,
    pool: Option<Arc<Procs>>,
    feeds: Option<Arc<crate::range::pass::Feeds>>,
    env: Vec<(String, String)>,
    _borrow: PhantomData<&'a ()>,
}

#[derive(Default)]
struct Slot {
    link: Option<Arc<Link>>,
    worker: Option<Worker>,
    lost: Arc<AtomicBool>,
    down: Option<String>,
    held: Arc<Mutex<BTreeSet<Key>>>,
    starting: Option<tokio::task::JoinHandle<Result<Worker>>>,
    lazy: bool,
}

impl Slot {
    fn new(link: Option<Arc<Link>>, worker: Option<Worker>) -> Slot {
        let link = link.or_else(|| worker.as_ref().map(|w| w.link.clone()));
        Slot { link, worker, ..Slot::default() }
    }
}

impl<'a> Slots<'a> {
    pub(crate) fn starting(n: usize, warm: usize, start: Start) -> Slots<'a> {
        let begun = || tokio::spawn(start().map(|w| w.inspect(|w| _ = w.tag.enter(None))));
        let slots: Vec<Slot> = (0..n)
            .map(|i| Slot { starting: (i < warm).then(begun), lazy: i >= warm, ..Slot::default() })
            .collect();
        Slots::of(slots.into_iter(), Some(start))
    }

    pub(crate) fn warm(&self, want: usize) {
        let Some(start) = &self.spawn else { return };
        let cap = self
            .pool
            .as_ref()
            .map_or(want, |p| p.cap.saturating_sub(p.tags().len() + p.shared.starting.load(Relaxed)));
        let want = want.min(cap);
        if want == 0 {
            return;
        }
        let slots = self.slots.read().unwrap();
        let max_rss = slots
            .iter()
            .filter_map(|s| s.1.try_lock().ok()?.worker.as_ref().map(|w| w.tag.rss.load(Relaxed)))
            .max()
            .unwrap_or(0);
        let budget = self.pool.as_ref().map_or(0, |p| p.shared.watched.lock().unwrap().budget);
        let want = want.min(crate::budget::rss_cap(budget, max_rss));
        for s in slots.iter().take(want) {
            if let Ok(mut slot) = s.1.try_lock()
                && slot.lazy
                && slot.starting.is_none()
                && slot.link.is_none()
                && slot.down.is_none()
            {
                slot.lazy = false;
                let fut = start();
                slot.starting =
                    Some(tokio::spawn(async move { fut.await.inspect(|w| _ = w.tag.enter(None)) }));
            }
        }
    }

    pub(crate) fn over(links: Vec<Link>) -> Slots<'a> {
        Slots::of(links.into_iter().map(|l| Slot::new(Some(Arc::new(l)), None)), None)
    }

    fn of(slots: impl Iterator<Item = Slot>, spawn: Option<Start>) -> Slots<'a> {
        let slot = |s| Arc::new((Arc::new(Semaphore::new(IN_FLIGHT)), tokio::sync::Mutex::new(s)));
        let mut s = Slots::default();
        (s.slots, s.spawn, s.depth) = (RwLock::new(slots.map(slot).collect()), spawn, IN_FLIGHT as u32);
        s
    }

    pub(crate) fn op(mut self, op: &str) -> Slots<'a> {
        (self.logs = crate::tmpdir::lease_logs().map(|l| (l, Arc::from(op))), self).1
    }
    pub(crate) fn env(mut self, env: Vec<(String, String)>) -> Slots<'a> {
        (self.env = env, self).1
    }

    pub(crate) fn depth(mut self, n: u32) -> Slots<'a> {
        self.depth = n.max(1);
        for s in self.slots.get_mut().unwrap().iter_mut() {
            Arc::get_mut(s).expect("slots are not shared while built").0 =
                Arc::new(Semaphore::new(self.depth as usize));
        }
        self
    }

    pub(crate) fn scaled(mut self, shared: Arc<Shared>, name: Option<String>) -> Slots<'a> {
        (self.scale = name.map(|n| (n, shared)), self).1
    }

    fn slot(&self, i: usize) -> Held {
        self.slots.read().unwrap()[i].clone()
    }

    async fn grow(&self) {
        let Some((name, shared)) = &self.scale else { return };
        let target = shared.scales.lock().unwrap().get(name).copied().unwrap_or(0);
        if self.slots.read().unwrap().len() >= target {
            return;
        }
        let (_one, Some(spawn)) = (self.growing.lock().await, &self.spawn) else { return };
        while self.slots.read().unwrap().len() < target {
            let Ok(worker) = spawn().await else { return };
            let slot = (
                Arc::new(Semaphore::new(self.depth as usize)),
                tokio::sync::Mutex::new(Slot::new(None, Some(worker))),
            );
            self.slots.write().unwrap().push(Arc::new(slot));
        }
    }

    pub(crate) fn tmp(mut self, tmp: Arc<Tmp>) -> Slots<'a> {
        (self.tmp = Some(tmp), self).1
    }
    pub(crate) fn blobs(mut self, store: Store, puts: crate::serve::Puts) -> Slots<'a> {
        (self.blobs = Some((store, puts)), self).1
    }
    pub(crate) fn fed(mut self, feeds: Option<Arc<crate::range::pass::Feeds>>) -> Slots<'a> {
        (self.feeds = feeds, self).1
    }
    pub(crate) fn pooled(mut self, procs: Arc<Procs>) -> Slots<'a> {
        (self.pool = Some(procs), self).1
    }
    pub(crate) fn gate(mut self, gate: Gate) -> Slots<'a> {
        (self.gate = Some(gate), self).1
    }
    pub(crate) fn instance(&self, key: Key, init: Init) {
        self.instances.lock().unwrap().insert(key, init);
    }

    pub(crate) async fn call(&self, call: Call) -> Result<CallStream> {
        self.call_in_turn(call, None).await
    }

    pub(crate) async fn call_in_turn(&self, mut call: Call, turn: Option<Turn>) -> Result<CallStream> {
        futures::future::OptionFuture::from(self.gate.as_ref().map(|g| g.admit())).await;
        let fed = self.feeds.clone().filter(|_| !call.streams.is_empty()).map(crate::range::pass::Fed::new);
        let dir = self.tmp.as_ref().map(|t| t.call()).transpose()?;
        call.tmpdir = dir.as_ref().map(|d| d.path().display().to_string()).unwrap_or_default();
        if let Some((store, _)) = &self.blobs {
            crate::storage::prefetch_blobs(store, &call.args);
        }
        let init = call.instance.and_then(|k| Some((k, self.instances.lock().unwrap().get(&k)?.clone())));
        let mut stream = self.open(init, Some(Msg::Call(Box::new(call))), turn).await?;
        (stream._dir, stream.fed) = (dir, fed);
        Ok(stream)
    }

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
                self.respawn(&mut slot).await;
                slot.worker.iter().for_each(|w| _ = w.tag.enter(room()));
            }
            let link = slot
                .link
                .clone()
                .filter(|_| slot.down.is_none())
                .ok_or_else(|| Error::Transient("the slot's worker could not start".into()))?;
            (link, slot.lost.clone(), slot.worker.as_ref().map(|w| w.tag.clone()), slot.held.clone())
        };
        if let (Some(tag), Some(logs)) = (&tag, &self.logs) {
            tag.out.own(logs.clone());
            if let Some(Msg::Call(c)) = call.as_ref().filter(|_| tag.lang == "python") {
                logs.0.called(c.call_key.to_string());
            }
        }
        let init = init.filter(|(k, _)| call.is_none() || held.lock().unwrap().insert(*k));
        let lose =
            |e: Error| (lost.store(true, Relaxed), Error::Transient(format!("the worker is lost: {e}"))).1;
        let stream = link.open(&format!("call/{}", CALLS.fetch_add(1, Relaxed))).await.map_err(lose)?;
        let bundle = tag.as_ref().and_then(|t| t.serving.lock().unwrap().bundle.clone());
        let env_json = (!self.env.is_empty()).then(|| {
            let map: BTreeMap<&str, &str> = self.env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
            serde_json::to_string(&map).expect("env map serializes")
        });
        for mut m in init.map(|i| Msg::Init(i.1)).into_iter().chain(call) {
            match &mut m {
                Msg::Init(i) => {
                    (i.bundle.clone_from(&bundle), env_json.as_deref().map(|e| attach_env(&mut i.body, e))).0
                }
                Msg::Call(c) => {
                    (c.bundle.clone_from(&bundle), env_json.as_deref().map(|e| attach_env(&mut c.args, e))).0
                }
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

    pub(crate) async fn room(&self) -> Result<(usize, OwnedSemaphorePermit)> {
        self.grow().await;
        let (n, start) = (self.slots.read().unwrap().len(), self.next.fetch_add(1, Relaxed));
        let (mut open, mut why, order) = (vec![], None, (0..n).map(|k| (start + k) % n));
        let passes = [(0u8, true), (1, true), (2, false), (0, false), (1, false)];
        for ((tier, idle), i) in passes.into_iter().flat_map(|p| order.clone().map(move |i| (p, i))) {
            let cell = self.slot(i);
            let Ok(mut slot) = cell.1.try_lock() else {
                _ = (tier == 1 && !idle).then(|| open.push(i));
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
            let slot_tier = if slot.lazy || slot.worker.as_ref().is_some_and(stopped) {
                2
            } else if slot.starting.as_ref().is_some_and(|h| !h.is_finished()) {
                1
            } else {
                0
            };
            if draining || tier != slot_tier || idle && !free {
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
        std::mem::replace(slot, Slot::new(None, Some(worker))).worker.map(|w| tokio::spawn(w.kill()));
    }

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

    pub(crate) async fn give_back(&self) {
        for (w, up) in self.release().await {
            match (&self.pool, up) {
                (Some(procs), true) => procs.give(w),
                _ => w.kill().await,
            }
        }
    }

    pub(crate) async fn park(&self) {
        self.park_where(|_| true).await;
    }

    pub(crate) async fn park_gpu(&self) {
        self.park_where(|w| w.tag.serving.lock().unwrap().gpu).await;
    }

    async fn park_where(&self, pred: impl Fn(&Worker) -> bool) {
        let Some(procs) = &self.pool else { return };
        let slots = self.slots.read().unwrap().clone();
        for cell in slots {
            let (open, slot) = &*cell;
            let mut s = slot.lock().await;
            if s.starting.is_none()
                && s.down.is_none()
                && !s.lost.load(Relaxed)
                && open.available_permits() == self.depth as usize
                && s.worker.as_ref().is_some_and(&pred)
                && let Some(w) = s.worker.take()
            {
                (s.link, s.lazy) = (None, true);
                s.held.lock().unwrap().clear();
                procs.give(w);
            }
        }
    }
}

fn attach_env(batch: &mut arrow_array::RecordBatch, env_json: &str) {
    let mut meta = batch.schema().metadata().clone();
    meta.insert("fg.env".into(), env_json.to_owned());
    let schema = Arc::new(batch.schema().as_ref().clone().with_metadata(meta));
    let opts = arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    if let Ok(b) = arrow_array::RecordBatch::try_new_with_options(schema, batch.columns().to_vec(), &opts) {
        *batch = b;
    }
}

#[cfg(test)]
#[path = "tests/slots.rs"]
mod tests;
