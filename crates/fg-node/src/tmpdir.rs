//! Worker calls (contracts §5.3, K2): a stage's `Slots`, one `CallStream` per call, and the call's
//! temporary directory (core-model §5). Each worker call gets `<root>/call-<n>` as its
//! `TMPDIR`; the directory goes when the call's `CallDir` drops, which happens when its call stream
//! closes or the call is cancelled. A node removes everything under its root at startup (no call is
//! alive then), and `sweep` (`fg cache gc`) removes what no live call holds, such as the files of
//! a worker that died while its node ran on. A worker's stdout and stderr are captured here too,
//! line by line, attributed to the call its marks bracket them in (`fg.logs`).

use crate::budget::Gate;
use crate::procs::{Shared, Tag, Worker};
use fg_link::{Link, Stream};
use fg_model::ids::Key;
use fg_model::wire::{Call, Init, Mark, Msg};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use futures::future::BoxFuture;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::marker::PhantomData;
use std::os::fd::OwnedFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// A longer worker output line is split.
const LINE_MAX: u64 = 64 << 10;
/// Stderr lines kept per worker for its spawn and loss errors.
const TAIL: usize = 20;
/// Open calls per slot unless `depth` says otherwise: concurrency 1 × 4 (K2).
const IN_FLIGHT: usize = 4;

/// The temporary-directory root of one node.
pub(crate) struct Tmp {
    root: PathBuf,
    next: AtomicU64,
    live: Arc<Mutex<BTreeSet<String>>>,
}

/// A call's directory, removed on drop.
pub(crate) struct CallDir {
    path: PathBuf,
    live: Arc<Mutex<BTreeSet<String>>>,
}

impl Tmp {
    /// Creates `root` and removes what an earlier run of the node left in it.
    pub(crate) fn open(root: PathBuf) -> Result<Tmp> {
        std::fs::create_dir_all(&root).map_err(|e| failed(&root, &e))?;
        let tmp = Tmp { root, next: AtomicU64::new(0), live: Arc::default() };
        tmp.sweep();
        Ok(tmp)
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    /// A new directory for one call.
    pub(crate) fn call(&self) -> Result<CallDir> {
        let name = format!("call-{}", self.next.fetch_add(1, Relaxed));
        let path = self.root.join(&name);
        self.live.lock().unwrap().insert(name);
        let dir = CallDir { path, live: self.live.clone() };
        std::fs::create_dir(&dir.path).map_err(|e| failed(&dir.path, &e))?;
        Ok(dir)
    }

    /// Removes every entry under the root that no live call holds; returns how many went.
    pub(crate) fn sweep(&self) -> usize {
        let live = self.live.lock().unwrap();
        let entries = std::fs::read_dir(&self.root).into_iter().flatten().flatten();
        let orphans = entries.filter(|e| !e.file_name().to_str().is_some_and(|n| live.contains(n)));
        orphans.filter(|e| remove(&e.path()).is_ok()).count()
    }
}

impl CallDir {
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for CallDir {
    fn drop(&mut self) {
        drop(remove(&self.path));
        let name = self.path.file_name().and_then(|n| n.to_str()).unwrap_or_default();
        self.live.lock().unwrap().remove(name);
    }
}

fn remove(path: &Path) -> std::io::Result<()> {
    match path.is_dir() && !path.is_symlink() {
        true => std::fs::remove_dir_all(path),
        false => std::fs::remove_file(path),
    }
}

fn failed(path: &Path, e: &std::io::Error) -> Error {
    Error::Failed(format!("temporary directory {}: {e}", path.display()))
}

/// Starts a worker for a slot (K2).
pub(crate) type Start = Box<dyn Fn() -> BoxFuture<'static, Result<Worker>> + Send + Sync>;

/// Node-local call stream numbers (`call/<n>`).
static CALLS: AtomicU64 = AtomicU64::new(0);

/// A stage's worker slots. `call` (K2) gives each call its own stream on the next slot with room,
/// at most `depth` per slot. A slot whose worker was lost gets a new one from `spawn` before its next call, and its old one is
/// killed; when that start fails, the slot stays down rather than retrying. A draining slot takes no new call.
pub(crate) struct Slots<'a> {
    slots: Vec<(Arc<Semaphore>, tokio::sync::Mutex<Slot>)>,
    spawn: Option<Start>,
    next: AtomicUsize,
    depth: u32,
    tmp: Option<Arc<Tmp>>,
    gate: Option<Gate>,
    blobs: Option<(Store, crate::serve::Puts)>,
    /// The instances calls may name (`Call.instance`), sent as `Init` once per process.
    instances: Mutex<BTreeMap<Key, Init>>,
    _borrow: PhantomData<&'a ()>,
}

struct Slot {
    link: Option<Arc<Link>>,
    worker: Option<Worker>,
    lost: Arc<AtomicBool>,
    /// A respawn failed, or its worker drained.
    down: bool,
    /// The instances its process holds; a new process starts with none.
    held: Arc<Mutex<BTreeSet<Key>>>,
}

impl Slot {
    fn new(link: Option<Arc<Link>>, worker: Option<Worker>) -> Slot {
        let link = link.or_else(|| worker.as_ref().map(|w| w.link.clone()));
        Slot { link, worker, lost: Arc::default(), down: false, held: Arc::default() }
    }
}

impl<'a> Slots<'a> {
    /// Slots over started workers; `start` replaces a lost one.
    pub(crate) fn start(workers: Vec<Worker>, start: Start) -> Slots<'a> {
        Slots::of(workers.into_iter().map(|w| Slot::new(None, Some(w))), Some(start))
    }

    /// Slots over worker links with no process: test fakes, and `drivers::refusing`.
    pub(crate) fn over(links: Vec<Link>) -> Slots<'a> {
        Slots::of(links.into_iter().map(|l| Slot::new(Some(Arc::new(l)), None)), None)
    }

    fn of(slots: impl Iterator<Item = Slot>, spawn: Option<Start>) -> Slots<'a> {
        let slot = |s| (Arc::new(Semaphore::new(IN_FLIGHT)), tokio::sync::Mutex::new(s));
        let (slots, next) = (slots.map(slot).collect(), AtomicUsize::new(0));
        let (instances, _borrow) = (Mutex::default(), PhantomData);
        let (tmp, gate, blobs) = (None, None, None);
        Slots { slots, spawn, next, depth: IN_FLIGHT as u32, tmp, gate, blobs, instances, _borrow }
    }

    /// At most `n` open calls per slot: the op's `concurrency` × 4.
    pub(crate) fn depth(mut self, n: u32) -> Slots<'a> {
        self.depth = n.max(1);
        self.slots.iter_mut().for_each(|s| s.0 = Arc::new(Semaphore::new(self.depth as usize)));
        self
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
    pub(crate) async fn call(&self, mut call: Call) -> Result<CallStream> {
        futures::future::OptionFuture::from(self.gate.as_ref().map(|g| g.admit())).await;
        let dir = self.tmp.as_ref().map(|t| t.call()).transpose()?;
        call.tmpdir = dir.as_ref().map(|d| d.path().display().to_string()).unwrap_or_default();
        let init = call.instance.and_then(|k| Some((k, self.instances.lock().unwrap().get(&k)?.clone())));
        let mut stream = self.open(init, Some(Msg::Call(Box::new(call)))).await?;
        stream._dir = dir;
        Ok(stream)
    }

    /// Opens an actor's stream and sends its `Init`; its `ActorCall`s follow on it, and a raised
    /// method call does not end it.
    pub(crate) async fn actor(&self, init: Init) -> Result<CallStream> {
        let mut stream = self.open(Some((init.instance, init)), None).await?;
        stream.actor = true;
        Ok(stream)
    }

    async fn open(&self, init: Option<(Key, Init)>, call: Option<Msg>) -> Result<CallStream> {
        let (i, permit) = self.room().await?;
        let (link, lost, tag, held) = {
            let mut slot = self.slots[i].1.lock().await;
            if slot.lost.load(Relaxed) {
                self.respawn(&mut slot).await;
            }
            let link = slot.link.clone().filter(|_| !slot.down);
            let link = link.ok_or_else(|| Error::Transient("the slot's worker could not start".into()))?;
            (link, slot.lost.clone(), slot.worker.as_ref().map(|w| w.tag.clone()), slot.held.clone())
        };
        let init = init.filter(|(k, _)| call.is_none() || held.lock().unwrap().insert(*k));
        let lose =
            |e: Error| (lost.store(true, Relaxed), Error::Transient(format!("the worker is lost: {e}"))).1;
        let stream = link.open(&format!("call/{}", CALLS.fetch_add(1, Relaxed))).await.map_err(lose)?;
        for m in init.map(|i| Msg::Init(i.1)).into_iter().chain(call) {
            stream.send(m).await.map_err(lose)?;
        }
        let done = AtomicBool::new(false);
        let blobs = self.blobs.clone();
        Ok(CallStream { stream, lost, tag, done, actor: false, blobs, _permit: permit, _dir: None })
    }

    /// The first slot from the round-robin start that has room, else a wait on the start slot.
    pub(crate) async fn room(&self) -> Result<(usize, OwnedSemaphorePermit)> {
        let n = self.slots.len();
        let start = self.next.fetch_add(1, Relaxed);
        let mut open = vec![];
        for i in (0..n).map(|k| (start + k) % n) {
            let mut slot = self.slots[i].1.lock().await;
            if slot.down {
                continue;
            }
            if slot.worker.as_ref().is_some_and(|w| w.tag.draining.load(Relaxed)) {
                if self.slots[i].0.available_permits() == self.depth as usize {
                    slot.worker.take().map(|w| tokio::spawn(w.kill()));
                    slot.down = true;
                }
                continue;
            }
            drop(slot);
            match self.slots[i].0.clone().try_acquire_owned() {
                Ok(permit) => return Ok((i, permit)),
                Err(_) => open.push(i),
            }
        }
        let i =
            *open.first().ok_or_else(|| Error::Transient("every worker slot is down or draining".into()))?;
        Ok((i, self.slots[i].0.clone().acquire_owned().await.expect("slot semaphores stay open")))
    }

    async fn respawn(&self, slot: &mut Slot) {
        let Some(spawn) = &self.spawn else { return slot.down = true };
        if slot.down {
            return;
        }
        let Ok(worker) = spawn().await else { return slot.down = true };
        let old = std::mem::replace(slot, Slot::new(None, Some(worker))).worker;
        old.map(|w| tokio::spawn(w.kill()));
    }

    /// Takes the worker processes out, each with whether it is idle and works; the slots stay down.
    pub(crate) async fn release(&self) -> Vec<(Worker, bool)> {
        let mut out = vec![];
        for (open, slot) in &self.slots {
            let mut s = slot.lock().await;
            let up = !s.lost.load(Relaxed) && open.available_permits() == self.depth as usize;
            out.extend((s.down = true, s.worker.take()).1.map(|w| (w, up)));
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

/// One line a worker wrote on stdout or stderr, attributed to the call its capture marks
/// (`\x1ffg <call key> start|end`) bracket it in: an `fg.logs` row before job and op.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct LogLine {
    pub call: Option<String>,
    pub worker: String,
    pub process: u32,
    /// Microseconds since the Unix epoch.
    pub time: i64,
    pub stream: &'static str,
    pub line: String,
}

/// Reads one output pipe of a worker to its end, so the worker never blocks on it and nothing
/// reaches the node's terminal: marks set the line's call, other lines go to `shared`'s log.
pub(crate) async fn capture(
    pipe: OwnedFd,
    stream: &'static str,
    (worker, process): (String, u32),
    shared: Weak<Shared>,
    tail: Arc<Mutex<VecDeque<String>>>,
) {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt};
    let Ok(pipe) = tokio::net::unix::pipe::Receiver::from_owned_fd(pipe) else { return };
    let (mut pipe, mut call, mut buf) = (tokio::io::BufReader::new(pipe), None, vec![]);
    while matches!((&mut pipe).take(LINE_MAX).read_until(b'\n', &mut buf).await, Ok(1..)) {
        let line = String::from_utf8_lossy(buf.strip_suffix(b"\n").unwrap_or(&buf)).into_owned();
        buf.clear();
        if let Some(mark) = line.strip_prefix("\x1ffg ") {
            let (key, event) = mark.rsplit_once(' ').unwrap_or_default();
            call = (event == "start").then(|| key.to_owned()).or(call.filter(|_| event != "end"));
            if let (Some(shared), "end") = (shared.upgrade(), event) {
                let (key, worker, line) = (Some(key.into()), worker.clone(), String::new());
                shared.log(LogLine { call: key, worker, process, time: 0, stream: "end", line });
            }
            continue;
        }
        if stream == "stderr" {
            let mut tail = tail.lock().unwrap();
            (tail.len() == TAIL).then(|| tail.pop_front());
            tail.push_back(line.clone());
        }
        let Some(shared) = shared.upgrade() else { continue };
        let time = crate::records::micros();
        shared.log(LogLine { call: call.clone(), worker: worker.clone(), process, time, stream, line });
    }
}

#[cfg(test)]
#[path = "tests/tmpdir.rs"]
mod tests;
