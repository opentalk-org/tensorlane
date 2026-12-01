//! A worker call's temporary directory (core-model §5): each call gets `<root>/call-<n>` as its
//! `TMPDIR`; the directory goes when the call's `CallDir` drops, which happens when its call stream
//! closes or the call is cancelled (`slots`). A node removes everything under its root at startup
//! (no call is alive then), and `sweep` (`fg cache gc`) removes what no live call holds, such as
//! the files of a worker that died while its node ran on. A worker's stdout and stderr are
//! captured here too, line by line, attributed to the call its marks bracket them in, and held
//! for the lease whose stage holds the worker (`fg.logs`). A call's stream (`CallStream`) holds
//! its directory.

use crate::procs::Tag;
use fg_link::Stream;
use fg_model::wire::{Mark, Msg};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::os::fd::OwnedFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use tokio::sync::OwnedSemaphorePermit;

/// A longer worker output line is split.
const LINE_MAX: u64 = 64 << 10;
/// Stderr lines kept per worker for its spawn and loss errors.
const TAIL: usize = 20;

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

/// A stage's lease logs and op, holding a worker.
pub(crate) type Owner = (Arc<LeaseLogs>, Arc<str>);
/// A line and its op, if it was written inside a call.
pub(crate) type OpLine = (Option<Arc<str>>, LogLine);

/// Output lines a lease holds before its next round (a full queue counts the rest as dropped).
const LOG_QUEUE: usize = 4096;
/// Lines a worker writes before a stage holds it, kept for that stage.
const WAITING: usize = 256;

/// A worker's captured output: its last stderr lines (for its errors) and where its lines go:
/// the lease logs of the stage holding it, with the stage's op; until one does, a short buffer.
#[derive(Default)]
pub(crate) struct WorkerOut {
    pub(crate) tail: Mutex<VecDeque<String>>,
    owner: Mutex<(Option<Owner>, VecDeque<LogLine>)>,
}

impl WorkerOut {
    /// A stage holds the worker (`Slots`); its lines stay that stage's until another holds it, so a
    /// call's last lines and end marks reach its lease after the worker went back to the pool.
    pub(crate) fn own(&self, (logs, op): Owner) {
        let mut owner = self.owner.lock().unwrap();
        owner.1.drain(..).for_each(|l| logs.line(&op, l));
        owner.0 = Some((logs, op));
    }

    pub(crate) fn line(&self, line: LogLine) {
        let mut owner = self.owner.lock().unwrap();
        match &owner.0 {
            Some((logs, op)) => logs.line(op, line),
            None if line.stream == "end" => {}
            None => {
                (owner.1.len() == WAITING).then(|| owner.1.pop_front());
                owner.1.push_back(line);
            }
        }
    }
}

/// The output lines of one lease's workers, until its sink writes them to `fg.logs` (`records::logs`):
/// a line inside a call is that op's, one outside is only its worker's. A Python worker marks each
/// call's output with an `end` on stdout and stderr; `settle` waits for the calls still due.
#[derive(Default)]
pub(crate) struct LeaseLogs {
    state: Mutex<LeaseLines>,
    ended: tokio::sync::Notify,
}

#[derive(Default)]
struct LeaseLines {
    lines: Vec<OpLine>,
    due: BTreeMap<String, usize>,
    dropped: u64,
}

impl LeaseLogs {
    /// A call whose worker marks its output was sent.
    pub(crate) fn called(&self, call_key: String) {
        *self.state.lock().unwrap().due.entry(call_key).or_default() += 2;
    }

    fn line(&self, op: &Arc<str>, line: LogLine) {
        let mut state = self.state.lock().unwrap();
        if line.stream == "end" {
            let key = line.call.unwrap_or_default();
            if let Some(due) = state.due.get_mut(&key) {
                *due -= 1;
                (*due == 0).then(|| state.due.remove(&key));
                self.ended.notify_waiters();
            }
        } else if state.lines.len() < LOG_QUEUE {
            state.lines.push((line.call.is_some().then(|| op.clone()), line));
        } else {
            state.dropped += 1;
        }
    }

    /// The lines so far, `(op, line)`, and how many were dropped.
    pub(crate) fn take(&self) -> (Vec<OpLine>, u64) {
        let mut state = self.state.lock().unwrap();
        (std::mem::take(&mut state.lines), std::mem::take(&mut state.dropped))
    }

    /// Waits, at most `wait`, until every call sent has ended its output.
    pub(crate) async fn settle(&self, wait: std::time::Duration) {
        let until = tokio::time::Instant::now() + wait;
        loop {
            let ended = self.ended.notified();
            if self.state.lock().unwrap().due.is_empty()
                || tokio::time::timeout_at(until, ended).await.is_err()
            {
                return;
            }
        }
    }
}

tokio::task_local! {
    static LEASE: Arc<LeaseLogs>;
}

/// The logs of the lease this task runs (`with_lease_logs`).
pub(crate) fn lease_logs() -> Option<Arc<LeaseLogs>> {
    LEASE.try_with(Arc::clone).ok()
}

/// Runs a lease with logs of its own.
pub(crate) async fn with_lease_logs<T>(lease: impl Future<Output = T>) -> T {
    LEASE.scope(Arc::default(), lease).await
}

/// Reads one output pipe of a worker to its end, so the worker never blocks on it and nothing
/// reaches the node's terminal: marks set the line's call, other lines go to `out`.
pub(crate) async fn capture(
    pipe: OwnedFd,
    stream: &'static str,
    (worker, process): (String, u32),
    out: Arc<WorkerOut>,
) {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt};
    let Ok(pipe) = tokio::net::unix::pipe::Receiver::from_owned_fd(pipe) else { return };
    let (mut pipe, mut open, mut buf) = (tokio::io::BufReader::new(pipe), Vec::<String>::new(), vec![]);
    while matches!((&mut pipe).take(LINE_MAX).read_until(b'\n', &mut buf).await, Ok(1..)) {
        let line = String::from_utf8_lossy(buf.strip_suffix(b"\n").unwrap_or(&buf)).into_owned();
        buf.clear();
        if let Some(mark) = line.strip_prefix("\x1ffg ") {
            let (key, event) = mark.rsplit_once(' ').unwrap_or_default();
            match event {
                "start" => open.push(key.to_owned()), // calls of one worker may overlap
                _ => open.retain(|k| k != key),
            }
            if event == "end" {
                let (key, worker, line) = (Some(key.into()), worker.clone(), String::new());
                out.line(LogLine { call: key, worker, process, time: 0, stream: "end", line });
            }
            continue;
        }
        if stream == "stderr" {
            let mut tail = out.tail.lock().unwrap();
            (tail.len() == TAIL).then(|| tail.pop_front());
            tail.push_back(line.clone());
        }
        let time = crate::records::micros();
        out.line(LogLine { call: open.last().cloned(), worker: worker.clone(), process, time, stream, line });
    }
}

/// One call's stream (K2). `recv` gives the reply messages and `None` after `Mark::End` or a
/// single `Error`. Dropping it closes the stream, which cancels an unfinished call, frees its
/// slot room and removes its `TMPDIR`.
pub(crate) struct CallStream {
    pub(crate) stream: Arc<Stream>,
    /// A per-row or 1→N call's streams: `recv` answers each `Pass` itself (`pass::Feeds`).
    pub(crate) fed: Option<crate::range::pass::Fed>,
    pub(crate) lost: Arc<AtomicBool>,
    pub(crate) tag: Option<Arc<Tag>>,
    pub(crate) done: AtomicBool,
    /// An actor stream: only `Mark::End` or a close ends it.
    pub(crate) actor: bool,
    pub(crate) blobs: Option<(Store, crate::serve::Puts)>,
    pub(crate) _permit: OwnedSemaphorePermit,
    pub(crate) _dir: Option<CallDir>,
}

impl CallStream {
    pub(crate) async fn send(&self, m: Msg) -> Result<()> {
        match self.stream.send(m).await {
            Ok(()) => Ok(()),
            Err(e) => Err(self.lose(e).await),
        }
    }

    pub(crate) async fn recv(&self) -> Result<Option<Msg>> {
        loop {
            if self.done.load(Relaxed) {
                return Ok(None);
            }
            let gone = Error::Transient("the worker closed the call stream before its end".into());
            let next = crate::serve::past_blobs(&self.stream, self.blobs.as_ref());
            let got = match &self.fed {
                Some(fed) => tokio::select! { got = next => got, e = fed.failed() => Err(e) },
                None => next.await,
            };
            return match (got, &self.fed) {
                (Ok(Some(Msg::Pass(p))), Some(fed)) => {
                    fed.pass(&p.param, self.stream.clone())?;
                    continue;
                }
                (Ok(Some(Msg::Mark(Mark::End))), _) => (self.done.store(true, Relaxed), Ok(None)).1,
                (Ok(Some(m @ Msg::Error { .. })), _) if !self.actor => {
                    (self.done.store(true, Relaxed), Ok(Some(m))).1
                }
                (Ok(Some(m)), _) => Ok(Some(m)),
                (Ok(None), _) => Err(self.lose(gone).await),
                (Err(e), _) => Err(self.lose(e).await),
            };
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
