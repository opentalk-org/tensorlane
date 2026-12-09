//! Per-call `TMPDIR`, worker output capture (`fg.logs`), and `CallStream`.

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

const LINE_MAX: u64 = 64 << 10;
const TAIL: usize = 20;
const LOG_QUEUE: usize = 4096;
const WAITING: usize = 256;

pub(crate) struct Tmp {
    root: PathBuf,
    next: AtomicU64,
    live: Arc<Mutex<BTreeSet<String>>>,
}

pub(crate) struct CallDir {
    path: PathBuf,
    live: Arc<Mutex<BTreeSet<String>>>,
}

impl Tmp {
    pub(crate) fn open(root: PathBuf) -> Result<Tmp> {
        std::fs::create_dir_all(&root).map_err(|e| failed(&root, &e))?;
        let tmp = Tmp { root, next: AtomicU64::new(0), live: Arc::default() };
        (tmp.sweep(), Ok(tmp)).1
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn call(&self) -> Result<CallDir> {
        let name = format!("call-{}", self.next.fetch_add(1, Relaxed));
        let path = self.root.join(&name);
        self.live.lock().unwrap().insert(name);
        let dir = CallDir { path, live: self.live.clone() };
        std::fs::create_dir(&dir.path).map_err(|e| failed(&dir.path, &e))?;
        Ok(dir)
    }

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
        drop(std::fs::remove_dir(&self.path).or_else(|_| remove(&self.path)));
        if let Some(name) = self.path.file_name().and_then(|n| n.to_str()) {
            self.live.lock().unwrap().remove(name);
        }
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

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct LogLine {
    pub call: Option<String>,
    pub worker: String,
    pub process: u32,
    pub time: i64,
    pub stream: &'static str,
    pub line: String,
}

pub(crate) type Owner = (Arc<LeaseLogs>, Arc<str>);
pub(crate) type OpLine = (Option<Arc<str>>, LogLine);

#[derive(Default)]
pub(crate) struct WorkerOut {
    pub(crate) tail: Mutex<VecDeque<String>>,
    owner: Mutex<(Option<Owner>, VecDeque<LogLine>)>,
}

impl WorkerOut {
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

    pub(crate) fn take(&self) -> (Vec<OpLine>, u64) {
        let mut state = self.state.lock().unwrap();
        (std::mem::take(&mut state.lines), std::mem::take(&mut state.dropped))
    }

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

tokio::task_local! { static LEASE: Arc<LeaseLogs>; }

pub(crate) fn lease_logs() -> Option<Arc<LeaseLogs>> {
    LEASE.try_with(Arc::clone).ok()
}

pub(crate) async fn with_lease_logs<T>(lease: impl Future<Output = T>) -> T {
    LEASE.scope(Arc::default(), lease).await
}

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
                "start" => open.push(key.to_owned()),
                _ => open.retain(|k| k != key),
            }
            if event == "end" {
                let (call, worker, line) = (Some(key.into()), worker.clone(), String::new());
                out.line(LogLine { call, worker, process, time: 0, stream: "end", line });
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

pub(crate) struct CallStream {
    pub(crate) stream: Arc<Stream>,
    pub(crate) fed: Option<crate::range::pass::Fed>,
    pub(crate) lost: Arc<AtomicBool>,
    pub(crate) tag: Option<Arc<Tag>>,
    pub(crate) done: AtomicBool,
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

    pub(crate) async fn exited(&self) {
        match self.tag.as_ref().filter(|_| self.actor) {
            Some(tag) => tag.exited().await,
            None => std::future::pending().await,
        }
    }

    pub(crate) fn lose_now(&self) {
        if !self.done.load(Relaxed) {
            self.lost.store(true, Relaxed);
        }
    }

    pub(crate) fn abandon(self) {
        self.lose_now();
    }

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

pub(crate) fn array_numeric_stats(name: &str, c: &dyn arrow_array::Array) -> Option<(String, u64, u64)> {
    use arrow_array::{cast::AsArray, types::*};
    use arrow_schema::DataType;
    const SAFE_INT: f64 = 9_007_199_254_740_992.0;
    let widen = |(lo, hi): (f64, f64)| {
        (
            if lo.abs() >= SAFE_INT { lo.next_down() } else { lo },
            if hi.abs() >= SAFE_INT { hi.next_up() } else { hi },
        )
    };
    let fold = |it: Box<dyn Iterator<Item = f64> + '_>| -> Option<(f64, f64)> {
        let (mut lo, mut hi) = (f64::INFINITY, f64::NEG_INFINITY);
        for v in it {
            if !v.is_finite() {
                return None;
            }
            (lo, hi) = (lo.min(v), hi.max(v));
        }
        (lo <= hi).then_some((lo, hi))
    };
    let (lo, hi) = match c.data_type() {
        DataType::Int64 => {
            widen(fold(Box::new(c.as_primitive::<Int64Type>().iter().flatten().map(|v| v as f64)))?)
        }
        DataType::Int32 => fold(Box::new(c.as_primitive::<Int32Type>().iter().flatten().map(|v| v as f64)))?,
        DataType::UInt64 => {
            widen(fold(Box::new(c.as_primitive::<UInt64Type>().iter().flatten().map(|v| v as f64)))?)
        }
        DataType::Float64 => fold(Box::new(c.as_primitive::<Float64Type>().iter().flatten()))?,
        DataType::Float32 => {
            fold(Box::new(c.as_primitive::<Float32Type>().iter().flatten().map(|v| v as f64)))?
        }
        _ => return None,
    };
    Some((name.to_owned(), lo.to_bits(), hi.to_bits()))
}

pub(crate) fn batch_numeric_stats(rows: &arrow_array::RecordBatch) -> Vec<(String, u64, u64)> {
    rows.schema()
        .fields()
        .iter()
        .zip(rows.columns())
        .filter(|(f, _)| !f.name().starts_with('_'))
        .filter_map(|(f, c)| array_numeric_stats(f.name(), c.as_ref()))
        .collect()
}

pub(crate) fn widen_type(a: arrow_schema::DataType, b: arrow_schema::DataType) -> arrow_schema::DataType {
    use arrow_schema::{DataType, Field};
    use std::sync::Arc;
    match (a, b) {
        (DataType::Null, x) | (x, DataType::Null) => x,
        (DataType::List(fa), DataType::List(fb)) => DataType::List(Arc::new(Field::new(
            fa.name(),
            widen_type(fa.data_type().clone(), fb.data_type().clone()),
            true,
        ))),
        (DataType::LargeList(fa), DataType::LargeList(fb)) => DataType::LargeList(Arc::new(Field::new(
            fa.name(),
            widen_type(fa.data_type().clone(), fb.data_type().clone()),
            true,
        ))),
        (DataType::Struct(fa), DataType::Struct(fb)) if fa.len() == fb.len() => DataType::Struct(
            fa.iter()
                .zip(fb.iter())
                .map(|(x, y)| {
                    Arc::new(Field::new(
                        x.name(),
                        widen_type(x.data_type().clone(), y.data_type().clone()),
                        x.is_nullable() || y.is_nullable(),
                    ))
                })
                .collect(),
        ),
        (x, _) => x,
    }
}

pub(crate) async fn keymap_lookup_rows(
    store: &fg_store::objstore::Store,
    runs: &[crate::storage::Run],
    keys: &[fg_model::ids::Key],
) -> Result<Vec<Option<fg_model::formats::Row>>> {
    use fg_model::formats::{Payload, Row};
    use fg_model::ids::FileId;
    let slices: Vec<_> = runs.iter().map(|r| (&r.path, r.tail.clone())).collect();
    let hits = fg_store::lancefile::probe_lsm_slices_indexed(store, &slices, keys).await?;
    Ok(hits
        .into_iter()
        .map(|h| match h {
            Some((ri, fg_model::edge::IndexValue::Inline(b))) if b.len() == Row::WIDTH => {
                let mut r = Row::get(&b);
                if r.file == FileId(0) {
                    r.file = runs[ri].file;
                }
                Some(r)
            }
            _ => None,
        })
        .collect())
}
