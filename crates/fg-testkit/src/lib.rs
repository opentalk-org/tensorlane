//! Test helpers (dev-dependency only): FaultStore, FakeClock, eventually, temp store roots, cases!.

use async_trait::async_trait;
use futures::stream::{BoxStream, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{CopyOptions, Error, GetOptions, GetResult, ListResult, MultipartUpload};
use object_store::{ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload};
use object_store::{PutResult, Result};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    Get,
    Put,
    List,
    Delete,
}
/// Fail transiently (a 503 callers retry), fail for good, wait until `clear`, or delay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Unavailable,
    Deny,
    Block,
    Delay(Duration),
}
/// A logged request; `range` is the bytes moved (empty for all but completed GETs and PUTs).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub op: Op,
    pub path: String,
    pub range: Range<u64>,
}
#[derive(Debug, Default)]
struct Shared {
    rules: Mutex<Vec<(Op, String, Action)>>,
    log: Mutex<Vec<Request>>,
    blocked: AtomicUsize,
}
/// An `ObjectStore` that logs requests and fails, blocks or delays them by op and path prefix,
/// relative to the store root. Copies count as `Put`; lists and deletes are only logged.
#[derive(Clone, Debug)]
pub struct FaultStore {
    inner: Arc<dyn ObjectStore>,
    s: Arc<Shared>,
}
impl FaultStore {
    pub fn new(inner: Arc<dyn ObjectStore>) -> Self {
        let s = Arc::default();
        Self { inner, s }
    }
    pub fn inject(&self, op: Op, prefix: &str, action: Action) {
        self.rules().push((op, prefix.to_owned(), action));
    }
    /// Removes every rule whose prefix starts with `prefix`, releasing its blocked requests.
    pub fn clear(&self, prefix: &str) {
        self.rules().retain(|r| !r.1.starts_with(prefix));
    }
    pub fn blocked(&self) -> usize {
        self.s.blocked.load(SeqCst)
    }
    pub fn take_requests(&self) -> Vec<Request> {
        std::mem::take(&mut self.s.log.lock().unwrap())
    }
    fn rules(&self) -> MutexGuard<'_, Vec<(Op, String, Action)>> {
        self.s.rules.lock().unwrap()
    }
    fn rule(&self, op: Op, path: &Path) -> Option<Action> {
        let hit = |r: &&(Op, String, Action)| r.0 == op && path.as_ref().starts_with(&r.1);
        self.rules().iter().find(hit).map(|r| r.2)
    }
    fn record(&self, op: Op, path: &Path, range: Range<u64>) {
        let path = path.as_ref().to_owned();
        self.s.log.lock().unwrap().push(Request { op, path, range });
    }
    async fn call<T, F, R>(&self, op: Op, path: &Path, f: F, range: R) -> Result<T>
    where
        F: Future<Output = Result<T>>,
        R: FnOnce(&T) -> Range<u64>,
    {
        let rule = self.rule(op, path);
        let (store, source, p) = ("S3", format!("injected {rule:?}").into(), path.to_string());
        let error = match rule {
            None => None,
            Some(Action::Delay(d)) => {
                tokio::time::sleep(d).await;
                None
            }
            Some(Action::Block) => {
                self.s.blocked.fetch_add(1, SeqCst);
                while self.rule(op, path) == Some(Action::Block) {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                self.s.blocked.fetch_sub(1, SeqCst);
                None
            }
            Some(Action::Unavailable) => Some(Error::Generic { store, source }),
            Some(Action::Deny) => Some(Error::PermissionDenied { path: p, source }),
        };
        if let Some(error) = error {
            self.record(op, path, 0..0);
            return Err(error);
        }
        let out = f.await?;
        self.record(op, path, range(&out));
        Ok(out)
    }
}
impl std::fmt::Display for FaultStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FaultStore({})", self.inner)
    }
}
type Paths = BoxStream<'static, Result<Path>>;
type Upload = Box<dyn MultipartUpload>;
#[async_trait]
impl ObjectStore for FaultStore {
    async fn put_opts(&self, path: &Path, data: PutPayload, opts: PutOptions) -> Result<PutResult> {
        let len = data.content_length() as u64;
        let put = self.inner.put_opts(path, data, opts);
        self.call(Op::Put, path, put, |_| 0..len).await
    }
    async fn put_multipart_opts(&self, path: &Path, opts: PutMultipartOptions) -> Result<Upload> {
        let upload = self.inner.put_multipart_opts(path, opts);
        self.call(Op::Put, path, upload, |_| 0..0).await
    }
    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        let head = options.head;
        let get = self.inner.get_opts(path, options);
        let range = move |r: &GetResult| if head { 0..0 } else { r.range.clone() };
        self.call(Op::Get, path, get, range).await
    }
    fn delete_stream(&self, paths: Paths) -> Paths {
        let this = self.clone();
        let logged = paths.inspect_ok(move |p| this.record(Op::Delete, p, 0..0));
        self.inner.delete_stream(logged.boxed())
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.record(Op::List, &prefix.cloned().unwrap_or_default(), 0..0);
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.record(Op::List, &prefix.cloned().unwrap_or_default(), 0..0);
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        let copy = self.inner.copy_opts(from, to, options);
        self.call(Op::Put, to, copy, |_| 0..0).await
    }
}

/// A local store root (`file://` `url`) in a temp `dir` that also holds the catalog.
pub struct TempStore {
    pub dir: tempfile::TempDir,
    pub url: String,
    pub faults: FaultStore,
}
impl Default for TempStore {
    fn default() -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let local = object_store::local::LocalFileSystem::new_with_prefix(dir.path());
        let faults = FaultStore::new(Arc::new(local.expect("local store")));
        let url = format!("file://{}", dir.path().display());
        Self { dir, url, faults }
    }
}
/// A clock that moves only when the test advances it; `now` starts at zero. Clones share time.
#[derive(Clone, Debug, Default)]
pub struct FakeClock(Arc<AtomicU64>);
impl FakeClock {
    pub fn now(&self) -> Duration {
        Duration::from_nanos(self.0.load(SeqCst))
    }
    pub fn advance(&self, by: Duration) {
        self.0.fetch_add(by.as_nanos() as u64, SeqCst);
    }
}

/// Polls `cond` until it holds; panics when `deadline` passes first.
pub async fn eventually(deadline: Duration, mut cond: impl AsyncFnMut() -> bool) {
    let end = Instant::now() + deadline;
    while !cond().await {
        assert!(Instant::now() < end, "not met within {deadline:?}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// `cases!(for x in { "name" => value, ... } { body })` runs `body` inline per case, naming it.
#[macro_export]
macro_rules! cases {
    (for $pat:pat in { $($name:literal => $case:expr),+ $(,)? } $body:block) => {
        for (name, case) in [$(($name, $case)),+] {
            eprintln!("case {name}");
            let $pat = case;
            $body
        }
    };
}
