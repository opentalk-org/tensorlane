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
    Head,
}
/// Fail transiently (a 503 callers retry), fail for good, report a missing object, wait until
/// `clear`, or delay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Unavailable,
    Deny,
    NotFound,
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
impl Request {
    /// The keys it names: its path, or a DeleteObjects call's keys, space-separated in `path`.
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.path.split(' ')
    }
}
#[derive(Debug, Default)]
struct Shared {
    rules: Mutex<Vec<(Op, String, Action)>>,
    log: Mutex<Vec<Request>>,
    blocked: AtomicUsize,
}
/// An `ObjectStore` that logs requests and fails, blocks or delays them by op and path prefix,
/// relative to the store root. Copies count as `Put`; lists are only logged.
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
    fn record(&self, op: Op, path: &str, range: Range<u64>) {
        let path = path.to_owned();
        self.s.log.lock().unwrap().push(Request { op, path, range });
    }
    /// The error a rule injects into `op` on `path`, after its block or delay.
    async fn fault(&self, op: Op, path: &Path) -> Option<Error> {
        let mut rule = self.rule(op, path);
        if rule == Some(Action::Block) {
            // Held until its rule changes, then the new rule applies: a held request can fail.
            self.s.blocked.fetch_add(1, SeqCst);
            while rule == Some(Action::Block) {
                tokio::time::sleep(Duration::from_millis(1)).await;
                rule = self.rule(op, path);
            }
            self.s.blocked.fetch_sub(1, SeqCst);
        }
        let (store, source, p) = ("S3", format!("injected {rule:?}").into(), path.to_string());
        match rule {
            None | Some(Action::Block) => None,
            Some(Action::Delay(d)) => {
                tokio::time::sleep(d).await;
                None
            }
            Some(Action::Unavailable) => Some(Error::Generic { store, source }),
            Some(Action::Deny) => Some(Error::PermissionDenied { path: p, source }),
            Some(Action::NotFound) => Some(Error::NotFound { path: p, source }),
        }
    }
    async fn call<T, F, R>(&self, op: Op, path: &Path, f: F, range: R) -> Result<T>
    where
        F: Future<Output = Result<T>>,
        R: FnOnce(&T) -> Range<u64>,
    {
        if let Some(error) = self.fault(op, path).await {
            self.record(op, path.as_ref(), 0..0);
            return Err(error);
        }
        // A request the store refused (a missing object, a failed condition) is a request too.
        let out = f.await;
        self.record(op, path.as_ref(), out.as_ref().map_or(0..0, range));
        out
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
        let upload = self.call(Op::Put, path, self.inner.put_multipart_opts(path, opts), |_| 0..0).await?;
        Ok(Box::new(Parts(upload, self.clone(), path.clone())))
    }
    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        let head = options.head;
        let get = self.inner.get_opts(path, options);
        let range = move |r: &GetResult| if head { 0..0 } else { r.range.clone() };
        self.call([Op::Get, Op::Head][usize::from(head)], path, get, range).await
    }
    /// One DeleteObjects call, and one logged request, per 1,000 keys, as S3's; rules apply per key.
    fn delete_stream(&self, paths: Paths) -> Paths {
        let this = self.clone();
        let batch = move |keys: Vec<Path>| {
            let this = this.clone();
            async move {
                let names = keys.iter().map(|p| p.as_ref()).collect::<Vec<_>>().join(" ");
                let (mut out, mut pass) = (vec![], vec![]);
                for p in keys {
                    match this.fault(Op::Delete, &p).await {
                        Some(e) => out.push(Err(e)),
                        None => pass.push(Ok(p)),
                    }
                }
                let gone = this.inner.delete_stream(futures::stream::iter(pass).boxed());
                out.extend(gone.collect::<Vec<_>>().await);
                this.record(Op::Delete, &names, 0..0);
                Ok::<_, Error>(futures::stream::iter(out))
            }
        };
        paths.try_chunks(1_000).map_err(|e| e.1).and_then(batch).try_flatten().boxed()
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.record(Op::List, prefix.map_or("", |p| p.as_ref()), 0..0);
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.record(Op::List, prefix.map_or("", |p| p.as_ref()), 0..0);
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        let copy = self.inner.copy_opts(from, to, options);
        self.call(Op::Put, to, copy, |_| 0..0).await
    }
}

/// Logs each part and the completion of a multipart upload as a PUT.
#[derive(Debug)]
struct Parts(Upload, FaultStore, Path);
#[async_trait]
impl MultipartUpload for Parts {
    fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
        self.1.record(Op::Put, self.2.as_ref(), 0..data.content_length() as u64);
        self.0.put_part(data)
    }
    async fn complete(&mut self) -> Result<PutResult> {
        self.1.record(Op::Put, self.2.as_ref(), 0..0);
        self.0.complete().await
    }
    async fn abort(&mut self) -> Result<()> {
        self.0.abort().await
    }
}
/// Requests by kind, and the `target` column of a docs/requests.md row (`G2 P3 tx1`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub get: u32,
    pub put: u32,
    pub list: u32,
    pub delete: u32,
    pub head: u32,
    pub tx: u32,
    /// Link messages between coordinator and node (Lease, Part, Ack, Notice, Fence).
    pub m: u32,
}
impl Counts {
    pub fn of(log: &[Request]) -> Counts {
        let mut c = Counts::default();
        for r in log {
            *[&mut c.get, &mut c.put, &mut c.list, &mut c.delete, &mut c.head][r.op as usize] += 1;
        }
        c
    }
    /// The target counts of row `id` of docs/requests.md.
    pub fn target(id: &str) -> Counts {
        let doc = include_str!("../../../docs/requests.md");
        let row = doc.lines().find(|l| l.starts_with(&format!("| `{id}` |"))).expect("a requests.md row");
        let mut c = Counts::default();
        for w in row.split('|').nth(4).unwrap().split_whitespace() {
            let (k, n) = w.split_at(w.find(|c: char| c.is_ascii_digit()).unwrap_or(w.len()));
            let slot = match k {
                "G" => &mut c.get,
                "P" => &mut c.put,
                "L" => &mut c.list,
                "D" => &mut c.delete,
                "H" => &mut c.head,
                "tx" => &mut c.tx,
                "M" => &mut c.m,
                _ => continue,
            };
            *slot = n.parse().unwrap_or(0);
        }
        c
    }
    /// G P H L D tx M.
    pub fn row(&self) -> [u32; 7] {
        [self.get, self.put, self.head, self.list, self.delete, self.tx, self.m]
    }
    /// The report of row `id` when a count differs from its target, with each request `seen`: a
    /// count below target is work skipped, or a target to lower with its reason.
    pub fn off(self, id: &str, seen: &[String]) -> Option<String> {
        let (got, want) = (self.row(), Counts::target(id).row());
        let text = format!("{id}: G P H L D tx M {got:?}, target {want:?}");
        (got != want).then(|| text + &seen.iter().map(|r| format!("\n      {r}")).collect::<String>())
    }
}

/// The write transactions an SQLite catalog at `db` committed so far, from its WAL.
pub fn transactions(db: &std::path::Path) -> u32 {
    transaction_pages(db).len() as u32
}
/// The pages each write transaction of the SQLite catalog at `db` wrote so far, from its WAL.
pub fn transaction_pages(db: &std::path::Path) -> Vec<Vec<u32>> {
    let wal = std::fs::read(db.with_extension("sqlite-wal")).unwrap_or_default();
    let be = |b: &[u8]| u32::from_be_bytes(b.try_into().unwrap());
    let Some(body) = wal.get(32..) else { return vec![] };
    // WAL frame header: page, database size after a commit (else 0), the WAL header's salts.
    let (mut out, mut pages) = (vec![], vec![]);
    for f in body.chunks_exact(24 + be(&wal[8..12]) as usize).take_while(|f| f[8..16] == wal[16..24]) {
        pages.push(be(&f[0..4]));
        if be(&f[4..8]) != 0 {
            out.push(std::mem::take(&mut pages));
        }
    }
    out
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

/// Whether MVP `n` is claimed (`FG_MVP`, default 5: every MVP), as the Python `mvp(n)` mark: a test of a
/// later MVP returns early, saying so, until the env claims its MVP.
pub fn mvp(n: u32) -> bool {
    let reached = std::env::var("FG_MVP").ok().and_then(|v| v.parse().ok()).unwrap_or(5);
    if n > reached {
        eprintln!("skipped: needs MVP {n} (FG_MVP={reached})");
    }
    n <= reached
}
