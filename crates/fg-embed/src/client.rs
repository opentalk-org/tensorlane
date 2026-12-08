//! `Client`: client side of `rpc/<n>` streams shared by local mode, `_native`, and `fg`.

use arrow_array::{ArrayRef, LargeBinaryArray, RecordBatch, StringArray};
use arrow_buffer::{Buffer, OffsetBuffer, ScalarBuffer};
use fg_link::{Link, Stream};
use fg_logic::ir::GraphSpec;
use fg_model::wire::{Mark, Msg, Reply, Rpc};
use fg_model::{Error, Result, ids::JobId, record::JobState, rpc::BLOBS, rpc::Submit};
use futures::future::BoxFuture;
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, atomic::AtomicU64, atomic::Ordering::Relaxed};

type Blobs<'a> = &'a [(String, PathBuf)];
type Rows = Vec<RecordBatch>;

pub trait Reopen: Send + Sync {
    fn reopen(&self) -> BoxFuture<'_, Result<Link>>;
}

pub struct Client {
    link: Mutex<Arc<Link>>,
    relink: tokio::sync::Mutex<()>,
    reopen: Option<Arc<dyn Reopen>>,
    pub next: AtomicU64,
    sent_blobs: Mutex<VecDeque<String>>,
    catalog: Option<fg_coordinator::Catalog>,
    store: Option<fg_store::objstore::Store>,
}

impl Client {
    pub fn new(link: Link) -> Client {
        let (link, relink) = (Mutex::new(Arc::new(link)), tokio::sync::Mutex::new(()));
        Client {
            link,
            relink,
            reopen: None,
            next: AtomicU64::new(0),
            sent_blobs: Default::default(),
            catalog: None,
            store: None,
        }
    }
    pub fn reopening(link: Link, reopen: Arc<dyn Reopen>) -> Client {
        Client { reopen: Some(reopen), ..Client::new(link) }
    }
    pub(crate) fn with_local(
        mut self,
        catalog: fg_coordinator::Catalog,
        store: fg_store::objstore::Store,
    ) -> Self {
        self.catalog = Some(catalog);
        self.store = Some(store);
        self
    }
    pub(crate) fn catalog(&self) -> Option<&fg_coordinator::Catalog> {
        self.catalog.as_ref()
    }
    pub(crate) fn store(&self) -> Option<&fg_store::objstore::Store> {
        self.store.as_ref()
    }
    pub fn is_remote(&self) -> bool {
        self.catalog.is_none()
    }
    pub fn link(&self) -> Arc<Link> {
        self.link.lock().unwrap().clone()
    }
    async fn relink(&self, lost: &Arc<Link>, reopen: &dyn Reopen) -> Result<Arc<Link>> {
        let _one = self.relink.lock().await;
        let current = self.link();
        if !Arc::ptr_eq(&current, lost) {
            return Ok(current);
        }
        let link = Arc::new(reopen.reopen().await?);
        self.sent_blobs.lock().unwrap().clear();
        *self.link.lock().unwrap() = link.clone();
        Ok(link)
    }
    pub async fn define(&self, table: &str, rows: RecordBatch) -> Result<()> {
        let rpc = Rpc::Define { table: table.into(), options: Default::default() };
        self.rpc(rpc, vec![rows]).await.map(drop)
    }
    pub async fn update(&self, table: &str, id: &str, row: RecordBatch) -> Result<()> {
        self.rpc(Rpc::Update { table: table.into(), id: id.into() }, vec![row]).await.map(drop)
    }
    pub async fn upsert(&self, table: &str, rows: RecordBatch) -> Result<()> {
        self.rpc(Rpc::Upsert { table: table.into() }, vec![rows]).await.map(drop)
    }
    pub async fn delete_where(&self, table: &str, predicate: &str) -> Result<()> {
        self.rpc(Rpc::DeleteWhere { table: table.into(), predicate: predicate.into() }, vec![])
            .await
            .map(drop)
    }
    pub async fn tag(&self, job: JobId, tag: &str) -> Result<()> {
        self.rpc(Rpc::Tag { job, tag: tag.into() }, vec![]).await.map(drop)
    }
    pub async fn sql(&self, q: &str) -> Result<Vec<RecordBatch>> {
        let rpc = Rpc::Sql { query: q.into(), params: "null".into(), ir: None };
        Ok(self.rpc(rpc, vec![]).await?.1)
    }
    pub async fn get(&self, table: &str, column: &str) -> Result<ArrayRef> {
        let rpc = Rpc::Get { table: table.into(), column: column.into(), ir: None };
        let batches = self.rpc(rpc, vec![]).await?.1;
        let cols: Vec<_> = batches.iter().map(|b| b.column(0).as_ref()).collect();
        match cols.is_empty() {
            true => Err(Error::Failed(format!("get {table}.{column}: no answer rows"))),
            false => Ok(arrow_select::concat::concat(&cols)?),
        }
    }
    pub async fn run(&self, g: &GraphSpec) -> Result<JobId> {
        let submit = Submit { ir: g.encode(), ..Submit::default() };
        match self.rpc(Rpc::Run(Box::new(submit)), vec![]).await?.0 {
            Reply::Job(job) => Ok(job),
            other => Err(unexpected(&other)),
        }
    }
    pub async fn wait(&self, job: &JobId) -> Result<JobState> {
        match self.rpc(Rpc::Wait { job: *job, timeout_ms: None }, vec![]).await?.0 {
            Reply::State(state) => Ok(state),
            other => Err(unexpected(&other)),
        }
    }
    pub async fn rpc(&self, rpc: Rpc, rows: Rows) -> Result<(Reply, Rows)> {
        self.rpc_blobs(rpc, &[], rows).await
    }
    pub async fn rpc_blobs(&self, rpc: Rpc, blobs: Blobs<'_>, rows: Rows) -> Result<(Reply, Rows)> {
        if matches!(rpc, Rpc::Gc { .. }) {
            self.sent_blobs.lock().unwrap().clear();
        }
        let is_run = matches!(rpc, Rpc::Run(_));
        let send: Vec<_> = if is_run && !blobs.is_empty() {
            let k = self.sent_blobs.lock().unwrap();
            blobs.iter().filter(|(h, _)| !k.contains(h)).cloned().collect()
        } else {
            blobs.to_vec()
        };
        let (reply, mut answer) = match self.request_blobs(rpc.clone(), &send, rows.clone()).await {
            Ok(ok) => {
                if is_run && !send.is_empty() {
                    let mut k = self.sent_blobs.lock().unwrap();
                    send.iter().for_each(|(h, _)| (k.retain(|x| x != h), k.push_back(h.clone())).0);
                    while k.len() > 4 {
                        k.pop_front();
                    }
                }
                ok
            }
            Err(Error::Invalid(ref m))
                if is_run && send.len() < blobs.len() && m.contains("was not sent") =>
            {
                self.sent_blobs.lock().unwrap().clear();
                self.request_blobs(rpc, blobs, rows).await?
            }
            Err(e) => return Err(e),
        };
        let mut out = vec![];
        while let Some(b) = answer.next().await? {
            out.push(b);
        }
        Ok((reply, out))
    }
    pub async fn request(&self, rpc: Rpc, rows: Rows) -> Result<(Reply, Answer)> {
        self.request_blobs(rpc, &[], rows).await
    }
    async fn request_blobs(&self, rpc: Rpc, blobs: Blobs<'_>, rows: Rows) -> Result<(Reply, Answer)> {
        let (mut link, mut retried) = (self.link(), false);
        loop {
            let reopen = self.reopen.as_deref().filter(|_| !retried);
            let bye = || link.try_accept().is_some_and(|s| s.name() == "bye");
            if let Some(r) = reopen
                && (link.is_lost() || bye())
            {
                link = self.relink(&link, r).await?;
            }
            let send = async {
                let s = link.open(&format!("rpc/{}", self.next.fetch_add(1, Relaxed))).await?;
                s.send(Msg::Rpc(rpc.clone())).await?;
                send_blobs(&s, blobs).await?;
                for b in rows.clone() {
                    s.send(Msg::Batch(b)).await?;
                }
                s.close().await;
                Ok::<_, Error>(s)
            };
            let sent = match send.await {
                Ok(s) => Some(s),
                Err(Error::Transient(_)) if reopen.is_some() => None,
                Err(e) => return Err(e),
            };
            if let Some(s) = sent {
                let lost = match s.recv().await {
                    Ok(Some(Msg::Reply(reply))) => return Ok((reply, Answer(Some(s)))),
                    Ok(Some(Msg::Failed(f))) => return Err(f.into()),
                    Err(Error::Transient(e)) if reopen.is_some() => e,
                    Ok(None) if reopen.is_some() && link.is_lost() => "the link closed".into(),
                    Err(e) => return Err(e),
                    Ok(o) => {
                        return Err(Error::Failed(format!("rpc: {} instead of a reply", kind(o.as_ref()))));
                    }
                };
                if !repeatable(&rpc) {
                    let msg = "the store's host went before answering; the request may have taken effect";
                    return Err(Error::Transient(format!("{msg} ({lost})")));
                }
            }
            let r = reopen.expect("a lost link is retried only with reopen");
            (link, retried) = (self.relink(&link, r).await?, true);
        }
    }
}

fn repeatable(rpc: &Rpc) -> bool {
    use Rpc::*;
    matches!(rpc, Sql { .. } | Get { .. } | GetValue { .. } | GetBlob { .. } | Status { .. } | Wait { .. })
        || matches!(rpc, Open { .. } | Define { .. } | Declare { .. } | Logs { .. } | Progress { .. })
}

const OWN_PACK: u64 = 4 << 20;

async fn send_blobs(stream: &Stream, blobs: Blobs<'_>) -> Result<()> {
    let (mut small_h, mut small_b, mut large) = (vec![], vec![], vec![]);
    for (hash, path) in blobs {
        let err = |e| Error::Failed(format!("blob {path:?}: {e}"));
        let len = std::fs::metadata(path).map_err(err)?.len();
        if len <= OWN_PACK {
            small_h.push(hash.as_str());
            small_b.push(std::fs::read(path).map_err(err)?);
        } else {
            large.push((hash.as_str(), path, len));
        }
    }
    if !small_h.is_empty() {
        let h: ArrayRef = Arc::new(StringArray::from(small_h));
        let b: ArrayRef = Arc::new(LargeBinaryArray::from_iter_values(small_b));
        stream.send(Msg::Batch(blob_frame(h, b, "")?)).await?;
    }
    for (hash, path, mut left) in large {
        let err = |e| Error::Failed(format!("blob {path:?}: {e}"));
        let mut file = std::fs::File::open(path).map_err(err)?;
        while left > 0 {
            let take = left.min(fg_store::objstore::PART as u64) as usize;
            let read = tokio::task::spawn_blocking(move || -> std::io::Result<_> {
                let mut buf = vec![0u8; take];
                std::io::Read::read_exact(&mut file, &mut buf)?;
                Ok((file, buf))
            });
            let (f, buf) = read.await.map_err(|e| Error::Failed(format!("blob read: {e}")))?.map_err(err)?;
            (file, left) = (f, left - take as u64);
            let off = OffsetBuffer::new(ScalarBuffer::from(vec![0i64, buf.len() as i64]));
            let h: ArrayRef = Arc::new(StringArray::from(vec![hash]));
            let b: ArrayRef = Arc::new(LargeBinaryArray::new(off, Buffer::from_vec(buf), None));
            stream.send(Msg::Batch(blob_frame(h, b, if left == 0 { "last" } else { "chunk" })?)).await?;
        }
    }
    Ok(())
}

pub(crate) fn blob_frame(hash: ArrayRef, bytes: ArrayRef, tag: &str) -> Result<RecordBatch> {
    let b = RecordBatch::try_from_iter([("hash", hash), ("bytes", bytes)])?;
    let m = b.schema().as_ref().clone().with_metadata([(BLOBS.into(), tag.into())].into());
    Ok(b.with_schema(Arc::new(m))?)
}

pub struct Answer(Option<Stream>);

impl Answer {
    pub async fn next(&mut self) -> Result<Option<RecordBatch>> {
        let Some(stream) = &self.0 else { return Ok(None) };
        match stream.recv().await? {
            Some(Msg::Batch(batch)) => return Ok(Some(batch)),
            Some(Msg::Mark(Mark::End)) => {}
            Some(Msg::Failed(f)) => return Err(f.into()),
            other => return Err(Error::Failed(format!("rpc: {} in an answer", kind(other.as_ref())))),
        }
        self.0 = None;
        Ok(None)
    }
}

pub fn unexpected(reply: &Reply) -> Error {
    Error::Failed(format!("rpc: unexpected reply {reply:?}"))
}

fn kind(msg: Option<&Msg>) -> String {
    match msg {
        None => "the end of the stream".into(),
        Some(Msg::Batch(_)) => "Batch".into(),
        Some(m) => format!("{m:?}").split(['(', ' ', '{']).next().unwrap_or_default().to_owned(),
    }
}

pub async fn dial_cluster(addr: &str, project: Option<&str>) -> Result<Link> {
    let (link, first) = Link::dial_cluster(addr, &format!("project/{}", project.unwrap_or(""))).await?;
    match first.recv().await {
        Ok(Some(Msg::Reply(_))) => Ok(link),
        Ok(Some(Msg::Failed(f))) => Err(f.into()),
        Err(e) => Err(e),
        Ok(other) => Err(Error::Failed(format!("cluster {addr}: answered {}", kind(other.as_ref())))),
    }
}
