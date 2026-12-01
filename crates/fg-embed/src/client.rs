//! `Client`: the client side of `rpc/<n>` streams, shared by local mode, `_native` and `fg`:
//! `Rpc`, the request rows as `Batch`es, then close; the answer is `Reply` (or `Failed`),
//! `Batch`* and `Mark::End` (docs/contracts.md K5), read with credit by `Answer`.

use arrow_array::{ArrayRef, RecordBatch};
use fg_link::{Link, Stream};
use fg_logic::ir::GraphSpec;
use fg_model::ids::JobId;
use fg_model::record::JobState;
use fg_model::rpc::Submit;
use fg_model::wire::{Mark, Msg, Reply, Rpc};
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

/// How a client reaches its store again once its link is lost: `Embed` opens the store again,
/// hosting it when no process does.
pub trait Reopen: Send + Sync {
    fn reopen(&self) -> BoxFuture<'_, Result<Link>>;
}

/// A link to a coordinator.
pub struct Client {
    link: Mutex<Arc<Link>>,
    /// Held while one request replaces a lost link, so the others use its new one.
    relink: tokio::sync::Mutex<()>,
    reopen: Option<Arc<dyn Reopen>>,
    /// Requests sent so far, each on its own `rpc/<n>` stream.
    pub next: AtomicU64,
}

impl Client {
    pub fn new(link: Link) -> Client {
        let (link, relink) = (Mutex::new(Arc::new(link)), tokio::sync::Mutex::new(()));
        Client { link, relink, reopen: None, next: AtomicU64::new(0) }
    }

    /// A client that reopens its store when the link is lost.
    pub fn reopening(link: Link, reopen: Arc<dyn Reopen>) -> Client {
        Client { reopen: Some(reopen), ..Client::new(link) }
    }

    pub fn link(&self) -> Arc<Link> {
        self.link.lock().unwrap().clone()
    }

    /// A link in place of `lost`: one another request made already, or a new one.
    async fn relink(&self, lost: &Arc<Link>, reopen: &dyn Reopen) -> Result<Arc<Link>> {
        let _one = self.relink.lock().await;
        let current = self.link();
        if !Arc::ptr_eq(&current, lost) {
            return Ok(current);
        }
        let link = Arc::new(reopen.reopen().await?);
        *self.link.lock().unwrap() = link.clone();
        Ok(link)
    }

    pub async fn define(&self, table: &str, rows: RecordBatch) -> Result<()> {
        self.done(Rpc::Define { table: table.into(), options: Default::default() }, vec![rows]).await
    }

    pub async fn update(&self, table: &str, id: &str, row: RecordBatch) -> Result<()> {
        self.done(Rpc::Update { table: table.into(), id: id.into() }, vec![row]).await
    }

    pub async fn sql(&self, q: &str) -> Result<Vec<RecordBatch>> {
        let rpc = Rpc::Sql { query: q.into(), params: "null".into(), ir: None };
        Ok(self.rpc(rpc, vec![]).await?.1)
    }

    /// A column in `_pos` order.
    pub async fn get(&self, table: &str, column: &str) -> Result<ArrayRef> {
        let rpc = Rpc::Get { table: table.into(), column: column.into(), ir: None };
        let batches = self.rpc(rpc, vec![]).await?.1;
        let columns: Vec<&dyn arrow_array::Array> = batches.iter().map(|b| b.column(0).as_ref()).collect();
        match columns.is_empty() {
            true => Err(Error::Failed(format!("get {table}.{column}: no answer rows"))),
            false => Ok(arrow_select::concat::concat(&columns)?),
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

    /// One request and its whole answer.
    pub async fn rpc(&self, rpc: Rpc, rows: Vec<RecordBatch>) -> Result<(Reply, Vec<RecordBatch>)> {
        let (reply, mut answer) = self.request(rpc, rows).await?;
        let mut out = vec![];
        while let Some(batch) = answer.next().await? {
            out.push(batch);
        }
        Ok((reply, out))
    }

    /// One request: its reply, and its answer rows to read with credit.
    ///
    /// A request that could not be sent because the store's host went is sent again on a reopened
    /// link; one whose reply was lost is sent again only if repeating it is harmless (`repeatable`),
    /// and otherwise fails saying it may have taken effect.
    pub async fn request(&self, rpc: Rpc, rows: Vec<RecordBatch>) -> Result<(Reply, Answer)> {
        let (mut link, mut retried) = (self.link(), false);
        loop {
            let reopen = self.reopen.as_deref().filter(|_| !retried);
            let bye = || link.try_accept().is_some_and(|s| s.name() == "bye"); // the host is leaving
            if let Some(reopen) = reopen
                && (link.is_lost() || bye())
            {
                link = self.relink(&link, reopen).await?;
            }
            let sent = match self.send(&link, rpc.clone(), rows.clone()).await {
                Ok(stream) => Some(stream),
                Err(Error::Transient(_)) if reopen.is_some() => None, // not sent whole: not run
                Err(e) => return Err(e),
            };
            if let Some(stream) = sent {
                let lost = match stream.recv().await {
                    Ok(Some(Msg::Reply(reply))) => return Ok((reply, Answer(Some(stream)))),
                    Ok(Some(Msg::Failed(f))) => return Err(f.into()),
                    Err(Error::Transient(e)) if reopen.is_some() => e,
                    Ok(None) if reopen.is_some() && link.is_lost() => "the link closed".into(),
                    Err(e) => return Err(e),
                    Ok(other) => {
                        return Err(Error::Failed(format!(
                            "rpc: {} instead of a reply",
                            kind(other.as_ref())
                        )));
                    }
                };
                if !repeatable(&rpc) {
                    let what = "the store's host went before answering; the request may have taken effect";
                    return Err(Error::Transient(format!("{what} ({lost})")));
                }
            }
            let reopen = reopen.expect("a lost link is retried only with reopen");
            (link, retried) = (self.relink(&link, reopen).await?, true);
        }
    }

    async fn send(&self, link: &Link, rpc: Rpc, rows: Vec<RecordBatch>) -> Result<Stream> {
        let n = self.next.fetch_add(1, Relaxed);
        let stream = link.open(&format!("rpc/{n}")).await?;
        stream.send(Msg::Rpc(rpc)).await?;
        for batch in rows {
            stream.send(Msg::Batch(batch)).await?;
        }
        stream.close().await;
        Ok(stream)
    }

    async fn done(&self, rpc: Rpc, rows: Vec<RecordBatch>) -> Result<()> {
        self.rpc(rpc, rows).await.map(drop)
    }
}

/// Whether sending `rpc` again after its reply was lost leaves the same state: reads, and
/// definitions that sync to what they carry.
fn repeatable(rpc: &Rpc) -> bool {
    use Rpc::*;
    let reads = matches!(rpc, Sql { .. } | Get { .. } | GetValue { .. } | GetBlob { .. } | Status { .. });
    reads
        || matches!(
            rpc,
            Wait { .. } | Open { .. } | Define { .. } | Declare { .. } | Logs { .. } | Progress { .. }
        )
}

/// The rows of an answer, read one batch at a time.
pub struct Answer(Option<Stream>);

impl Answer {
    /// The next batch; `None` after `Mark::End`.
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

/// A message's variant name, for errors.
fn kind(msg: Option<&Msg>) -> String {
    let Some(msg) = msg else { return "the end of the stream".into() };
    let debug = match msg {
        Msg::Batch(_) => return "Batch".into(),
        msg => format!("{msg:?}"),
    };
    debug.split(['(', ' ', '{']).next().unwrap_or_default().to_owned()
}

/// A link to the cluster at `addr` for `project` (`None`: the cluster's own tokens and stores),
/// once the server has routed it there.
pub async fn dial_cluster(addr: &str, project: Option<&str>) -> Result<Link> {
    let (link, first) = Link::dial_cluster(addr, &format!("project/{}", project.unwrap_or(""))).await?;
    match first.recv().await {
        Ok(Some(Msg::Reply(_))) => Ok(link),
        Ok(Some(Msg::Failed(f))) => Err(f.into()),
        Err(e) => Err(e),
        Ok(other) => Err(Error::Failed(format!("cluster {addr}: answered {}", kind(other.as_ref())))),
    }
}
