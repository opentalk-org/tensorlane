//! `count=N` ranks (core-model §4). A rows op's group is one lease that deals input row j to rank
//! `j mod N` (`Ranks`). An actor's rank r is a lease of its own: the handle sends each call to
//! every rank and rank 0 replies and logs (`Quiet` drops the other ranks' writes). A rank's process opens
//! once (`Once`): its death ends the lease, and the coordinator relets the whole group from the
//! last checkpoint with fresh `PEERS` (`groups::rank_failed`).

use crate::bucket::{self, Host, Out, Reply};
use crate::engine::{Driver, Event, InputSpec, Sink};
use crate::range::Range;
use arrow_array::{RecordBatch, UInt32Array};
use fg_model::formats::Loc;
use fg_model::ids::{FileId, TableId};
use fg_model::wire::{Call, Init, Msg};
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use lance::deps::datafusion::arrow::compute::take_record_batch;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinHandle;

/// The N ranks of a rows op's `count=N` group, one lease: input row j in table order goes to rank
/// `j mod N`, whose chain (call key `bucket_key(group key, r)`, block `blocks.start + r`) runs on
/// a process of its own with that rank's environment. The ranks run together: a collective waits
/// for all of them, so the end reaches every rank before any is waited for.
pub(crate) struct Ranks {
    pub(crate) ranges: Vec<Range>,
    /// Input rows seen: the next row's j.
    pub(crate) next: u64,
    pub(crate) wake: Arc<Notify>,
}

impl Ranks {
    pub(crate) fn new(mut ranges: Vec<Range>) -> Ranks {
        let wake = Arc::new(Notify::new());
        ranges.iter_mut().for_each(|r| r.wake = Some(wake.clone()));
        Ranks { ranges, next: 0, wake }
    }
}

impl Driver for Ranks {
    fn inputs(&self) -> Vec<InputSpec> {
        Driver::inputs(&self.ranges[0])
    }
    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let Msg::Rows { batch, file } = &ev.msg else {
                for r in &mut self.ranges {
                    Driver::event(r, ev.clone(), sink).await?;
                }
                return Ok(());
            };
            let (j, n) = (self.next, self.ranges.len() as u64);
            self.next += batch.num_rows() as u64;
            for (r, range) in self.ranges.iter_mut().enumerate() {
                let mine = (0..batch.num_rows() as u64).filter(|i| (j + i) % n == r as u64);
                let mine = take_record_batch(batch, &UInt32Array::from_iter_values(mine.map(|i| i as u32)))?;
                let msg = Msg::Rows { batch: mine, file: *file };
                Driver::event(range, Event { table: ev.table, msg }, sink).await?;
            }
            Ok(())
        })
    }
    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            for r in &mut self.ranges {
                r.round(sink).await?;
            }
            Ok(())
        })
    }
    /// Ends every rank's inputs, waits for all their calls' ends, then ends the output edge.
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            for r in &mut self.ranges {
                r.close(sink).await?;
            }
            loop {
                let mut running = false;
                for r in &mut self.ranges {
                    r.replies(sink, None).await?;
                    running |= r.running();
                }
                if !running {
                    break;
                }
                self.wake.notified().await;
            }
            sink.downstream(Msg::Mark(fg_model::wire::Mark::End)).await;
            Ok(())
        })
    }
    fn stealable(&self) -> bool {
        false
    }
    fn takes_marks(&self) -> bool {
        true
    }
    fn done(&self) -> bool {
        self.ranges.iter().all(|r| r.status != fg_model::record::ChainStatus::Open)
    }
    /// Each rank's replies wake the engine, and `finish` while it waits for them.
    fn wake_on(&mut self, wake: Arc<Notify>) -> bool {
        self.ranges.iter_mut().for_each(|r| r.wake = Some(wake.clone()));
        self.wake = wake;
        true
    }
}

/// `PEERS` of a group on this node: a free port per rank.
pub(crate) fn local_peers(n: u32) -> Result<Vec<String>> {
    let failed = |e: std::io::Error| Error::Failed(format!("rank ports: {e}"));
    let bound = (0..n).map(|_| std::net::TcpListener::bind("127.0.0.1:0")); // all held, so distinct
    let bound: Vec<_> = bound.collect::<std::io::Result<_>>().map_err(failed)?;
    let port =
        |l: &std::net::TcpListener| Ok(format!("127.0.0.1:{}", l.local_addr().map_err(failed)?.port()));
    bound.iter().map(port).collect()
}

/// A worker's call stream as a reply (here for `exited`, which a rank's `Group` watches).
impl Reply for crate::procs::CallStream {
    fn send(&self, m: Msg) -> BoxFuture<'_, Result<()>> {
        Box::pin(crate::procs::CallStream::send(self, m))
    }
    fn recv(&self) -> BoxFuture<'_, Result<Option<Msg>>> {
        Box::pin(crate::procs::CallStream::recv(self))
    }
    fn exited(&self) -> BoxFuture<'_, ()> {
        Box::pin(crate::procs::CallStream::exited(self))
    }
}

/// A rank's host: its actor process opens once, so a dead rank fails its lease, as collectives
/// keep per-process state.
pub(crate) struct Once(pub(crate) Arc<dyn Host>, pub(crate) AtomicBool);

impl Host for Once {
    fn call(&self, call: Call) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        self.0.call(call)
    }
    fn blob<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, Result<Vec<u8>>> {
        self.0.blob(hash)
    }
    fn rescan(&self, table: TableId) -> BoxStream<'static, Result<Msg>> {
        self.0.rescan(table)
    }
    fn actor(&self, init: Init) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        match self.1.swap(true, Relaxed) {
            false => Box::pin(async move {
                Ok(Box::new(Group::new(vec![self.0.actor(init).await?])) as Box<dyn Reply>)
            }),
            true => Box::pin(std::future::ready(Err(Error::Transient("a rank of the actor died".into())))),
        }
    }
}

/// The sink of an actor's rank above 0: it runs every call, and rank 0 alone logs them.
pub(crate) struct Quiet<'a>(pub(crate) &'a mut dyn bucket::Sink);

impl bucket::Sink for Quiet<'_> {
    fn rows(&mut self, batch: RecordBatch) -> BoxFuture<'_, Result<Loc>> {
        let loc = Loc { file: FileId(0), row: 0, n: batch.num_rows() as u32 };
        Box::pin(std::future::ready(Ok(loc)))
    }
    fn blob(&mut self, _: Vec<u8>) -> BoxFuture<'_, Result<String>> {
        Box::pin(std::future::ready(Ok(String::new())))
    }
    fn put(&mut self, _: Out) {}
    fn commit(&mut self) -> BoxFuture<'_, Result<()>> {
        self.0.commit()
    }
    fn due(&mut self) -> BoxFuture<'_, ()> {
        self.0.due()
    }
    fn flush(&mut self) -> BoxFuture<'_, Result<()>> {
        self.0.flush()
    }
    fn landed(&mut self, reply: RecordBatch) -> BoxFuture<'_, Result<RecordBatch>> {
        self.0.landed(reply)
    }
}

/// A rank's actor stream, read by a task so a break is seen while idle (`Reply::broken`): a
/// send goes to all its streams, the first one's messages are the replies, the others' are
/// drained, and the first to end or break marks it dead.
struct Group {
    ranks: Vec<Arc<dyn Reply>>,
    replies: tokio::sync::Mutex<mpsc::Receiver<Result<Option<Msg>>>>,
    dead: Arc<watch::Sender<bool>>,
    readers: Vec<JoinHandle<()>>,
}

impl Group {
    fn new(opened: Vec<Box<dyn Reply>>) -> Group {
        let ranks: Vec<Arc<dyn Reply>> = opened.into_iter().map(Arc::from).collect();
        let (tx, replies) = mpsc::channel(crate::actor::CALLS);
        let dead = Arc::new(watch::Sender::new(false));
        let read = |(r, rank): (usize, &Arc<dyn Reply>)| {
            let (rank, tx, dead) = (rank.clone(), (r == 0).then(|| tx.clone()), dead.clone());
            tokio::spawn(async move {
                loop {
                    let m = tokio::select! {
                        m = rank.recv() => m,
                        () = rank.exited() => Err(Error::Transient("a rank's process exited".into())),
                    };
                    let alive = matches!(m, Ok(Some(_)));
                    if let Some(tx) = &tx {
                        drop(tx.send(m).await);
                    }
                    if !alive {
                        dead.send_replace(true);
                        return;
                    }
                }
            })
        };
        let readers = ranks.iter().enumerate().map(read).collect();
        Group { ranks, replies: replies.into(), dead, readers }
    }
}

impl Reply for Group {
    fn send(&self, m: Msg) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            for rank in &self.ranks {
                rank.send(m.clone()).await?;
            }
            Ok(())
        })
    }
    fn recv(&self) -> BoxFuture<'_, Result<Option<Msg>>> {
        Box::pin(async move {
            let mut replies = self.replies.lock().await;
            tokio::select! {
                biased;
                m = replies.recv() => m.unwrap_or_else(|| Err(Error::Transient("rank 0's stream ended".into()))),
                () = self.broken() => Err(Error::Transient("a rank of the actor died".into())),
            }
        })
    }
    fn broken(&self) -> BoxFuture<'_, ()> {
        let mut dead = self.dead.subscribe();
        Box::pin(async move { drop(dead.wait_for(|d| *d).await) })
    }
}

impl Drop for Group {
    fn drop(&mut self) {
        self.readers.iter().for_each(JoinHandle::abort);
    }
}

/// Completes once `stream` broke while idle; never without a stream.
pub(crate) async fn broken(stream: Option<Arc<dyn Reply>>) {
    match stream {
        Some(stream) => stream.broken().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
#[path = "tests/ranks.rs"]
mod tests;
