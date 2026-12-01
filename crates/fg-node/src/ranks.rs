//! `count=N` ranks (core-model §4). A rows op's rank r is a lease of its own whose chain reads
//! input rows j ≡ r mod N (`Rank`). A multi-rank actor runs in its one lease with a process per
//! rank (`Ranks`): each call goes to every rank and rank 0 replies; the first rank to die breaks
//! the group, and the actor restarts every rank from its last checkpoint.

use crate::bucket::{Host, Reply};
use crate::engine::{Driver, Event, InputSpec, Sink};
use crate::range::Range;
use arrow_array::UInt32Array;
use fg_model::ids::TableId;
use fg_model::wire::{Call, Init, Msg};
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use lance::deps::datafusion::arrow::compute::take_record_batch;
use std::sync::Arc;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

/// Rank `r` of a `count=N` group, the lease's region: input row j in table order goes to rank
/// `j mod N`, so this rank's chain reads rows `j ≡ r`. The ranks' group links are not closed here:
/// each rank runs in a lease of its own.
pub(crate) struct Rank {
    pub(crate) range: Range,
    pub(crate) r: u32,
    pub(crate) n: u32,
    /// Input rows seen: the next row's j.
    pub(crate) next: u64,
}

impl Driver for Rank {
    fn inputs(&self) -> Vec<InputSpec> {
        Driver::inputs(&self.range)
    }
    fn event<'a>(&'a mut self, mut ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        if let Msg::Rows { batch, .. } = &mut ev.msg {
            let (j, n, r) = (self.next, self.n as u64, self.r as u64);
            let mine: Vec<u32> =
                (0..batch.num_rows() as u64).filter(|i| (j + i) % n == r).map(|i| i as u32).collect();
            self.next += batch.num_rows() as u64;
            match take_record_batch(batch, &UInt32Array::from(mine)) {
                Ok(b) => *batch = b,
                Err(e) => return Box::pin(std::future::ready(Err(e.into()))),
            }
        }
        Driver::event(&mut self.range, ev, sink)
    }
    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Driver::round(&mut self.range, sink)
    }
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Driver::finish(&mut self.range, sink)
    }
}

/// The hosts of an actor's ranks, a process each; rank 0's serves all but `actor`.
pub(crate) struct Ranks(pub(crate) Vec<Arc<dyn Host>>);

impl Host for Ranks {
    fn call(&self, call: Call) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        self.0[0].call(call)
    }
    fn blob<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, Result<Vec<u8>>> {
        self.0[0].blob(hash)
    }
    fn rescan(&self, table: TableId) -> BoxStream<'static, Result<Msg>> {
        self.0[0].rescan(table)
    }
    /// Opens the actor on every rank.
    fn actor(&self, init: Init) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        Box::pin(async move {
            let opened = futures::future::try_join_all(self.0.iter().map(|h| h.actor(init.clone()))).await?;
            Ok(Box::new(Group::new(opened)) as Box<dyn Reply>)
        })
    }
}

/// An actor's streams on its ranks: a send goes to all, rank 0's messages are the replies and
/// the others' are drained; the first stream to end or break marks the group dead.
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
                    let m = rank.recv().await;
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
