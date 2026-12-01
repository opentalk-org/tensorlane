//! `count=N` ranks (core-model §4). A rows op's group deals input row j to rank `j mod N`
//! (`Ranks`): in one lease, or from rank 0's lease to rank leases on other nodes. An actor's rank r is a lease of its own: the handle sends each call to
//! every rank and rank 0 replies and logs (`Quiet` drops the other ranks' writes). A rank's process opens
//! once (`Once`): its death ends the lease, and the coordinator relets the whole group from the
//! last checkpoint with fresh `PEERS` (`groups::rank_failed`).

use crate::bucket::{self, Host, Out, Reply};
use crate::engine::{Driver, Event, InputSpec, Sink};
use crate::range::Range;
use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::{RecordBatch, UInt32Array};
use fg_model::formats::Loc;
use fg_model::ids::{FileId, GenId, TableId};
use fg_model::lease::Follower;
use fg_model::wire::{Call, Init, Msg, Return};
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use lance::deps::datafusion::arrow::compute::take_record_batch;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinHandle;

/// The ranks of a rows op's `count=N` group this lease deals to: input row j in table order goes to
/// rank `j mod N`. Each rank here runs its chain (call key `bucket_key(group key, r)`) on a process
/// of its own with its rank's environment; a rank on another node (`Region.deal`) gets its rows
/// over the dealer's `edge/` to its lease. The ranks run together: a collective waits for all of
/// them, so the end reaches every rank before any is waited for.
pub(crate) struct Ranks {
    pub(crate) here: Vec<(u32, Range)>,
    /// By rank elsewhere: its edge per input table.
    pub(crate) there: Vec<(u32, BTreeMap<TableId, mpsc::Sender<Msg>>)>,
    pub(crate) n: u32,
    /// Input rows seen: the next row's j.
    pub(crate) next: u64,
    pub(crate) wake: Arc<Notify>,
}

impl Ranks {
    pub(crate) fn new(mut here: Vec<(u32, Range)>, lease: &crate::engine::Lease, n: u32) -> Ranks {
        let wake = Arc::new(Notify::new());
        here.iter_mut().for_each(|r| r.1.wake = Some(wake.clone()));
        let tables: Vec<TableId> = here[0].1.spec.streams.iter().map(|s| s.id).collect();
        let edges =
            |f: &Follower| tables.iter().map(|&t| (t, edge((lease.generation, t), f.clone()))).collect();
        let there = lease.region.deal.iter().enumerate().skip(1).map(|(r, f)| (r as u32, edges(f))).collect();
        Ranks { here, there, n, next: 0, wake }
    }
}

/// The dealer's edge to one rank elsewhere (`upload::push`): rows sent, then the close ends it.
fn edge(at: (GenId, TableId), f: Follower) -> mpsc::Sender<Msg> {
    let ((tx, rows), (set, sets), (out, _)) = (mpsc::channel(64), mpsc::channel(1), mpsc::channel(1));
    drop(set.try_send(vec![f]));
    tokio::spawn(crate::upload::push(at, Arc::new(crate::upload::dial), rows, sets, out));
    tx
}

impl Driver for Ranks {
    fn inputs(&self) -> Vec<InputSpec> {
        Driver::inputs(&self.here[0].1)
    }
    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let Msg::Rows { batch, file } = &ev.msg else {
                for r in &mut self.here {
                    Driver::event(&mut r.1, ev.clone(), sink).await?;
                }
                return Ok(());
            };
            let (j, n) = (self.next, self.n as u64);
            self.next += batch.num_rows() as u64;
            let mine = |r: u32| {
                let mine = (0..batch.num_rows() as u64).filter(|i| (j + i) % n == r as u64).map(|i| i as u32);
                let batch = take_record_batch(batch, &UInt32Array::from_iter_values(mine))?;
                Ok::<_, Error>(Msg::Rows { batch, file: *file })
            };
            for (r, range) in &mut self.here {
                Driver::event(range, Event { table: ev.table, msg: mine(*r)? }, sink).await?;
            }
            for (r, edges) in &self.there {
                let gone = || Error::Transient(format!("rank {r}'s edge closed"));
                edges.get(&ev.table).ok_or_else(gone)?.send(mine(*r)?).await.map_err(|_| gone())?;
            }
            Ok(())
        })
    }
    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            for r in &mut self.here {
                r.1.round(sink).await?;
            }
            Ok(())
        })
    }
    /// Ends every rank's inputs (closing the edges), waits for the calls here, then ends the
    /// output edge.
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.there.clear();
            for r in &mut self.here {
                r.1.close(sink).await?;
            }
            loop {
                let mut running = false;
                for r in &mut self.here {
                    r.1.replies(sink, None).await?;
                    running |= r.1.running();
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
        self.here.iter().all(|r| r.1.status != fg_model::record::ChainStatus::Open)
    }
    fn takes(&self) -> bool {
        self.here.iter().all(|r| r.1.takes())
    }
    /// Each rank's replies wake the engine, and `finish` while it waits for them.
    fn wake_on(&mut self, wake: Arc<Notify>) -> bool {
        self.here.iter_mut().for_each(|r| r.1.wake = Some(wake.clone()));
        self.wake = wake;
        true
    }
}

/// A rank elsewhere than its dealer: its stream inputs come only over the dealer's `edge/`.
pub(crate) fn dealt(lease: &crate::engine::Lease) -> bool {
    lease.region.rank.is_some_and(|r| r.0 > 0) && !lease.region.deal.is_empty()
}

/// Rank r > 0 of a spread group: its lease reading `tables` live from its dealer, rank 0.
pub(crate) fn follow_dealer(
    lease: &crate::engine::Lease,
    tables: &[TableId],
) -> Option<crate::engine::Lease> {
    let dealer = lease.region.deal.first().filter(|_| dealt(lease))?;
    let producers = vec![(dealer.generation, dealer.addr.clone())];
    let input = |&table| fg_model::lease::LiveInput { table, ordered: false, producers: producers.clone() };
    Some(crate::engine::Lease { inputs: tables.iter().map(input).collect(), ..lease.clone() })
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
            false => {
                Box::pin(async move { Ok(Box::new(Group::new(self.0.actor(init).await?)) as Box<dyn Reply>) })
            }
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
    fn blob(&mut self, _: Vec<u8>) -> BoxFuture<'_, Result<(String, [u8; 16])>> {
        Box::pin(std::future::ready(Ok((String::new(), [0; 16]))))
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

/// A rank's actor stream, read by a task so its end, break or process exit is seen while idle
/// (`Reply::broken`).
struct Group {
    rank: Arc<dyn Reply>,
    replies: tokio::sync::Mutex<mpsc::Receiver<Result<Option<Msg>>>>,
    dead: Arc<watch::Sender<bool>>,
    reader: JoinHandle<()>,
}

impl Group {
    fn new(opened: Box<dyn Reply>) -> Group {
        let (rank, (tx, replies)) = (Arc::<dyn Reply>::from(opened), mpsc::channel(crate::actor::CALLS));
        let (read, dead) = (rank.clone(), Arc::new(watch::Sender::new(false)));
        let gone = dead.clone();
        let reader = tokio::spawn(async move {
            loop {
                let m = tokio::select! {
                    m = read.recv() => m,
                    () = read.exited() => Err(Error::Transient("a rank's process exited".into())),
                };
                let alive = matches!(m, Ok(Some(_)));
                drop(tx.send(m).await);
                if !alive {
                    return gone.send_modify(|d| *d = true);
                }
            }
        });
        Group { rank, replies: replies.into(), dead, reader }
    }
}

impl Reply for Group {
    fn send(&self, m: Msg) -> BoxFuture<'_, Result<()>> {
        self.rank.send(m)
    }
    fn recv(&self) -> BoxFuture<'_, Result<Option<Msg>>> {
        Box::pin(async move {
            let mut replies = self.replies.lock().await;
            tokio::select! {
                biased;
                m = replies.recv() => m.unwrap_or_else(|| Err(Error::Transient("the rank's stream ended".into()))),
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
        self.reader.abort();
    }
}

/// Completes once `stream` broke while idle; never without a stream.
pub(crate) async fn broken(stream: Option<Arc<dyn Reply>>) {
    match stream {
        Some(stream) => stream.broken().await,
        None => std::future::pending().await,
    }
}

/// A call's reply as the route sends it: `Return`, or `Error` with type, message and traceback.
pub(crate) fn answer(reply: Result<RecordBatch>) -> Msg {
    match reply {
        Ok(body) => Msg::Return(Return { row: 0, read: vec![], body }),
        Err(e) => {
            let text = e.to_string();
            let parts: Vec<String> = text.splitn(3, '\n').map(str::to_owned).collect();
            let [type_name, message, traceback] = <[String; 3]>::try_from(parts)
                .unwrap_or_else(|_| ["FieldgraphError".into(), text.clone(), String::new()]);
            Msg::Error { type_name, message, traceback }
        }
    }
}

/// The error text of each row of a batch's reply (`type_name`, `message`, `traceback` lines), None
/// where the call returned; None for a reply without those columns.
pub(crate) fn raised(reply: Option<&RecordBatch>) -> Option<Vec<Option<String>>> {
    let reply = reply?;
    let col = |n| reply.column_by_name(n).and_then(|c| c.as_string_opt::<i32>());
    let (t, m, b) = (col("type_name")?, col("message")?, col("traceback")?);
    let row = |i| t.is_valid(i).then(|| format!("{}\n{}\n{}", t.value(i), m.value(i), b.value(i)));
    Some((0..reply.num_rows()).map(row).collect())
}

#[cfg(test)]
#[path = "tests/ranks.rs"]
mod tests;
