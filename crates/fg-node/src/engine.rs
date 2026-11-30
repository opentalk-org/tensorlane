//! The engine (core-model §5): runs a lease's drivers over its feed.
//!
//! One stage loop with no per-shape branches: read → coverage → probe → batch → exec → `Sink` →
//! upload window. The feed delivers each input's events (rows with `_rowaddr`, voids, marks); the
//! engine hands each to the drivers reading that table, ends a round every commit interval (each
//! driver flushes into the `Sink`, which publishes one part), and once the feed ends finishes the
//! drivers and waits for every part to commit. A lease that waits on the coordinator for
//! `lease_deadline` with no answer fails; a failure of the lease never fails the node.

use crate::cell::Cell;
use crate::host::{Host, NodeConfig};
use crate::procs::Procs;
use crate::publish::Publisher;
use crate::upload::{Outbox, Window};
use arrow_array::RecordBatch;
use fg_link::Stream;
use fg_logic::ir::LeaseIr;
use fg_model::formats::CellRun;
use fg_model::ids::{FileId, Key, TableId};
use fg_model::wire::{ChainRecord, LinkRecord, Msg, ParentRecord, Round, ValueRecord, Work};
use fg_model::{Error, Result};
use fg_store::cellrun_io::Ref;
use fg_store::objstore::Store;
use futures::future::BoxFuture;
use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::JoinHandle;

pub use fg_model::wire::Lease;

/// Idle workers exit after this long.
const IDLE: Duration = Duration::from_secs(60);

/// A table a driver reads: in `_pos` order or in arrival order, and the columns it needs.
#[derive(Clone, Debug)]
pub(crate) struct InputSpec {
    pub(crate) table: TableId,
    pub(crate) ordered: bool,
    pub(crate) columns: Vec<String>,
}

/// One edge event of input `table`: `Msg::Rows`, `Msg::Void` or `Msg::Mark`.
#[derive(Clone, Debug)]
pub(crate) struct Event {
    pub(crate) table: TableId,
    pub(crate) msg: Msg,
}

/// Every driver: the Cell driver, the Range driver and views.
pub(crate) trait Driver: Send {
    /// Tables read, ordered flag, columns.
    fn inputs(&self) -> Vec<InputSpec>;
    /// One input event.
    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>>;
    /// The commit interval ended: flush what the round may publish.
    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>>;
    /// Every input ended: finish and flush everything.
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>>;
}

/// Where drivers put what they produce: files and records go into the next part, rows downstream.
pub(crate) struct Sink {
    pub(crate) store: Store,
    publisher: Publisher,
    out: mpsc::Sender<Msg>,
    tick: tokio::time::Interval,
    /// The lease's control messages: `Notice`, `Followers`, `Steal`.
    control: Option<mpsc::Receiver<Msg>>,
}

impl Sink {
    pub(crate) fn new(
        store: Store,
        publisher: Publisher,
        out: mpsc::Sender<Msg>,
        interval: Duration,
    ) -> Sink {
        let tick = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        Sink { store, publisher, out, tick, control: None }
    }

    /// Writes `batch` (`_id`, `_pos`, …) as a fragment of the next part.
    pub(crate) async fn rows(&mut self, batch: &RecordBatch) -> Result<FileId> {
        self.publisher.rows(&self.store, batch).await
    }

    /// A cell run of recipe `recipe`; its entries in `refs` are hits, stored as references.
    pub(crate) async fn cells(&mut self, run: CellRun, refs: &[(usize, Ref)], recipe: Key) -> Result<()> {
        self.publisher.write(&self.store, run, refs, recipe).await
    }

    pub(crate) fn void(&mut self, fragment: FileId, offsets: Vec<u32>) {
        self.publisher.void(fragment, offsets)
    }

    /// A control message of the lease. `Notice`s name committed parts, not files, so deps stay
    /// until a notice can show them (they are only ever extra). Followers and steals are not
    /// handled yet: rows reach followers through `out`, and the lease keeps its whole region.
    fn control(&mut self, _msg: Msg) {}

    #[expect(dead_code, reason = "the Range driver's blob sink calls it (N-chain R2)")]
    /// A checkpoint of blob `hash` (64 hex): see `Publisher::checkpoint`.
    pub(crate) async fn checkpoint(&mut self, hash: &str, bytes: Vec<u8>) -> Result<FileId> {
        self.publisher.checkpoint(&self.store, hash, bytes).await
    }

    pub(crate) fn link(&mut self, r: LinkRecord) {
        self.publisher.link(r)
    }

    pub(crate) fn chain(&mut self, r: ChainRecord) {
        self.publisher.chain(r)
    }

    pub(crate) fn parent(&mut self, r: ParentRecord) {
        self.publisher.parent(r)
    }

    pub(crate) fn value(&mut self, r: ValueRecord) {
        self.publisher.value(r)
    }

    /// Failure records: `_id`, `column`, `error_type`, `message`, `traceback`.
    pub(crate) fn error(&mut self, batch: RecordBatch) {
        self.publisher.fail(batch)
    }

    /// Rows of `files` were read live: the next part depends on them.
    pub(crate) fn read(&mut self, files: &[FileId]) {
        self.publisher.read(files)
    }

    /// Sends `msg` to the lease's followers; a follower gone is not an error.
    pub(crate) async fn downstream(&mut self, msg: Msg) {
        drop(self.out.send(msg).await)
    }

    /// The downstream edge, for work that emits in order on its own.
    pub(crate) fn edge(&self) -> mpsc::Sender<Msg> {
        self.out.clone()
    }

    /// Resolves at the end of the next commit interval.
    pub(crate) async fn due(&mut self) {
        self.tick.tick().await;
    }

    /// Publishes the next part: always for `Now`, when it holds anything for `Interval`.
    pub(crate) async fn publish(&mut self, round: Round) -> Result<()> {
        if round == Round::Now || !self.publisher.is_idle() {
            self.publisher.publish(round).await?;
        }
        Ok(())
    }
}

/// The node role: its store, process table and upload window.
pub struct Node {
    pub(crate) store: Store,
    pub(crate) procs: Arc<Procs>,
    pub(crate) host: Arc<Host>,
    pub(crate) window: Window,
    /// The commit interval and the lease deadline, in ms.
    interval: AtomicU64,
    deadline: AtomicU64,
}

impl Node {
    /// A node with the commit interval and lease deadline of `config.runtime`.
    pub fn new(config: NodeConfig) -> Result<Node> {
        let host = Arc::new(Host::new(&config)?);
        let env = &config.runtime;
        let window = Window::new(fg_store::objstore::window(0));
        let procs = Arc::new(Procs::new(config.launchers, IDLE)?);
        let ms = |d: Duration| AtomicU64::new(d.as_millis() as u64);
        let (interval, deadline) = (ms(env.commit_interval), ms(env.lease_deadline));
        Ok(Node { store: config.store, procs, host, window, interval, deadline })
    }

    /// One part per `d`: the coordinator's commit interval.
    pub fn set_interval(&self, d: Duration) {
        self.interval.store(d.as_millis().max(1) as u64, Relaxed);
    }

    /// A lease waiting on the coordinator for `d` with no answer fails.
    pub fn set_deadline(&self, d: Duration) {
        self.deadline.store(d.as_millis() as u64, Relaxed);
    }

    /// Runs `lease` over the committed rows of its input at the lease version, then the live edge
    /// events of `input`, publishing on `publish` and sending computed rows to `out`; `control`
    /// carries the lease's `Notice`, `Followers` and `Steal`. Returns `Ended.last` once every part
    /// is committed. Worker failures become failure records; an error here fails the lease, never
    /// the node.
    pub(crate) async fn run_lease(
        &self,
        lease: Lease,
        input: mpsc::Receiver<Msg>,
        control: mpsc::Receiver<Msg>,
        publish: Stream,
        out: mpsc::Sender<Msg>,
    ) -> Result<Vec<(TableId, u64)>> {
        let Work::Graph(bytes) = &lease.work else {
            return Err(Error::Invalid("system ops run from MVP 5 on".into()));
        };
        let ir = LeaseIr::decode(bytes)?;
        let outbox = Outbox::new(self.window.clone(), lease.ids.clone());
        let mut p = Publisher::new(lease.generation, lease.table, publish, outbox.clone());
        p.notice(&lease.state.files.iter().map(|f| f.id).collect::<Vec<_>>());
        p.probed(lease.heads.iter().find(|h| h.1 == lease.table).and_then(|h| h.2).unwrap_or(0));
        let drivers = build(self, &lease, &ir).await?;
        let feed = crate::feed::feed(self.store.clone(), &lease, &drivers, input)?;
        let ms = |a: &AtomicU64| Duration::from_millis(a.load(Relaxed));
        let mut sink = Sink::new(self.store.clone(), p, out, ms(&self.interval));
        sink.control = Some(control);
        let done = drive(drivers, feed, sink, (&outbox, ms(&self.deadline))).await;
        self.procs.reap().await;
        Ok(vec![(lease.table, done?)])
    }
}

/// Calls on an op's worker slots, for the chain drivers.
pub(crate) struct Calls(pub(crate) crate::procs::Slots<'static>);

impl crate::bucket::Host for Calls {
    fn call(&self, call: fg_model::wire::Call) -> BoxFuture<'_, Result<Box<dyn crate::bucket::Reply>>> {
        Box::pin(async move { Ok(Box::new(self.0.call(call).await?) as Box<dyn crate::bucket::Reply>) })
    }
    fn blob<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Vec<u8>>> {
        Box::pin(async { Err(Error::Invalid("checkpoint reads need the lease's blob runs".into())) })
    }
}

/// The drivers of a lease: the 1→N driver, the chain drivers, and the Cell driver for its 1→1 ops.
pub(crate) async fn build(node: &Node, lease: &Lease, ir: &LeaseIr) -> Result<Vec<Box<dyn Driver>>> {
    let mut drivers: Vec<Box<dyn Driver>> = vec![];
    if let Some(spec) = crate::feed::expansion(lease, ir)? {
        let slots = node.worker_slots(&lease.env, &spec.op, 1).await?;
        let v = lease.lance.iter().find(|l| l.0 == lease.table).map(|l| (lease.table, l.1));
        drivers.push(Box::new(crate::expand::Expand::new(spec, slots, v)));
    }
    drivers.extend(crate::feed::chains(node, lease, ir).await?);
    let mut columns = vec![];
    for stage in crate::feed::stages(lease, ir)? {
        let slots = node.worker_slots(&lease.env, &stage.op, stage.slots).await?;
        columns.push(crate::cell::Column::new(stage, node.store.clone(), slots));
    }
    if !columns.is_empty() {
        drivers.push(Box::new(Cell::new(lease.table, columns, Some(node.procs.clone()))));
    }
    match drivers.is_empty() {
        true => Err(Error::Invalid("the lease runs no op this node drives".into())),
        false => Ok(drivers),
    }
}

/// The stage loop of one lease; returns the last part's seq once the feed closed and every part
/// is committed. It fails once a wait on the coordinator goes `stall.1` without an answer.
pub(crate) async fn drive(
    mut drivers: Vec<Box<dyn Driver>>,
    feed: mpsc::Receiver<Result<Event>>,
    mut sink: Sink,
    stall: (&Outbox, Duration),
) -> Result<u64> {
    let deadline = stall.1;
    tokio::select! {
        done = stages(&mut drivers, feed, &mut sink) => done,
        _ = stall.0.stalled(deadline) => {
            Err(Error::Failed(format!("the coordinator sent no ack for {deadline:?}: the lease fails")))
        }
    }
}

async fn stages(
    drivers: &mut [Box<dyn Driver>],
    mut feed: mpsc::Receiver<Result<Event>>,
    sink: &mut Sink,
) -> Result<u64> {
    let mut control = sink.control.take().unwrap_or_else(|| mpsc::channel(1).1);
    let reads: Vec<Vec<TableId>> =
        drivers.iter().map(|d| d.inputs().into_iter().map(|i| i.table).collect()).collect();
    loop {
        tokio::select! {
            ev = feed.recv() => match ev {
                Some(ev) => {
                    let ev = ev?;
                    let to = (0..drivers.len()).filter(|i| reads[*i].contains(&ev.table));
                    for i in to.collect::<Vec<_>>() {
                        drivers[i].event(ev.clone(), sink).await?;
                    }
                }
                None => break,
            },
            _ = sink.due() => {
                for d in drivers.iter_mut() {
                    d.round(sink).await?;
                }
                sink.publish(Round::Interval).await?;
            }
            Some(msg) = control.recv() => sink.control(msg),
        }
    }
    for d in drivers.iter_mut() {
        d.finish(sink).await?;
    }
    sink.publish(Round::Now).await?;
    sink.publisher.settled().await?;
    Ok(sink.publisher.seq())
}

/// Work released in arrival order: tasks run concurrently, at most `n` at once, and each one's
/// release step runs after the one before it released.
pub(crate) struct Ordered {
    permits: Arc<Semaphore>,
    tail: Option<oneshot::Receiver<()>>,
    tasks: VecDeque<JoinHandle<Result<()>>>,
}

impl Ordered {
    pub(crate) fn new(n: usize) -> Ordered {
        Ordered { permits: Arc::new(Semaphore::new(n)), tail: None, tasks: VecDeque::new() }
    }

    /// Room for one more task.
    pub(crate) fn permit(&self) -> impl Future<Output = OwnedSemaphorePermit> + Send + 'static {
        let permits = self.permits.clone();
        async move { permits.acquire_owned().await.expect("the permits never close") }
    }

    /// Runs `work`, then `release` on its output once every earlier task released.
    pub(crate) fn spawn<T: Send + 'static>(
        &mut self,
        permit: OwnedSemaphorePermit,
        work: impl Future<Output = Result<T>> + Send + 'static,
        release: impl FnOnce(T) -> BoxFuture<'static, Result<()>> + Send + 'static,
    ) {
        let (done, next) = oneshot::channel();
        let before = self.tail.replace(next);
        self.tasks.push_back(tokio::spawn(async move {
            let out = work.await;
            if let Some(before) = before {
                drop(before.await);
            }
            let released = match out {
                Ok(t) => release(t).await,
                Err(e) => Err(e),
            };
            drop((done.send(()), permit));
            released
        }));
    }

    /// Takes the released tasks from the front, or waits for all of them when `all`; the first
    /// error fails the lease.
    pub(crate) async fn reap(&mut self, all: bool) -> Result<()> {
        while self.tasks.front().is_some_and(|t| all || t.is_finished()) {
            let task = self.tasks.pop_front().expect("a front task");
            task.await.map_err(|e| Error::Failed(format!("a stage task failed: {e}")))??;
        }
        Ok(())
    }
}

impl Drop for Ordered {
    fn drop(&mut self) {
        self.tasks.iter().for_each(JoinHandle::abort);
    }
}

#[cfg(test)]
#[path = "tests/engine.rs"]
pub(crate) mod tests;
