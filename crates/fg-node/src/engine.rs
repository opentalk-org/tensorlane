//! The engine (core-model §5): runs a lease's drivers over its feed.
//!
//! One stage loop with no per-shape branches: read → coverage → probe → batch → exec → `Sink` →
//! upload window. The feed delivers each input's events (rows with `_rowaddr`, voids, marks); the
//! engine hands each to the drivers reading that table, ends a round every commit interval (each
//! driver flushes into the `Sink`, which publishes one part), and once the feed ends finishes the
//! drivers and waits for every part to commit. A lease that waits on the coordinator for
//! `lease_deadline` with no answer fails; a failure of the lease never fails the node.

use crate::cell::Cell;
use crate::feed::Queue;
use crate::host::{Host, NodeConfig};
use crate::procs::Procs;
use crate::publish::Publisher;
use crate::upload::{Outbox, Window};
use arrow_array::RecordBatch;
use fg_link::Stream;
use fg_logic::ir::LeaseIr;
use fg_model::formats::CellRun;
use fg_model::ids::{FileId, GenId, Key, TableId};
use fg_model::wire::{ChainRecord, Follower, LinkRecord, Msg, ParentRecord, Region, Round, Stolen};
use fg_model::wire::{ValueRecord, Work};
use fg_model::{Error, Result};
use fg_store::cellrun_io::Ref;
use fg_store::objstore::Store;
use futures::future::BoxFuture;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;
use tokio::sync::mpsc;

pub use fg_model::wire::Lease;

/// Idle workers exit after this long.
const IDLE: Duration = Duration::from_secs(60);
/// Messages queued for the follower push.
const QUEUE: usize = 64;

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
    /// Whether a steal may take the fragments it has not started; a chain reads its inputs whole.
    fn stealable(&self) -> bool {
        true
    }
    /// Whether it has nothing left to do whatever its inputs bring: a chain that returned or failed.
    fn done(&self) -> bool {
        false
    }
}

/// Where drivers put what they produce: files and records go into the next part, rows downstream.
pub(crate) struct Sink {
    pub(crate) store: Store,
    publisher: Publisher,
    out: mpsc::Sender<Msg>,
    tick: tokio::time::Interval,
    /// The first input's fragments of a stealable lease, and the last one a driver started.
    fragments: Option<(TableId, Queue, Option<FileId>)>,
    /// Set while an event holds a fragment's first batch: a driver that computes it later takes
    /// it and calls `started` once computed; else the fragment counts as started on delivery.
    pub(crate) starting: Option<Queue>,
}

impl Sink {
    pub(crate) fn new(
        store: Store,
        publisher: Publisher,
        out: mpsc::Sender<Msg>,
        interval: Duration,
    ) -> Sink {
        let tick = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        Sink { store, publisher, out, tick, fragments: None, starting: None }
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

    /// The fragment queue, when `ev` holds the first batch of a fragment of the first input: once
    /// the drivers took it, the feed may open the next fragment.
    fn started(&mut self, ev: &Event) -> Option<Queue> {
        let (first, queue, last) = self.fragments.as_mut()?;
        let Msg::Rows { file, .. } = &ev.msg else { return None };
        (ev.table == *first && *last != Some(*file)).then(|| {
            *last = Some(*file);
            queue.clone()
        })
    }

    /// Waits until every part sent is committed.
    pub(crate) async fn settled(&mut self) -> Result<()> {
        self.publisher.settled().await
    }

    /// A checkpoint: its blob hash (64 hex) and pack, see `Publisher::checkpoint`.
    pub(crate) async fn checkpoint(&mut self, bytes: Vec<u8>) -> Result<(String, FileId)> {
        let hash = fg_store::blobs::hash(&bytes);
        let pack = self.publisher.checkpoint(&self.store, &hash, bytes).await?;
        Ok((hash, pack))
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
    /// carries the lease's `Notice`, `Followers` and `Steal`, and steals answer `Stolen` on `replies`.
    /// Returns `Ended.last` once every part
    /// is committed. Worker failures become failure records; an error here fails the lease, never
    /// the node.
    pub(crate) async fn run_replying(
        &self,
        lease: Lease,
        input: mpsc::Receiver<Msg>,
        (control, replies): (mpsc::Receiver<Msg>, Option<mpsc::Sender<Msg>>),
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
        p.index = lease.options.index.clone();
        let ms = |a: &AtomicU64| Duration::from_millis(a.load(Relaxed));
        if let Some((mut actor, asks)) = crate::calls::actor(self, &lease, &ir, &p.packed).await? {
            let mut sink = Sink::new(self.store.clone(), p, out, ms(&self.interval));
            actor.serve(asks, &mut sink).await?;
            sink.publish(Round::Now).await?;
            sink.publisher.settled().await?;
            return Ok(vec![(lease.table, sink.publisher.seq())]);
        }
        let dir = self.host.tmp.call()?;
        let drivers = build(self, &lease, &ir, (dir.path(), &p.packed)).await?;
        let gated = replies.is_some() && drivers.iter().all(|d| d.stealable());
        let (feed, (first, queue)) = crate::feed::feed(self.store.clone(), &lease, &drivers, (input, gated))?;
        let ((rows, pushed), (followers, set)) = (mpsc::channel(QUEUE), mpsc::channel(QUEUE));
        let at = (lease.generation, lease.table);
        let push = tokio::spawn(crate::upload::push(at, Arc::new(crate::upload::dial), pushed, set, out));
        drop(followers.try_send(lease.followers.clone()));
        let mut sink = Sink::new(self.store.clone(), p, rows, ms(&self.interval));
        sink.fragments = gated.then(|| (first, queue.clone(), None));
        let control = tokio::spawn(answer(control, at, queue, replies, followers));
        let done = drive(drivers, feed, sink, (&outbox, ms(&self.deadline))).await;
        control.abort();
        drop(push.await);
        self.procs.reap().await;
        Ok(vec![(lease.table, done?)])
    }
}

/// The drivers of a lease: the 1→N driver, the chain drivers, a view's or writer's, and the Cell
/// driver for its 1→1 ops.
pub(crate) async fn build(
    node: &Node,
    lease: &Lease,
    ir: &LeaseIr,
    (dir, packed): (&Path, &crate::publish::Packed),
) -> Result<Vec<Box<dyn Driver>>> {
    let mut drivers: Vec<Box<dyn Driver>> = vec![];
    if let Some(spec) = crate::feed::expansion(lease, ir)? {
        let slots = crate::drivers::slots(node, &lease.env, &spec.op, 1).await?;
        let v = lease.lance.iter().find(|l| l.0 == lease.table).map(|l| (lease.table, l.1));
        drivers.push(Box::new(crate::expand::Expand::new(spec, slots, v)));
    }
    drivers.extend(crate::calls::chains(node, lease, ir, packed).await?);
    drivers.extend(crate::drivers::view(node, lease, ir, dir).await?);
    drivers.extend(crate::drivers::writer(lease, ir)?);
    let mut columns = vec![];
    for stage in crate::feed::stages(lease, ir)? {
        let slots = crate::drivers::slots(node, &lease.env, &stage.op, stage.slots).await?;
        let ids = lease.options.slice.iter().filter(|s| s.0 == stage.op.op_key).flat_map(|s| s.1.clone());
        let ids: Vec<String> = ids.collect();
        columns.push(crate::cell::Column::new(stage, node.store.clone(), slots).sliced(&ids));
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
    let reads: Vec<Vec<TableId>> =
        drivers.iter().map(|d| d.inputs().into_iter().map(|i| i.table).collect()).collect();
    while !drivers.iter().all(|d| d.done()) {
        tokio::select! {
            ev = feed.recv() => match ev {
                Some(ev) => {
                    let ev = ev?;
                    sink.starting = sink.started(&ev);
                    let to = (0..drivers.len()).filter(|i| reads[*i].contains(&ev.table));
                    for i in to.collect::<Vec<_>>() {
                        drivers[i].event(ev.clone(), sink).await?;
                    }
                    if let Some(q) = sink.starting.take() {
                        q.started();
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
        }
    }
    for d in drivers.iter_mut() {
        d.finish(sink).await?;
    }
    sink.publish(Round::Now).await?;
    sink.publisher.settled().await?;
    Ok(sink.publisher.seq())
}

#[cfg(test)]
#[path = "tests/engine.rs"]
pub(crate) mod tests;

/// Answers the lease's control messages while its drivers work: a new follower set goes to the
/// push, a steal of gen `generation` gives up the fragments not opened yet and answers `Stolen` on
/// `replies`. `Notice`s name committed parts, not files, so they prune no dep (deps are only extra).
pub(crate) async fn answer(
    mut control: mpsc::Receiver<Msg>,
    (generation, table): (GenId, TableId),
    queue: Queue,
    replies: Option<mpsc::Sender<Msg>>,
    followers: mpsc::Sender<Vec<Follower>>,
) {
    while let Some(msg) = control.recv().await {
        match (msg, &replies) {
            (Msg::Followers(f), _) if f.table == table => drop(followers.try_send(f.followers)),
            (Msg::Steal(s), Some(replies)) if s.generation == generation => {
                let gave = queue.steal(&s.take.fragments.unwrap_or_default());
                let gave = Region { fragments: Some(gave), ..Region::default() };
                drop(replies.send(Msg::Stolen(Stolen { generation, gave, read_to: vec![] })).await);
            }
            _ => {}
        }
    }
}
