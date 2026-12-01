//! The engine (core-model §5): runs a lease's drivers over its feed.
//!
//! One stage loop with no per-shape branches: read → coverage → probe → batch → exec → `Sink` →
//! upload window. The feed delivers each input's events (rows with `_rowaddr`, voids, marks); the
//! engine hands each to the drivers reading that table, ends a round every commit interval (each
//! driver flushes into the `Sink`, which publishes one part), and once the feed ends finishes the
//! drivers and waits for every part to commit. A lease that waits on the coordinator for
//! `lease_deadline` with no answer fails; a failure of the lease never fails the node.

use crate::feed::Queue;
use crate::host::{Host, NodeConfig};
use crate::procs::Procs;
use crate::publish::Publisher;
use crate::upload::{Outbox, Window};
use fg_logic::ir::LeaseIr;
use fg_model::ids::{GenId, JobId, TableId};
use fg_model::wire::{Carried, Follower, Msg, Notice, Region, Round, Stolen, SystemOp, Work};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use futures::future::BoxFuture;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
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
    /// Fragments of `table` it needs no row of; the feed skips a fragment every reader skips.
    fn skips(&self, _table: TableId) -> BTreeSet<fg_model::ids::FileId> {
        BTreeSet::new()
    }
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
    /// Whether it reads a followed input's edits as weighted rows (−1 old, +1 new), as views do,
    /// rather than voids and new rows.
    fn weighted(&self) -> bool {
        false
    }
    /// The table it writes, when a lease writes several (a loop component's member); `None`: the
    /// lease's table.
    fn writes(&self) -> Option<TableId> {
        None
    }
    /// Whether it writes rows: a value's call writes none, so no reader of the table waits for it.
    fn emits(&self) -> bool {
        true
    }
    /// Whether it has no work in flight: the engine finishes it only then (a 1→N op's parents).
    fn idle(&self) -> bool {
        true
    }
    /// Takes the lease's wake, notified on work outside events; whether `round` runs on a wake.
    fn wake_on(&mut self, _: Arc<tokio::sync::Notify>) -> bool {
        false
    }
    /// Whether its rows keep their input positions and it passes marks on in order (`Advanced`).
    fn advances(&self) -> bool {
        false
    }
    /// Whether its live inputs' merged `Advanced` marks reach it: those that keep positions, and
    /// a stream call (it rewinds an edit once every writer passed it).
    fn takes_marks(&self) -> bool {
        self.advances()
    }
}

/// The node role: its store, process table and upload window.
pub struct Node {
    pub(crate) store: Store,
    pub(crate) procs: Arc<Procs>,
    pub(crate) host: Arc<Host>,
    pub(crate) window: Window,
    /// Blobs its workers put, until a cell run naming them is published.
    pub(crate) puts: crate::serve::Puts,
    /// The commit interval and the lease deadline.
    interval: Duration,
    deadline: Duration,
}

impl Node {
    /// A node with the commit interval and lease deadline of `config.runtime`.
    pub fn new(config: NodeConfig) -> Result<Node> {
        let host = Arc::new(Host::new(&config)?);
        let env = &config.runtime;
        let window = Window::new(fg_store::objstore::window(0));
        {
            let w = window.clone();
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                    let rss = std::fs::read_to_string("/proc/self/statm")
                        .ok()
                        .and_then(|s| s.split_whitespace().nth(1)?.parse::<u64>().ok())
                        .unwrap_or(0)
                        * 4096;
                    let line = format!(
                        "MEM pid {} rss {} window {:.3} inbox {}\n",
                        std::process::id(),
                        rss >> 20,
                        w.depth(),
                        crate::feed::inbox::PROBE_INBOX.load(std::sync::atomic::Ordering::Relaxed) >> 20
                    );
                    use std::io::Write;
                    if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open("/tmp/claude-1000/-home-coder-projects-fieldgraph/81420244-5e07-4975-bff5-dc61ed0afb55/scratchpad/nchain-keep/probe.log") { let _ = f.write_all(line.as_bytes()); }
                }
            });
        } // PROBE
        let cap = crate::budget::size(crate::budget::Profile::Io, &host.limits, u64::MAX)?.processes;
        let procs = Arc::new(Procs::new(config.launchers, IDLE)?.capped(cap as usize));
        crate::budget::tend_every(&procs, cap as usize);
        let (interval, deadline) = (env.commit_interval, env.lease_deadline);
        let puts = Default::default();
        Ok(Node { store: config.store, procs, host, window, puts, interval, deadline })
    }

    /// A system lease (core-model §4 "system ops"): a compaction rewrites `fragments` of its
    /// table at V, with index runs for the table's `index=`, and publishes the new files in one part;
    /// the coordinator retires the old ones.
    async fn system(
        &self,
        lease: &Lease,
        op: &SystemOp,
        stream: fg_link::Stream,
    ) -> Result<Vec<(TableId, u64)>> {
        let SystemOp::Compact { fragments } = op else {
            return Err(Error::Invalid(format!("nodes run compactions, not {op:?}")));
        };
        let t = lease.table;
        let v = lease.lance.iter().find(|l| l.0 == t).map(|l| l.1);
        let v =
            v.ok_or_else(|| Error::Invalid("a compaction lease names its table's Lance version".into()))?;
        let mine = |f: &&fg_model::record::File| f.table_id == t && fragments.contains(&f.fragment);
        let files: Vec<_> = lease.state.files.iter().filter(mine).cloned().collect();
        let done =
            fg_store::compact::compact(&self.store, t, v, &files, lease.ids.clone(), &lease.options.index);
        let outbox = Outbox::new(self.window.clone(), lease.ids.clone());
        let mut p = Publisher::new(lease.generation, t, stream, outbox);
        done.await?.written.into_iter().try_for_each(|f| p.written(f))?;
        p.next.last = Some(1); // its only part ends the lease
        p.publish(Round::Now).await?;
        p.settled().await?;
        Ok(vec![(t, p.seq())])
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
        input: mpsc::Receiver<crate::feed::inbox::Tagged>,
        (control, replies): (mpsc::Receiver<Msg>, Option<mpsc::Sender<Msg>>),
        link: &fg_link::Link,
        out: mpsc::Sender<Msg>,
    ) -> Result<Vec<(TableId, u64)>> {
        for (t, location) in &lease.state.stores {
            fg_store::placement::route(&self.store, *t, location).await?;
        }
        self.store.keep_local(lease.table, lease.options.disk_cache);
        let generation = lease.generation;
        let publish = async |t: TableId| link.open(&format!("publish/{}/{}", generation.0, t.0)).await;
        let bytes = match &lease.work {
            Work::Graph(bytes) => bytes,
            Work::System(op) => return self.system(&lease, op, publish(lease.table).await?).await,
        };
        let mut ir = LeaseIr::decode(bytes)?;
        crate::calls::open_secrets(&mut ir.graph, &lease.state.secrets)?;
        crate::records::open_values(&self.store, &mut ir.graph).await?;
        let outbox = Outbox::new(self.window.clone(), lease.ids.clone());
        let mut p =
            Publisher::new(lease.generation, lease.table, publish(lease.table).await?, outbox.clone());
        p.notice(&lease.state.files.iter().map(|f| f.id).collect::<Vec<_>>());
        p.probed(lease.heads.iter().find(|h| h.1 == lease.table).and_then(|h| h.2).unwrap_or(0));
        p.probe = crate::sink::Probe::of(&self.store, &lease, &ir.graph);
        p.index = lease.options.index.clone();
        if let Some(&(t, v)) = lease.lance.iter().find(|l| l.0 == lease.table) {
            let stored = arrow_schema::Schema::from(&self.store.manifest(t, v).await?.schema); // `stored::cast_up`
            p.types = stored.fields().iter().map(|f| (f.name().clone(), f.data_type().clone())).collect();
        }
        p.errors_to = records_to(&lease, fg_store::system::ERRORS);
        if let (Some(hash), Some(Carried::Put(b))) = (&lease.env.bundle, &lease.env.bundle_bytes) {
            *p.bundle.lock().unwrap() = Some((self.store.clone(), hash.clone(), b.0.clone()));
        }
        let (mut calls, system) = (vec![], [fg_store::system::CALLS, fg_store::system::LOGS]); // their rows: K9
        for to in system.into_iter().filter_map(|n| records_to(&lease, n)) {
            let mut o = Publisher::new(lease.generation, to.2, publish(to.2).await?, outbox.sibling());
            (o.errors_to, o.bundle) = (Some(to), p.bundle.clone());
            calls.push(o);
        }
        if let Some((mut actor, asks)) = crate::calls::actor(self, &lease, &ir, &p.packed).await? {
            let mut sink = Sink::new(self.store.clone(), p, out, self.interval);
            sink.puts = self.puts.clone();
            sink.tables(calls.into_iter().map(|c| (c, mpsc::channel(1).0)).collect(), BTreeSet::new());
            if lease.region.rank.is_some() {
                actor.stream = Some(actor.open().await?.into()); // a group's ranks start together
            }
            match lease.region.rank {
                Some((r, _)) if r > 0 => actor.serve(asks, &mut crate::ranks::Quiet(&mut sink)).await?,
                _ => actor.serve(asks, &mut sink).await?,
            }
            return sink.settle_all().await;
        }
        let dir = self.host.tmp.call()?;
        let drivers = crate::calls::build(self, &lease, &ir, (dir.path(), &p.packed)).await?;
        let gated = replies.is_some() && drivers.iter().all(|d| d.stealable());
        let (notices, watched) = mpsc::channel(QUEUE);
        let watched = lease.options.follow.then_some(watched);
        let (feed, (first, queue)) =
            crate::feed::feed(self.store.clone(), &lease, &drivers, (input, gated, watched), dir.path())?;
        let at = (lease.generation, lease.table);
        // Each table the lease writes pushes its rows to its own followers (O-D5).
        let (mut pushes, mut followers) = (vec![], BTreeMap::new());
        let mut edge = |table: TableId, out: mpsc::Sender<Msg>| {
            let ((rows, pushed), (to, set)) = (mpsc::channel(QUEUE), mpsc::channel(QUEUE));
            let dial = Arc::new(crate::upload::dial);
            pushes.push(tokio::spawn(crate::upload::push((at.0, table), dial, pushed, set, out)));
            followers.insert(table, to);
            rows
        };
        let rows = edge(lease.table, out);
        // A loop component's lease writes its other members' tables too, and routes their rows.
        let writes: BTreeSet<TableId> = drivers.iter().filter_map(|d| d.writes()).collect();
        let mut others = vec![];
        for &t in writes.iter().filter(|t| **t != lease.table) {
            let mut o = Publisher::new(lease.generation, t, publish(t).await?, outbox.sibling());
            (o.packed, o.bundle) = (p.packed.clone(), p.bundle.clone());
            o.probed(lease.heads.iter().find(|h| h.1 == t).and_then(|h| h.2).unwrap_or(0));
            others.push(o);
        }
        others.extend(calls);
        let outs = crate::calls::outs(&drivers, lease.table);
        let reads = drivers.iter().enumerate();
        let reads = reads.flat_map(|(i, d)| d.inputs().into_iter().map(move |r| (i, Some(r.table))));
        let by_other = |(i, t): &(usize, _)| outs.iter().enumerate().any(|(j, o)| j != *i && o == t);
        let internal = reads.filter(by_other).filter_map(|r| r.1).collect();
        let relayed: BTreeSet<TableId> = {
            let extends = |i: usize| outs[i].filter(|o| drivers[i].inputs().iter().any(|r| r.table == *o));
            let made = |t: &TableId| (0..outs.len()).any(|j| outs[j] == Some(*t) && extends(j).is_none());
            (0..drivers.len()).filter_map(extends).filter(made).collect()
        };
        let mut sink = Sink::new(self.store.clone(), p, rows, self.interval);
        sink.puts = self.puts.clone();
        // The fg.calls sibling has no followers, so no push.
        let mut push = |p: &Publisher| match p.errors_to {
            Some(_) => mpsc::channel(1).0,
            None => edge(p.table(), mpsc::channel(1).0),
        };
        let others = others.into_iter().map(|p| (push(&p), p));
        (sink.tables(others.map(|(e, p)| (p, e)).collect(), internal), sink.internal.1 = relayed);
        drop(followers[&lease.table].try_send(lease.followers.clone()));
        sink.fragments = gated.then(|| (first, queue.clone(), None));
        sink.supersede(&lease.state.stale);
        let control = tokio::spawn(answer(control, at.0, queue, replies, (followers, notices)));
        let done = drive(drivers, feed, sink, (&outbox, self.deadline)).await;
        control.abort();
        for push in pushes {
            drop(push.await);
        }
        self.procs.reap().await;
        done
    }
}

/// The stage loop of one lease; returns the last part's seq once the feed closed and every part
/// is committed. It fails once a wait on the coordinator goes `stall.1` without an answer.
pub(crate) async fn drive(
    mut drivers: Vec<Box<dyn Driver>>,
    feed: mpsc::Receiver<Result<Event>>,
    mut sink: Sink,
    stall: (&Outbox, Duration),
) -> Result<Vec<(TableId, u64)>> {
    let deadline = stall.1;
    tokio::select! {
        done = stages(&mut drivers, feed, &mut sink) => done,
        _ = stall.0.stalled(deadline) => {
            Err(Error::Failed(format!("the coordinator sent no ack for {deadline:?}: the lease fails")))
        }
    }
}

/// A driver finishes once it is done, or once the feed closed and every other driver writing a
/// table it reads finished (a column of a 1→N op's children waits for the expansion); a loop
/// member reads its sibling's rows until the sibling finishes and ends them.
async fn stages(
    drivers: &mut [Box<dyn Driver>],
    mut feed: mpsc::Receiver<Result<Event>>,
    sink: &mut Sink,
) -> Result<Vec<(TableId, u64)>> {
    let mut reads: Vec<Vec<TableId>> =
        drivers.iter().map(|d| d.inputs().into_iter().map(|i| i.table).collect()).collect();
    let outs = crate::calls::outs(drivers, sink.out.0);
    let (mut open, mut finished) = (true, vec![false; drivers.len()]);
    // A driver reading rows another one of the lease writes waits for it to finish.
    let waits = |i: usize, finished: &[bool], reads: &[Vec<TableId>]| {
        (0..outs.len()).any(|j| j != i && !finished[j] && outs[j].is_some_and(|o| reads[i].contains(&o)))
    };
    let wake = Arc::new(tokio::sync::Notify::new());
    let woken: Vec<usize> = (0..drivers.len()).filter(|&i| drivers[i].wake_on(wake.clone())).collect();
    wake.notify_one(); // a first round at once: a call that yields before input (a loop member's) starts
    while finished.contains(&false) {
        let waiting = std::time::Instant::now();
        tokio::select! {
            _ = wake.notified(), if !woken.is_empty() => {
                for &i in woken.iter().filter(|&&i| !finished[i]) {
                    sink.target(drivers[i].writes());
                    drivers[i].round(sink).await?;
                    crate::feed::route(drivers, &reads, sink, i).await?;
                }
            }
            ev = feed.recv(), if open => match ev {
                Some(ev) => {
                    let ev = ev?;
                    crate::feed::starved(drivers, &reads, sink, ev.table, waiting.elapsed());
                    sink.starting = sink.started(&ev);
                    let fed = sink.internal.1.remove(&ev.table).then_some(ev.table);
                    crate::feed::deliver(drivers, &reads, sink, (ev, None)).await?;
                    drop(fed.map(|t| sink.internal.1.insert(t)));
                    if let Some(q) = sink.starting.take() {
                        q.started();
                    }
                }
                None => open = false,
            },
            _ = sink.due() => {
                for i in (0..drivers.len()).filter(|&i| !finished[i]) {
                    sink.target(drivers[i].writes());
                    drivers[i].round(sink).await?;
                    crate::feed::route(drivers, &reads, sink, i).await?;
                }
                sink.publish(Round::Interval).await?;
            }
        }
        for i in 0..drivers.len() {
            let ended = !open && drivers[i].idle() && !waits(i, &finished, &reads);
            if !finished[i] && (drivers[i].done() || ended) {
                sink.target(drivers[i].writes());
                drivers[i].finish(sink).await?;
                // A finished driver takes no more events: a loop member's late rows are moot.
                (finished[i], reads[i]) = (true, vec![]);
                crate::feed::route(drivers, &reads, sink, i).await?;
            }
        }
    }
    sink.settle_all().await
}

pub(crate) use crate::sink::Sink;

/// Where `lease` puts records of system dataset `name`: its table and block (`Lease::system`).
fn records_to(lease: &Lease, name: &'static str) -> Option<(&'static str, JobId, TableId, (i64, i64))> {
    let found = lease.system.iter().find(|s| s.0 == name);
    found.map(|(_, t, block)| (name, lease.job, *t, (*block, 0)))
}

#[cfg(test)]
#[path = "tests/engine.rs"]
pub(crate) mod tests;

/// Answers the lease's control messages while its drivers work: a new follower set of a table
/// goes to that table's push, a steal of gen `generation` gives up the fragments not opened yet and answers `Stolen` on
/// `replies`, and notices go to the feed's follow watch (dropped when the lease follows nothing).
pub(crate) async fn answer(
    mut control: mpsc::Receiver<Msg>,
    generation: GenId,
    queue: Queue,
    replies: Option<mpsc::Sender<Msg>>,
    (followers, notices): (BTreeMap<TableId, mpsc::Sender<Vec<Follower>>>, mpsc::Sender<Notice>),
) {
    while let Some(msg) = control.recv().await {
        match (msg, &replies) {
            (Msg::Followers(f), _) if followers.contains_key(&f.table) => {
                drop(followers[&f.table].try_send(f.followers))
            }
            (Msg::Notice(n), _) => drop(notices.send(n).await), // a follow lease's watch reads them
            (Msg::Steal(s), Some(replies)) if s.generation == generation => {
                let gave = queue.steal(&s.take.fragments.unwrap_or_default());
                let gave = Region { fragments: Some(gave), ..Region::default() };
                drop(replies.send(Msg::Stolen(Stolen { generation, gave, read_to: vec![] })).await);
            }
            _ => {}
        }
    }
}
