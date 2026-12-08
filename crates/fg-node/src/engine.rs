//! The engine (core-model §5): runs a lease's drivers over its feed and upload window.

use crate::feed::Queue;
use crate::host::{Host, NodeConfig};
use crate::procs::Procs;
use crate::publish::Publisher;
use crate::upload::{Outbox, Window};
use fg_logic::ir::LeaseIr;
use fg_model::ids::{GenId, JobId, PosRange, TableId};
use fg_model::wire::{Carried, Follower, Msg, Notice, Region, Round, Stolen, SystemOp, Work};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use futures::future::BoxFuture;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

pub use fg_model::wire::Lease;

const IDLE: Duration = Duration::from_secs(60);
const QUEUE: usize = 64;

#[derive(Clone, Debug)]
pub(crate) struct InputSpec {
    pub(crate) table: TableId,
    pub(crate) ordered: bool,
    pub(crate) columns: Vec<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct Event {
    pub(crate) table: TableId,
    pub(crate) msg: Msg,
}

pub(crate) trait Driver: Send {
    fn inputs(&self) -> Vec<InputSpec>;
    fn skips(&self, _table: TableId) -> BTreeSet<fg_model::ids::FileId> {
        BTreeSet::new()
    }
    fn skip_cursor(&self, _table: TableId) -> Option<crate::cutoff::CoveredCursor> {
        None
    }
    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>>;
    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>>;
    fn wake<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        self.round(sink)
    }
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>>;
    fn voids(&self, _table: TableId) -> Vec<PosRange> {
        vec![]
    }
    fn stealable(&self) -> bool {
        true
    }
    fn done(&self) -> bool {
        false
    }
    fn resumed(&self) -> bool {
        false
    }
    fn weighted(&self) -> bool {
        false
    }
    fn writes(&self) -> Option<TableId> {
        None
    }
    fn emits(&self) -> bool {
        true
    }
    fn idle(&self) -> bool {
        true
    }
    fn takes(&self) -> bool {
        true
    }
    fn wake_on(&mut self, _: Arc<tokio::sync::Notify>) -> bool {
        false
    }
    fn advances(&self) -> bool {
        false
    }
    fn takes_marks(&self) -> bool {
        self.advances()
    }
}

pub struct Node {
    pub(crate) store: Store,
    pub(crate) procs: Arc<Procs>,
    pub(crate) host: Arc<Host>,
    pub(crate) window: Window,
    pub(crate) puts: crate::serve::Puts,
    interval: Duration,
    deadline: Duration,
}

impl Node {
    pub fn new(config: NodeConfig) -> Result<Node> {
        let host = Arc::new(Host::new(&config)?);
        let env = &config.runtime;
        let window = Window::new(fg_store::objstore::window(0));
        let cap = crate::budget::size(crate::budget::Profile::Io, &host.limits, u64::MAX)?.processes;
        let procs = Arc::new(Procs::new(config.launchers, IDLE)?.capped(cap as usize));
        crate::budget::tend_every(&procs, cap as usize);
        let (interval, deadline) = (env.commit_interval, env.lease_deadline);
        Ok(Node { store: config.store, procs, host, window, puts: Default::default(), interval, deadline })
    }

    async fn system(&self, lease: &Lease, op: &SystemOp, s: fg_link::Stream) -> Result<Vec<(TableId, u64)>> {
        let SystemOp::Compact { fragments } = op else {
            return Err(Error::Invalid(format!("nodes run compactions, not {op:?}")));
        };
        let t = lease.table;
        if !lease.lance.iter().any(|l| l.0 == t) {
            return Err(Error::Invalid("a compaction lease names its table's Lance version".into()));
        }
        let files: Vec<_> = lease
            .state
            .files
            .iter()
            .filter(|f| f.table_id == t && fragments.contains(&f.fragment))
            .cloned()
            .collect();
        let done = crate::storage::compact_fragments(
            &self.store,
            t,
            &files,
            lease.ids.clone(),
            &lease.options.index,
        );
        let outbox = Outbox::new(self.window.clone(), lease.ids.clone());
        let mut p = Publisher::new(lease.generation, t, s, outbox);
        done.await?.into_iter().try_for_each(|f| p.written(f))?;
        p.next.last = Some(1);
        p.publish(Round::Now).await?;
        p.settled().await?;
        Ok(vec![(t, p.seq())])
    }

    pub(crate) async fn run_replying(
        &self,
        lease: Lease,
        input: mpsc::Receiver<crate::feed::inbox::Tagged>,
        (control, replies): (mpsc::Receiver<Msg>, Option<mpsc::Sender<Msg>>),
        link: &fg_link::Link,
        out: mpsc::Sender<Msg>,
    ) -> Result<Vec<(TableId, u64)>> {
        if lease.options.disk_cache {
            ["groups", "edges", "_commits"].into_iter().for_each(|p| self.store.keep_local(p, true));
        }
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
        let active = |t| {
            lease
                .state
                .files
                .iter()
                .filter(move |f| f.table_id == t && f.id == f.fragment && f.retired.is_none())
        };
        p.types = crate::scan::lease_types(&self.store, &lease).await?;
        p.errors_to = records_to(&lease, crate::storage::ERRORS);
        if let (Some(hash), Some(Carried::Put(b))) = (&lease.env.bundle, &lease.env.bundle_bytes) {
            *p.bundle.lock().unwrap() = Some((self.store.clone(), hash.clone(), b.0.clone()));
        }
        let mut calls = vec![];
        let py =
            ir.run.iter().any(|n| !matches!(ir.graph.nodes.get(n), Some(fg_logic::ir::Node::View { .. })));
        for to in (if py { &[crate::storage::CALLS, crate::storage::LOGS][..] } else { &[] })
            .iter()
            .filter_map(|n| records_to(&lease, n))
        {
            let mut o = Publisher::new(lease.generation, to.2, publish(to.2).await?, outbox.sibling());
            (o.errors_to, o.bundle) = (Some(to), p.bundle.clone());
            calls.push(o);
        }
        if let Some((mut actor, asks)) = crate::calls::actor(self, &lease, &ir, &p.packed).await? {
            let mut sink = Sink::new(self.store.clone(), p, out, self.interval);
            sink.puts = self.puts.clone();
            sink.tables(calls.into_iter().map(|c| (c, mpsc::channel(1).0)).collect(), BTreeSet::new());
            if lease.region.rank.is_some() {
                actor.stream = Some(actor.open().await?.into());
            }
            match lease.region.rank {
                Some((r, _)) if r > 0 => actor.serve(asks, &mut crate::ranks::Quiet(&mut sink)).await?,
                _ => actor.serve(asks, &mut sink).await?,
            }
            return sink.settle_all().await;
        }
        let dir = self.host.tmp.call()?;
        let versions: crate::feed::merge::Watched = Default::default();
        let build = (dir.path(), &p.packed, versions.clone());
        let drivers = crate::calls::build(self, &lease, &ir, build).await?;
        let gated = replies.is_some() && drivers.iter().all(|d| d.stealable());
        let (notices, watched) = mpsc::channel(QUEUE);
        let watched = (lease.options.follow || !lease.options.live.is_empty()).then_some((watched, versions));
        let (feed, (first, queue)) =
            crate::feed::feed(self.store.clone(), &lease, &drivers, (input, gated, watched), dir.path())?;
        let at = (lease.generation, lease.table);
        let (mut pushes, mut followers) = (vec![], BTreeMap::new());
        let mut edge = |table: TableId, out: mpsc::Sender<Msg>, queue: usize| {
            let ((rows, pushed), (to, set)) = (mpsc::channel(queue), mpsc::channel(QUEUE));
            let dial = Arc::new(crate::upload::dial);
            pushes.push(tokio::spawn(crate::upload::push((at.0, table), dial, pushed, set, out)));
            followers.insert(table, to);
            rows
        };
        let rows = edge(lease.table, out, 1);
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
        let reads = drivers
            .iter()
            .enumerate()
            .flat_map(|(i, d)| d.inputs().into_iter().map(move |r| (i, Some(r.table))));
        let by_other = |(i, t): &(usize, _)| outs.iter().enumerate().any(|(j, o)| j != *i && o == t);
        let internal = reads.filter(by_other).filter_map(|r| r.1).collect();
        let relayed: BTreeMap<TableId, Vec<usize>> = {
            let ext = |i: usize| outs[i].filter(|o| drivers[i].inputs().iter().any(|r| r.table == *o));
            let makers = |t| {
                let ms: Vec<usize> =
                    (0..outs.len()).filter(|&j| outs[j] == Some(t) && ext(j).is_none()).collect();
                (!ms.is_empty()).then_some((t, ms))
            };
            (0..drivers.len()).filter_map(ext).filter_map(makers).collect()
        };
        let mut sink = Sink::new(self.store.clone(), p, rows, self.interval);
        (sink.puts, sink.internal.1, sink.follow) = (self.puts.clone(), relayed, lease.options.follow);
        for &(t, lance) in &lease.lance {
            let fs: Vec<_> = active(t).cloned().collect();
            if !fs.is_empty() {
                sink.own_lance.insert(t, (lance, fs));
            }
        }
        let mut push = |p: &Publisher| match p.errors_to {
            Some(_) => mpsc::channel(1).0,
            None => edge(p.table(), mpsc::channel(1).0, QUEUE),
        };
        let others = others.into_iter().map(|p| (push(&p), p)).map(|(e, p)| (p, e)).collect();
        sink.tables(others, internal);
        drop(followers[&lease.table].try_send(lease.followers.clone()));
        sink.fragments = gated.then(|| (first, queue.clone(), None));
        sink.supersede(&lease.state.stale);
        let control = tokio::spawn(answer(control, at.0, queue, replies, (followers, notices)));
        let done = drive(drivers, (feed, &lease.options.live), sink, (&outbox, self.deadline)).await;
        control.abort();
        futures::future::join_all(pushes).await;
        self.procs.reap().await;
        done
    }
}

pub(crate) async fn drive(
    mut drivers: Vec<Box<dyn Driver>>,
    feed: (mpsc::Receiver<Result<Event>>, &[TableId]),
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

async fn stages(
    drivers: &mut [Box<dyn Driver>],
    (mut feed, live): (mpsc::Receiver<Result<Event>>, &[TableId]),
    sink: &mut Sink,
) -> Result<Vec<(TableId, u64)>> {
    let mut reads: Vec<Vec<TableId>> =
        drivers.iter().map(|d| d.inputs().into_iter().map(|i| i.table).collect()).collect();
    let outs = crate::calls::outs(drivers, sink.out.0);
    let (mut open, mut finished, mut ends) = (true, vec![false; drivers.len()], BTreeSet::new());
    let waits = |i: usize, finished: &[bool], reads: &[Vec<TableId>]| {
        (0..outs.len()).any(|j| j != i && !finished[j] && outs[j].is_some_and(|o| reads[i].contains(&o)))
    };
    let wake = Arc::new(tokio::sync::Notify::new());
    let woken: Vec<usize> = (0..drivers.len()).filter(|&i| drivers[i].wake_on(wake.clone())).collect();
    wake.notify_one();
    let mut dirty = false;
    while finished.contains(&false) {
        let waiting = std::time::Instant::now();
        let takes = (0..drivers.len()).all(|i| finished[i] || drivers[i].takes());
        tokio::select! {
            _ = wake.notified(), if !woken.is_empty() => {
                for &i in woken.iter().filter(|&&i| !finished[i]) {
                    sink.target(drivers[i].writes());
                    drivers[i].wake(sink).await?;
                    crate::feed::route(drivers, &reads, sink, i).await?;
                }
                let idle = sink.follow && dirty && open && feed.is_empty();
                if idle && drivers.iter().enumerate().all(|(i, d)| finished[i] || d.idle()) {
                    for i in (0..drivers.len()).filter(|&i| !finished[i]) {
                        sink.target(drivers[i].writes());
                        drivers[i].round(sink).await?;
                        crate::feed::route(drivers, &reads, sink, i).await?;
                    }
                    sink.publish(Round::Now).await?;
                    dirty = false;
                }
            }
            ev = feed.recv(), if open && takes => match ev {
                Some(ev) => {
                    let ev = ev?;
                    dirty = true;
                    _ = matches!(ev.msg, Msg::Mark(fg_model::wire::Mark::End)) && ends.insert(ev.table);
                    crate::feed::starved(drivers, &reads, sink, ev.table, waiting.elapsed());
                    sink.starting = sink.started(&ev);
                    let fed = sink.internal.1.remove_entry(&ev.table);
                    crate::feed::deliver(drivers, &reads, sink, (ev, None)).await?;
                    sink.internal.1.extend(fed);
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
                dirty = false;
            }
        }
        while let Some(i) = (0..drivers.len()).find(|&i| {
            let livened = reads[i].iter().any(|t| live.contains(t));
            let fed = !open || (livened && reads[i].iter().all(|t| ends.contains(t)));
            let ended = fed && drivers[i].idle() && !waits(i, &finished, &reads);
            !finished[i] && (drivers[i].done() || ended)
        }) {
            sink.target(drivers[i].writes());
            drivers[i].finish(sink).await?;
            (finished[i], reads[i]) = (true, vec![]);
            crate::feed::route(drivers, &reads, sink, i).await?;
        }
    }
    sink.settle_all().await
}

pub(crate) use crate::sink::Sink;

fn records_to(lease: &Lease, name: &'static str) -> Option<(&'static str, JobId, TableId, (i64, i64))> {
    lease.system.iter().find(|s| s.0 == name).map(|(_, t, block)| (name, lease.job, *t, (*block, 0)))
}

#[cfg(test)]
#[path = "tests/engine.rs"]
pub(crate) mod tests;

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
            (Msg::Notice(n), _) => drop(notices.send(n).await),
            (Msg::Steal(s), Some(replies)) if s.generation == generation => {
                let fragments = Some(queue.steal(&s.take.fragments.unwrap_or_default()));
                let gave = Region { fragments, ..Default::default() };
                drop(replies.send(Msg::Stolen(Stolen { generation, gave, read_to: vec![] })).await);
            }
            _ => {}
        }
    }
}
