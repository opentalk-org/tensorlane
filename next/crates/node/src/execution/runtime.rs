//! The node runtime (spec §7): runs each lease's stages, wires edges and inboxes, reads inputs, paces readers.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use arrow::ipc::convert::try_schema_from_ipc_buffer;
use arrow::{
    array::{BooleanArray, RecordBatch},
    buffer::Buffer,
    compute::filter_record_batch,
    datatypes::Schema,
};
use fg_core::{Budget, Config, Error, Key, Result};
use fg_graph::{GraphIndex, InputKind, streaming::LiveLog};
use fg_protocol::{
    Body, ControlPlane, EdgeId, FragmentRef, GraphSpec, JobPlan, LeaseRoute, LeaseSpec, NodeKind,
    NodeSpec,
};
use fg_protocol::{
    Notice, Peers, Progress, Shape, ShrunkUnits, SplitMode, WireError, transport::Peer,
};
use fg_store::{
    SqlEngine, blobs::Blobs, cache::store::OpCache, tables::Tables, tables::read::pos_bounds,
};
use futures::{StreamExt, future::BoxFuture};
use lance::Dataset;
use parking_lot::{Mutex, RwLock};
use tokio::sync::{Notify, broadcast, watch};
use tokio::task::{JoinHandle, JoinSet};

use crate::execution::stream::{CallFeed, Param, Select, Source, StreamOp, stream_args};
use crate::execution::writers::WritersOp;
use crate::execution::{
    actor::{ActorOp, Actors},
    cells::CellWriters,
    edge::*,
    expand::ExpandOp,
    follow::Follower,
};
use crate::execution::{
    loops::{Loops, finish_loop},
    of::OfOp,
    publish::{NodePublisher, PublishTo, Trigger},
    row::RowOp,
};
use crate::execution::{
    stage::*,
    util::{positions, quote, set_spill_cache, strings, take_rows},
    view::ViewOp,
    worker::WorkerPool,
};

pub(crate) type BeforeEnd =
    Arc<dyn Fn(String, u64, String) -> BoxFuture<'static, ()> + Send + Sync>;

pub struct NodeRuntime {
    tables: Arc<Tables>,
    sql: Arc<SqlEngine>,
    pool: Arc<dyn WorkerPool>,
    budget: Budget,
    config: Config,
    dial: Arc<dyn Dial>,
    node: OnceLock<String>,
    runs: Mutex<HashMap<String, Arc<LeaseRun>>>,
    actors: Arc<Actors>,
    before_end: OnceLock<BeforeEnd>,
}

pub trait Dial: Send + Sync {
    fn dial<'a>(&'a self, node: &'a str, addr: &'a str) -> BoxFuture<'a, Result<Arc<Peer>>>;
}

pub type Routes = Arc<RwLock<Arc<Vec<LeaseRoute>>>>;

type Tasks = JoinSet<std::result::Result<(), (String, Error)>>;

// plan gap: slots keep their address; `done` is a watch; `wired`, `remote` are new; paces live in `Ctx`.
struct LeaseRun {
    job: String,
    generation: u64,
    ctx: Arc<Ctx>,
    routes: Routes,
    inboxes: Mutex<HashMap<EdgeId, Arc<Inbox>>>,
    slots: Mutex<HashMap<String, (String, PeerSlot)>>,
    stop: watch::Sender<Option<LeaseEnd>>,
    done: watch::Sender<bool>,
    wired: watch::Sender<bool>,
    remote: Mutex<Vec<(EdgeId, Arc<EdgeHealth>)>>,
}

impl LeaseRun {
    async fn open(
        &self,
        dial: &dyn Dial,
        to: &mut HashMap<String, Sender>,
        r: &LeaseRoute,
        id: &EdgeId,
        kind: EdgeKind,
    ) -> Result<()> {
        if self.ctx.is_me(r) || to.contains_key(&r.node) {
            return Ok(());
        }
        let known = self.slots.lock().get(&r.node).map(|(_, s)| s.clone());
        let slot = match known {
            Some(s) => s,
            None => {
                let slot = Arc::new(RwLock::new(dial.dial(&r.node, &r.address).await?));
                self.slots
                    .lock()
                    .entry(r.node.clone())
                    .or_insert((r.address.clone(), slot))
                    .1
                    .clone()
            }
        };
        let (tx, health) = remote_edge_with_health(
            slot,
            &self.job,
            id.clone(),
            self.generation,
            kind,
            &self.ctx.memory,
        );
        self.remote.lock().push((id.clone(), health));
        to.insert(r.node.clone(), tx);
        Ok(())
    }
}

pub(crate) struct Pace {
    state: Mutex<PaceState>,
    asked: Notify,
}

// plan gap: `started` (partitions begun) and `done` (reader ended) are needed by `give`/`unread`.
struct PaceState {
    asks: BTreeMap<String, u32>,
    last: Option<Vec<i64>>,
    range: (u32, u32),
    unread: BTreeMap<u32, u64>,
    mode: SplitMode,
    started: BTreeSet<u32>,
    done: bool,
}

impl Pace {
    fn new(mode: SplitMode, range: (u32, u32), fragment_parts: &[u32]) -> Pace {
        let mut unread = BTreeMap::new();
        fragment_parts
            .iter()
            .for_each(|p| *unread.entry(*p).or_insert(0) += 1);
        let state = PaceState {
            asks: BTreeMap::new(),
            last: None,
            range,
            unread,
            mode,
            started: BTreeSet::new(),
            done: false,
        };
        Pace {
            state: Mutex::new(state),
            asked: Notify::new(),
        }
    }

    pub(crate) fn ask(&self, stage: &str, units: u32) {
        *self.state.lock().asks.entry(stage.to_string()).or_insert(0) += units;
        self.asked.notify_waiters()
    }

    #[cfg(test)]
    pub(crate) async fn hand_on(&self, rows: &RecordBatch, parts: &[u32]) -> Option<RecordBatch> {
        self.hand_on_cancel(None, rows, parts).await.ok().flatten()
    }

    pub(crate) async fn hand_on_cancel(
        &self,
        ctx: Option<&Ctx>,
        rows: &RecordBatch,
        parts: &[u32],
    ) -> Result<Option<RecordBatch>> {
        loop {
            let woken = self.asked.notified();
            tokio::pin!(woken);
            woken.as_mut().enable();
            if let Some(c) = ctx {
                c.check_cancelled()?;
            }
            {
                let mut st = self.state.lock();
                let (lo, hi) = st.range;
                if !parts.is_empty() && !parts.iter().any(|p| (lo..=hi).contains(p)) {
                    return Ok(None);
                }
                if st.asks.values().all(|a| *a > 0) {
                    let keep: BooleanArray =
                        parts.iter().map(|p| Some((lo..=hi).contains(p))).collect();
                    let rows = if parts.is_empty() {
                        rows.clone()
                    } else {
                        filter_record_batch(rows, &keep).map_err(Error::storage)?
                    };
                    if rows.num_rows() == 0 {
                        return Ok(None);
                    }
                    st.asks.values_mut().for_each(|a| *a -= 1);
                    if let Some(last) = positions(&rows).pop() {
                        st.last = Some(last)
                    }
                    return Ok(Some(rows));
                }
            }
            match ctx {
                Some(c) => tokio::select! {
                    _ = woken => {}
                    _ = c.cancelled() => return Err(Error::Cancelled),
                },
                None => woken.await,
            }
        }
    }

    fn start_fragment(&self, part: u32) -> bool {
        let mut st = self.state.lock();
        let ours = (st.range.0..=st.range.1).contains(&part);
        if ours {
            st.started.insert(part);
            st.unread
                .entry(part)
                .and_modify(|n| *n = n.saturating_sub(1));
        }
        ours
    }

    pub(crate) fn give(&self, give: u32) -> Option<((u32, u32), Option<Vec<i64>>)> {
        let mut st = self.state.lock();
        let (lo, hi) = st.range;
        if st.done || hi <= lo {
            return None;
        }
        let (mut m, mut count) = (lo + (hi - lo).div_ceil(2), 0u64);
        if st.mode == SplitMode::Fragments {
            m = hi + 1;
            loop {
                let c = st.unread.get(&(m - 1)).copied().unwrap_or(0);
                if m <= lo + 1 || st.started.contains(&(m - 1)) || count + c > u64::from(give) {
                    break;
                }
                (count, m) = (count + c, m - 1);
            }
            if count == 0 {
                return None;
            }
        }
        st.range = (lo, m - 1);
        Some((
            (m, hi),
            (st.mode != SplitMode::Fragments).then(|| st.last.clone().unwrap_or_default()),
        ))
    }

    // plan gap: row mode counts the partitions still read (rows are fetched one batch ahead).
    pub(crate) fn unread(&self) -> u32 {
        let st = self.state.lock();
        let (lo, hi) = st.range;
        match st.mode {
            _ if st.done => 0,
            SplitMode::Fragments => st.unread.range(lo..=hi).map(|(_, n)| *n as u32).sum(),
            _ => hi - lo + 1,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseEnd {
    Done,
    Cancelled,
    Moved,
}

impl NodeRuntime {
    pub fn new(
        tables: Arc<Tables>,
        sql: Arc<SqlEngine>,
        pool: Arc<dyn WorkerPool>,
        budget: Budget,
        config: Config,
        dial: Arc<dyn Dial>,
    ) -> Arc<Self> {
        set_spill_cache(tables.store().cache.clone());
        let (node, runs, actors, before_end) = (
            OnceLock::new(),
            Mutex::new(HashMap::new()),
            Arc::new(Actors::default()),
            OnceLock::new(),
        );
        Arc::new(NodeRuntime {
            tables,
            sql,
            pool,
            budget,
            config,
            dial,
            node,
            runs,
            actors,
            before_end,
        })
    }

    pub fn actors(&self) -> &Arc<Actors> {
        &self.actors
    }

    pub fn join(&self, node: String) {
        let _ = self.node.set(node);
    }

    pub(crate) fn set_before_end(&self, f: BeforeEnd) {
        let _ = self.before_end.set(f);
    }

    fn run_of(&self, job: &str, generation: u64) -> Option<Arc<LeaseRun>> {
        self.runs
            .lock()
            .get(job)
            .filter(|r| r.generation == generation)
            .cloned()
    }

    // plan gap: `ShrunkUnits` has one range, so only the first pace of the set that can give is cut.
    pub fn shrink(&self, job: &str, generation: u64, set: &str, give: u32) -> BoxFuture<'_, ()> {
        let (run, set) = (self.run_of(job, generation), set.to_string());
        Box::pin(async move {
            let Some(run) = run else { return };
            let got = run.ctx.paces_of(&set).iter().find_map(|p| p.give(give));
            let (range, after) = got.map_or((None, None), |(r, a)| (Some(r), a));
            run.ctx.publisher.shrunk(ShrunkUnits { set, range, after });
        })
    }

    pub fn units_left(&self, job: &str, generation: u64) -> BTreeMap<String, u32> {
        let mut out = BTreeMap::new();
        for ((set, _), p) in self
            .run_of(job, generation)
            .iter()
            .flat_map(|r| r.ctx.paces.lock().clone())
        {
            *out.entry(set).or_insert(0) += p.unread();
        }
        out
    }

    pub fn edges_down(&self, job: &str, generation: u64) -> Vec<EdgeId> {
        let Some(run) = self.run_of(job, generation) else {
            return Vec::new();
        };
        let down: BTreeSet<EdgeId> = run
            .remote
            .lock()
            .iter()
            .filter(|(_, h)| h.down())
            .map(|(e, _)| e.clone())
            .collect();
        down.into_iter().collect()
    }

    pub fn add_blobs(&self, job: &str, generation: u64, rows: RecordBatch) -> Result<()> {
        let run = self.run_of(job, generation);
        let run = run.ok_or_else(|| {
            Error::NotFound(format!("no lease of job {job} at generation {generation}"))
        })?;
        publish_blobs(&run.ctx.publisher, rows);
        Ok(())
    }

    pub async fn run(
        &self,
        lease: Arc<LeaseSpec>,
        body: Arc<Body>,
        graph: Arc<GraphSpec>,
        control: Arc<dyn ControlPlane>,
        to: PublishTo,
    ) -> Result<LeaseEnd> {
        let (job, generation) = (lease.job.clone(), lease.generation);
        self.displace(&job, generation).await?;
        let ctx = self.context(lease, body, graph, control, to).await?;
        self.pool.lease(&ctx);
        let (stop, done, wired) = (
            watch::channel(None).0,
            watch::channel(false).0,
            watch::channel(false).0,
        );
        let (inboxes, slots, remote, routes) = (
            Default::default(),
            Default::default(),
            Default::default(),
            ctx.routes.clone(),
        );
        let run = Arc::new(LeaseRun {
            job: job.clone(),
            generation,
            ctx: ctx.clone(),
            routes,
            inboxes,
            slots,
            stop,
            done,
            wired,
            remote,
        });
        self.runs.lock().insert(job.clone(), run.clone());
        let wired = self.wire(&run).await;
        run.wired.send_replace(true);
        let result = match wired {
            Ok((tasks, of_tasks, notices)) => {
                let r = self.finish(&run, tasks, of_tasks).await;
                notices.abort();
                r
            }
            Err(e) => {
                if let Some(flush) = self.before_end.get() {
                    flush(ctx.job.clone(), ctx.generation, ctx.node.clone()).await;
                }
                if let Err(pe) = ctx.publisher.end(true, Some(wire_error("", &e))).await {
                    tracing::warn!("job {job}: the last publish failed: {pe}");
                }
                Err(e)
            }
        };
        let mut runs = self.runs.lock();
        if runs.get(&job).is_some_and(|r| Arc::ptr_eq(r, &run)) {
            runs.remove(&job);
        }
        drop(runs);
        run.done.send_replace(true);
        result
    }

    pub async fn resolve_value(&self, job: &str, name: &str) -> Result<Key> {
        let run = self
            .runs
            .lock()
            .get(job)
            .cloned()
            .ok_or_else(|| Error::NotFound(format!("no running lease of job {job}")))?;
        let node_id = run
            .ctx
            .graph
            .nodes
            .iter()
            .find(|n| {
                n.id == name
                    || matches!(&n.kind, NodeKind::Call { key_base, .. } if key_base.to_hex() == name)
            })
            .map(|n| n.id.clone())
            .unwrap_or_else(|| name.to_string());
        Ok(run.ctx.value(&node_id).await?.0)
    }

    pub async fn pushed(
        &self,
        job: &str,
        generation: u64,
        edge: &EdgeId,
        from: &str,
        msg: Option<Msg>,
    ) -> Result<bool> {
        let run = self.runs.lock().get(job).cloned();
        let run = run.ok_or_else(|| Error::NotFound(format!("no running lease of job {job}")))?;
        let _ = run.wired.subscribe().wait_for(|w| *w).await;
        let inbox = run.inboxes.lock().get(edge).cloned();
        let inbox = inbox.ok_or_else(|| {
            Error::NotFound(format!(
                "job {job}: no input edge {} → {} here",
                edge.from, edge.to
            ))
        })?;
        // `from` is the producer's data address; the inbox maps it to its node (7.9).
        inbox.deliver(from, generation, msg).await
    }

    pub fn repoint(&self, peers: Peers) {
        let Some(run) = self.runs.lock().get(&peers.job).cloned() else {
            return;
        };
        for r in &peers.routes {
            let mut slots = run.slots.lock();
            let Some((addr, slot)) = slots.get_mut(&r.node).filter(|(a, _)| *a != r.address) else {
                continue;
            };
            *addr = r.address.clone();
            let (dial, slot, node, addr) = (
                self.dial.clone(),
                slot.clone(),
                r.node.clone(),
                r.address.clone(),
            );
            tokio::spawn(async move {
                match dial.dial(&node, &addr).await {
                    Ok(peer) => *slot.write() = peer,
                    Err(e) => tracing::warn!("redial of {node} at {addr}: {e}"),
                }
            });
        }
        *run.routes.write() = Arc::new(peers.routes);
        run.inboxes.lock().values().for_each(|i| i.routes_changed());
    }

    pub fn stop(&self, job: Option<&str>) {
        for (_, run) in self
            .runs
            .lock()
            .iter()
            .filter(|(j, _)| job.is_none_or(|x| x == j.as_str()))
        {
            run.stop.send_replace(Some(LeaseEnd::Moved));
        }
    }

    pub(crate) async fn displace(&self, job: &str, generation: u64) -> Result<()> {
        let Some(old) = self.runs.lock().get(job).cloned() else {
            return Ok(());
        };
        if old.generation >= generation {
            return Err(Error::Fenced);
        }
        old.stop.send_replace(Some(LeaseEnd::Moved));
        let _ = old.done.subscribe().wait_for(|d| *d).await;
        Ok(())
    }

    // plan gap: async: `CellWriters::new` needs the output tables opened.
    async fn context(
        &self,
        lease: Arc<LeaseSpec>,
        body: Arc<Body>,
        graph: Arc<GraphSpec>,
        control: Arc<dyn ControlPlane>,
        to: PublishTo,
    ) -> Result<Arc<Ctx>> {
        let node = self
            .node
            .get()
            .cloned()
            .unwrap_or_else(|| "local".to_string());
        let schemas = lease
            .outputs
            .iter()
            .map(|(t, h)| (t.clone(), h.schema_version))
            .collect();
        let (disk, interval) = (
            self.tables.store().cache.clone(),
            self.config.commit_interval,
        );
        let publisher = NodePublisher::new(
            &lease.job,
            lease.generation,
            &node,
            to,
            interval,
            schemas,
            disk,
            self.tables.clone(),
        )?;
        let (mut outputs, mut datasets) = (BTreeMap::new(), BTreeMap::new());
        for (t, h) in &lease.outputs {
            let bytes = body.get(h.schema)?;
            let schema = if bytes.is_empty() {
                Schema::empty()
            } else {
                try_schema_from_ipc_buffer(bytes).map_err(Error::storage)?
            };
            outputs.insert(t.clone(), Arc::new(schema));
            if let Some(head) = lease.inputs.get(t) {
                datasets.insert(t.clone(), self.tables.open(t, head, &body).await?);
            }
        }
        let (versions_tx, versions) = watch::channel(
            lease
                .inputs
                .iter()
                .map(|(t, h)| (t.clone(), h.version))
                .collect(),
        );
        let (cancelled, cells) = (
            control.is_cancelled(&lease.job),
            CellWriters::new(outputs, datasets, interval),
        );
        let (job, generation, plan) = (
            lease.job.clone(),
            lease.generation,
            Arc::new((*lease.plan).clone()),
        );
        let routes = Arc::new(RwLock::new(Arc::new(lease.routes.clone())));
        let (tables, sql, workers, config, memory) = (
            self.tables.clone(),
            self.sql.clone(),
            self.pool.clone(),
            self.config.clone(),
            self.budget.clone(),
        );
        let (live, op_caches, values, totals, paces) = Default::default();
        Ok(Arc::new(Ctx {
            job,
            generation,
            plan,
            lease,
            tables,
            sql,
            workers,
            control,
            config,
            memory,
            publisher,
            cells,
            cancelled,
            body,
            graph,
            routes,
            node,
            actors: self.actors.clone(),
            versions,
            live,
            op_caches,
            values,
            totals,
            totals_changed: Notify::new(),
            versions_tx,
            blobs: OnceLock::new(),
            paces,
        }))
    }

    async fn wire(&self, run: &Arc<LeaseRun>) -> Result<(Tasks, Tasks, JoinHandle<()>)> {
        let ctx = run.ctx.clone();
        let index = GraphIndex::new(&ctx.graph)?;
        let w = Wiring::new(&index, &ctx.plan, &ctx.lease)?;
        let here: Vec<String> = ctx
            .lease
            .sets
            .iter()
            .flat_map(|s| s.stages.clone())
            .filter(|s| !is_hit_skipped(&index, &ctx.plan, &ctx.lease, index.node(s)))
            .collect();
        let is_here = |n: &str| here.iter().any(|h| h == n);
        let routes = run.routes.read().clone();
        let set_of = |n: &str| w.set_of.get(n).cloned().unwrap_or_default();
        let elsewhere = |n: &str| {
            routes
                .iter()
                .any(|r| !ctx.is_me(r) && r.sets.iter().any(|s| s.set == set_of(n)))
        };
        let (mut ins, mut outs) = (
            BTreeMap::<String, Vec<(String, Option<String>, bool, Receiver)>>::new(),
            BTreeMap::<String, Vec<Outlet>>::new(),
        );
        let (mut stored, mut tasks, mut of_tasks) = (
            BTreeMap::<(String, String), Vec<(Sender, String)>>::new(),
            Tasks::new(),
            Tasks::new(),
        );
        let loops = Loops::new(&ctx.plan, &index, &here);
        let back: Vec<(EdgeId, EdgeKind)> = loops
            .all()
            .flat_map(|s| crate::execution::loops::loop_edge_kinds(&index, s))
            .collect();
        for (t, up, reader) in w.edges() {
            let (r_here, u_here) = (is_here(&reader), up.as_deref().is_none_or(is_here));
            let id = EdgeId {
                from: up.clone().unwrap_or_else(|| t.clone()),
                to: reader.clone(),
                table: t.clone(),
            };
            let (kind, ordered) = (
                back.iter()
                    .find(|(e, _)| *e == id)
                    .map_or_else(|| w.kind(&index, &reader), |(_, k)| *k),
                w.reads_in_order(&index, &reader, &t)
                    && !up.as_deref().is_some_and(|u| emits_unordered(&index, u)),
            );
            let remote_only = up.as_deref().is_some_and(|u| !is_here(u));
            let local = if !r_here {
                None
            } else if up.as_deref().is_some_and(|u| !is_here(u) || elsewhere(u)) {
                let (inbox, rx) = Inbox::new(
                    &t,
                    &set_of(&id.from),
                    run.routes.clone(),
                    ordered,
                    ctx.config.batch_rows,
                    &ctx.memory,
                );
                run.inboxes.lock().insert(id.clone(), inbox.clone());
                ins.entry(reader.clone())
                    .or_default()
                    .push((t.clone(), up.clone(), remote_only, rx));
                Some(Dest::Inbox(inbox))
            } else {
                let (tx, rx) = edge(kind, &ctx.memory);
                ins.entry(reader.clone())
                    .or_default()
                    .push((t.clone(), up.clone(), false, rx));
                Some(Dest::Edge(if ordered { tx.into_ordered() } else { tx }))
            };
            match (up, local) {
                _ if !u_here => {}
                (None, Some(Dest::Edge(tx))) => stored
                    .entry((set_of(&reader), t))
                    .or_default()
                    .push((tx, reader)),
                (None, _) => {}
                (Some(u), local) => {
                    let tx = match local {
                        Some(Dest::Edge(tx)) if !elsewhere(&reader) => tx,
                        local => {
                            let (tx, rx) = edge(kind, &ctx.memory);
                            let task = route_edge(
                                run.clone(),
                                self.dial.clone(),
                                rx,
                                set_of(&reader),
                                id,
                                kind,
                                local,
                            );
                            tasks.spawn(async move { task.await.map_err(|e| (String::new(), e)) });
                            if ordered { tx.into_ordered() } else { tx }
                        }
                    };
                    let reads = if ctx.plan.replay_views.contains(&u) {
                        Reads::Rows
                    } else {
                        Reads::of(index.node(&reader), &t)
                    };
                    outs.entry(u).or_default().push(Outlet {
                        to: reader,
                        tx,
                        reads,
                    });
                }
            }
        }
        // Insert Pace entries BEFORE spawning stages so every stage sees its paces immediately.
        for (s, t) in stored.keys() {
            if let Some(x) = ctx
                .lease
                .sets
                .iter()
                .find(|x| x.set == *s && x.mode != SplitMode::Home)
            {
                let p = ctx.lease.partitions;
                let (lo, hi, _) = ctx.own_range(s).unwrap_or((0, p.saturating_sub(1), None));
                let parts: Vec<u32> = x
                    .fragments
                    .get(t)
                    .into_iter()
                    .flatten()
                    .map(|f| fragment_partition(FragmentRef::Id(*f), p))
                    .collect();
                ctx.paces.lock().insert(
                    (s.clone(), t.clone()),
                    Arc::new(Pace::new(x.mode, (lo, hi), &parts)),
                );
            }
        }
        {
            let warm_ops: Vec<String> = here
                .iter()
                .filter_map(|s| match &index.node(s).kind {
                    NodeKind::Call { op, .. }
                        if ctx.lease.caches.contains_key(op)
                            && !ctx.plan.refresh.contains(op)
                            && !ctx.plan.refresh.contains("*") =>
                    {
                        Some(op.clone())
                    }
                    _ => None,
                })
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            if !warm_ops.is_empty() {
                let c = ctx.clone();
                tokio::spawn(async move {
                    futures::future::join_all(warm_ops.into_iter().map(|op| {
                        let c = c.clone();
                        async move {
                            if let Ok(cache) = c.op_cache(&op) {
                                cache.warmup().await;
                            }
                        }
                    }))
                    .await;
                });
            }
        }
        let mut local_live = BTreeSet::<String>::new();
        let mut prepared = Vec::with_capacity(here.len());
        for stage in &here {
            let spec = w.spec(&index, &ctx.plan, stage);
            let cells_to = BTreeMap::new();
            let out = Outlets::new(
                &ctx,
                &spec,
                outs.remove(stage).unwrap_or_default(),
                cells_to,
            );
            if out.live.is_some() {
                match &spec.output {
                    Output::Table(t)
                    | Output::Yields(t)
                    | Output::Unstored(t)
                    | Output::Column { table: t, .. } => {
                        local_live.insert(t.clone());
                    }
                    Output::None => {}
                }
            }
            let v = variant(&ctx, &spec, &index, &loops, &out)?;
            prepared.push((stage.clone(), spec, out, v));
        }
        // Mirror remote-only producer edges into node-local `LiveLog`s so cross-machine
        // `RowStream` / `ExpandStream` side-inputs and loop back-edges receive live rows and EOF.
        let mut mirrored = BTreeSet::<(String, String)>::new();
        let mut mirror_counts = BTreeMap::<String, usize>::new();
        let mut stage_inputs = Vec::with_capacity(prepared.len());
        for (stage, spec, _, _) in &prepared {
            let rxs = ins.remove(stage).unwrap_or_default();
            let stream_tables: BTreeSet<String> =
                if matches!(spec.shape, Shape::RowStream | Shape::ExpandStream) {
                    stream_args(index.node(&spec.node))
                        .into_iter()
                        .map(|a| a.table)
                        .collect()
                } else {
                    BTreeSet::new()
                };
            let mut keep = Vec::new();
            let mut mirrors = Vec::new();
            for (t, up, remote_only, rx) in rxs {
                let live = remote_only
                    && !local_live.contains(&t)
                    && stream_tables.contains(&t)
                    && ctx.live.lock().contains_key(&t);
                if live {
                    let key = (t.clone(), up.unwrap_or_default());
                    let is_primary = mirrored.insert(key);
                    if is_primary {
                        *mirror_counts.entry(t.clone()).or_default() += 1;
                    }
                    mirrors.push((t, is_primary, rx));
                } else {
                    keep.push((t, rx));
                }
            }
            stage_inputs.push((keep, mirrors));
        }
        let mirror_rem: BTreeMap<String, Arc<std::sync::atomic::AtomicUsize>> = mirror_counts
            .into_iter()
            .map(|(t, n)| (t, Arc::new(std::sync::atomic::AtomicUsize::new(n))))
            .collect();
        for ((stage, spec, out, v), (keep, mirrors)) in
            prepared.into_iter().zip(stage_inputs.into_iter())
        {
            for (t, is_primary, mut rx) in mirrors {
                let live = is_primary.then(|| ctx.live_log(&t));
                let rem = mirror_rem.get(&t).cloned();
                tokio::spawn(async move {
                    while let Some(m) = rx.recv().await.transpose() {
                        let Ok(m) = m else {
                            break;
                        };
                        if let Some(live) = &live
                            && live.push(&m).is_err()
                        {
                            break;
                        }
                    }
                    if let (Some(live), Some(rem)) = (live, rem)
                        && rem.fetch_sub(1, std::sync::atomic::Ordering::AcqRel) == 1
                    {
                        live.close();
                    }
                });
            }
            let input = join_inputs(keep, &ctx.memory);
            let (c, name) = (ctx.clone(), stage.clone());
            let target = if matches!(index.node(&stage).kind, NodeKind::Of { .. }) {
                &mut of_tasks
            } else {
                &mut tasks
            };
            target.spawn(async move {
                run_stage(c, spec, input, out, v)
                    .await
                    .map(drop)
                    .map_err(|e| (name, e))
            });
        }
        for ((s, t), readers) in stored {
            let appended = fg_graph::APPENDED_TABLES.contains(&t.as_str());
            let live_catch_up = !ctx.plan.follow && ctx.plan.live_tables.contains(&t);
            let follow = (ctx.plan.follow && (appended || ctx.plan.live_tables.contains(&t))
                || live_catch_up)
                .then(|| {
                    let spec = StageSpec {
                        node: format!("follow:{t}"),
                        op: None,
                        shape: Shape::Row,
                        output: Output::None,
                        inputs: vec![t.clone()],
                    };
                    let outlets = readers.iter().map(|(tx, r)| Outlet {
                        to: r.clone(),
                        tx: tx.clone(),
                        reads: Reads::of(index.node(r), &t),
                    });
                    Outlets::new(&ctx, &spec, outlets.collect(), BTreeMap::new())
                });
            let tracked_ops: Vec<String> = if live_catch_up {
                readers
                    .iter()
                    .filter(|(_, r)| ctx.plan.loop_of(r).is_none())
                    .filter_map(|(_, r)| match &index.node(r).kind {
                        NodeKind::Call {
                            shape: Shape::Row | Shape::RowStream | Shape::Expand,
                            op,
                            ..
                        } => Some(op.clone()),
                        _ => None,
                    })
                    .collect()
            } else {
                Vec::new()
            };
            let read_ops: Vec<String> = readers
                .iter()
                .filter_map(|(_, r)| index.op_of(r).map(|o| o.name.clone()))
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            let live_out = (!w.columns.contains_key(&t))
                .then(|| ctx.live.lock().get(&t).cloned())
                .flatten();
            let projected_cols: Option<Vec<String>> = if live_out.is_some() {
                None
            } else {
                let mut cols = BTreeSet::new();
                let mut produced = BTreeSet::new();
                let mut all_cols = true;
                for r in w.columns.get(&t).into_iter().flatten() {
                    match Reads::of_with_op(index.node(r), index.op_of(r), &t) {
                        Reads::Columns(cs) => {
                            for c in cs {
                                if !produced.contains(&c) {
                                    cols.insert(c);
                                }
                            }
                        }
                        Reads::Rows | Reads::Marked => {
                            all_cols = false;
                            break;
                        }
                    }
                    if let Some((ct, col)) = index.column_of(r)
                        && ct == t
                    {
                        produced.insert(col.to_string());
                    }
                }
                if all_cols {
                    let chain = w.columns.get(&t);
                    for r in readers
                        .iter()
                        .map(|(_, r)| r.as_str())
                        .chain(
                            w.consumers
                                .get(&t)
                                .into_iter()
                                .flatten()
                                .map(|(r, _)| r.as_str()),
                        )
                        .filter(|r| !chain.is_some_and(|c| c.iter().any(|x| x == r)))
                    {
                        match Reads::of_with_op(index.node(r), index.op_of(r), &t) {
                            Reads::Columns(cs) => cols.extend(cs),
                            Reads::Rows | Reads::Marked => {
                                all_cols = false;
                                break;
                            }
                        }
                    }
                }
                all_cols.then(|| cols.into_iter().collect())
            };
            let readers: Vec<(Sender, Reads)> = readers
                .into_iter()
                .map(|(tx, r)| (tx, Reads::of_with_op(index.node(&r), index.op_of(&r), &t)))
                .collect();
            let c = ctx.clone();
            tasks.spawn(async move {
                let go = async {
                    let notices = follow.as_ref().map(|_| c.control.committed());
                    let pre_head = if c.plan.follow && !appended && follow.is_some() {
                        c.control.head(&t, None).await.ok()
                    } else {
                        None
                    };
                    let sent = read_input(
                        c.clone(),
                        s,
                        t.clone(),
                        readers,
                        read_ops,
                        live_out.clone(),
                        projected_cols,
                    )
                    .await?;
                    let Some(mut out) = follow else { return Ok(()) };
                    if out.live.is_none() {
                        out.live = live_out.clone();
                    }
                    let f = Follower::new_with_notices(
                        &c,
                        &t,
                        out,
                        notices.unwrap_or_else(|| c.control.committed()),
                    )
                    .await?;
                    if live_catch_up {
                        f.catch_up(c.clone(), sent, tracked_ops).await
                    } else if appended {
                        f.run_appended(c.clone()).await
                    } else {
                        f.run_with_initial(c.clone(), pre_head).await
                    }
                };
                let res = go.await.map_err(|e: Error| (String::new(), e));
                if let Some(live) = live_out {
                    live.close();
                }
                res
            });
        }
        for state in loops.all() {
            let (c, s) = (ctx.clone(), state.clone());
            tasks.spawn(async move { finish_loop(c, s).await.map_err(|e| (String::new(), e)) });
        }
        Ok((
            tasks,
            of_tasks,
            tokio::spawn(follow_notices(ctx.clone(), ctx.control.committed())),
        ))
    }

    async fn finish(
        &self,
        run: &Arc<LeaseRun>,
        mut tasks: Tasks,
        mut of_tasks: Tasks,
    ) -> Result<LeaseEnd> {
        let ctx = &run.ctx;
        let (mut stop, mut fenced, mut pub_failed) = (
            run.stop.subscribe(),
            ctx.publisher.fenced(),
            ctx.publisher.failed(),
        );
        let (mut first, mut moved) = (None::<(String, Error)>, false);
        let mut drain_deadline: Option<tokio::time::Instant> = None;
        let classify = |r: Option<
            std::result::Result<std::result::Result<(), (String, Error)>, tokio::task::JoinError>,
        >|
         -> Option<(String, Error)> {
            match r {
                None | Some(Ok(Ok(()))) => None,
                Some(Ok(Err(f))) => Some(f),
                Some(Err(e)) if e.is_cancelled() => None,
                Some(Err(e)) => Some((String::new(), Error::Worker(format!("stage panicked: {e}")))),
            }
        };
        loop {
            if tasks.is_empty() && of_tasks.is_empty() {
                break;
            }
            tokio::select! {
                r = tasks.join_next(), if !tasks.is_empty() => {
                    if let Some(failure) = classify(r)
                        && first.is_none()
                        && !matches!(failure.1, Error::Cancelled)
                    {
                        moved |= matches!(failure.1, Error::Fenced);
                        first = Some(failure);
                        tasks.abort_all();
                        if moved {
                            of_tasks.abort_all();
                        } else if !of_tasks.is_empty() {
                            drain_deadline = Some(tokio::time::Instant::now() + Duration::from_secs(5));
                        }
                    }
                }
                r = of_tasks.join_next(), if !of_tasks.is_empty() => {
                    if let Some(failure) = classify(r)
                        && first.is_none()
                        && !matches!(failure.1, Error::Cancelled)
                    {
                        moved |= matches!(failure.1, Error::Fenced);
                        first = Some(failure);
                        tasks.abort_all();
                        of_tasks.abort_all();
                    }
                }
                _ = async {
                    match drain_deadline {
                        Some(d) => tokio::time::sleep_until(d).await,
                        None => std::future::pending::<()>().await,
                    }
                }, if drain_deadline.is_some() && !of_tasks.is_empty() => {
                    of_tasks.abort_all();
                    drain_deadline = None;
                }
                _ = stop.wait_for(|s| s.is_some()), if !moved => {
                    moved = true;
                    tasks.abort_all();
                    of_tasks.abort_all();
                }
                _ = fenced.wait_for(|f| *f), if !moved => {
                    moved = true;
                    tasks.abort_all();
                    of_tasks.abort_all();
                }
                r = pub_failed.wait_for(|e| e.is_some()), if !moved && first.is_none() => {
                    if let Ok(v) = r
                        && let Some(we) = v.clone()
                    {
                        first = Some((String::new(), we.to_error()));
                        tasks.abort_all();
                        of_tasks.abort_all();
                    }
                }
            }
        }
        if moved {
            ctx.publisher.drop_all();
            return Ok(LeaseEnd::Moved);
        }
        let cancelled = *ctx.cancelled.borrow();
        if cancelled {
            ctx.publisher.trigger(Trigger::Cancelled)
        }
        let index = GraphIndex::new(&ctx.graph)?;
        if let Some(flush) = self.before_end.get() {
            flush(ctx.job.clone(), ctx.generation, ctx.node.clone()).await;
        }
        let end = ctx.publisher.end(
            true,
            first
                .as_ref()
                .map(|(node, e)| wire_error(&blame(&index, node), e)),
        );
        tokio::select! {
            r = end => r?,
            _ = stop.wait_for(|s| s.is_some()) => {
                ctx.publisher.drop_all();
                return Ok(LeaseEnd::Moved);
            }
        }
        match first {
            _ if *ctx.publisher.fenced().borrow() => Ok(LeaseEnd::Moved),
            Some((_, e)) => Err(e),
            None if cancelled => Ok(LeaseEnd::Cancelled),
            None => Ok(LeaseEnd::Done),
        }
    }
}

enum Dest {
    Edge(Sender),
    Inbox(Arc<Inbox>),
}

async fn route_edge(
    run: Arc<LeaseRun>,
    dial: Arc<dyn Dial>,
    mut rx: Receiver,
    set: String,
    id: EdgeId,
    kind: EdgeKind,
    local: Option<Dest>,
) -> Result<()> {
    let (ctx, p) = (&run.ctx, run.ctx.lease.partitions.max(1));
    let holders = |routes: &[LeaseRoute]| {
        routes
            .iter()
            .filter(|r| r.sets.iter().any(|s| s.set == set))
            .cloned()
            .collect::<Vec<_>>()
    };
    let (mut to, all) = (HashMap::new(), holders(&run.routes.read()));
    for r in &all {
        run.open(&*dial, &mut to, r, &id, kind).await?
    }
    while let Some(m) = rx.recv().await? {
        let routes = run.routes.read().clone();
        let row_mode = ctx
            .lease
            .sets
            .iter()
            .any(|s| s.set == set && s.mode == SplitMode::Rows)
            || routes
                .iter()
                .any(|r| r.sets.iter().any(|s| s.set == set && (s.row_mode || s.after.is_some())));
        if row_mode && m.is_rows() && m.batch.num_rows() > 0 {
            let f = m.fragment.unwrap_or(FragmentRef::Id(0));
            let pos = positions(&m.batch);
            let roots = if m.batch.column_by_name("_parent").is_some() {
                strings(&m.batch, "_parent")
            } else {
                Vec::new()
            };
            let ids = strings(&m.batch, "_id");
            let mut by_dest: BTreeMap<String, (LeaseRoute, Vec<u32>)> = BTreeMap::new();
            for i in 0..m.batch.num_rows() {
                let root = roots
                    .get(i)
                    .cloned()
                    .flatten()
                    .or_else(|| ids.get(i).cloned().flatten())
                    .unwrap_or_default();
                let part = fg_core::partition_of(&root, p);
                if let Some(d) = route(&routes, &set, f, Some((part, &pos[i])), p) {
                    by_dest
                        .entry(d.node.clone())
                        .or_insert_with(|| (d.clone(), Vec::new()))
                        .1
                        .push(i as u32);
                }
            }
            let total = m.batch.num_rows();
            for (_, (d, rows_idx)) in by_dest {
                let sub = if rows_idx.len() == total {
                    m.clone()
                } else {
                    Msg {
                        batch: take_rows(&m.batch, &rows_idx)?,
                        kind: m.kind.clone(),
                        fragment: m.fragment,
                    }
                };
                if !ctx.is_me(&d) {
                    run.open(&*dial, &mut to, &d, &id, kind).await?;
                    to[&d.node].send(sub).await?;
                } else if let Some(Dest::Edge(tx)) = &local {
                    tx.send(sub).await?;
                } else if let Some(Dest::Inbox(i)) = &local {
                    i.deliver(&ctx.node, ctx.generation, Some(sub)).await?;
                }
            }
            continue;
        }
        let dests = match m.fragment {
            Some(f) if !row_mode => route(&routes, &set, f, None, p)
                .into_iter()
                .cloned()
                .collect(),
            _ => holders(&routes),
        };
        for d in dests {
            if !ctx.is_me(&d) {
                run.open(&*dial, &mut to, &d, &id, kind).await?;
                to[&d.node].send(m.clone()).await?;
            } else if let Some(Dest::Edge(tx)) = &local {
                tx.send(m.clone()).await?;
            } else if let Some(Dest::Inbox(i)) = &local {
                i.deliver(&ctx.node, ctx.generation, Some(m.clone()))
                    .await?;
            }
        }
    }
    if let Some(Dest::Inbox(i)) = &local {
        i.deliver(&ctx.node, ctx.generation, None).await?;
    }
    Ok(())
}

fn tag_input(mut m: Msg, table: &str) -> Msg {
    let mut meta = m.batch.schema().metadata().clone();
    meta.insert(META_INPUT.into(), table.to_string());
    let fields = m.batch.schema().fields().clone();
    if let Ok(b) = crate::execution::util::replace_schema(
        m.batch.clone(),
        Arc::new(arrow::datatypes::Schema::new_with_metadata(fields, meta)),
    ) {
        m.batch = b;
    }
    m
}

fn join_inputs(mut rxs: Vec<(String, Receiver)>, memory: &Budget) -> Receiver {
    if rxs.len() == 1 {
        return rxs.remove(0).1;
    }
    let (tx, rx) = edge(EdgeKind::Stored, memory);
    for (table, mut r) in rxs {
        let tx = tx.clone();
        tokio::spawn(async move {
            while let Some(m) = r.recv().await.transpose() {
                let Ok(m) = m.map_err(|e| tx.fail(e.text())) else {
                    return;
                };
                if tx.send(tag_input(m, &table)).await.is_err() {
                    return;
                }
            }
        });
    }
    rx
}

fn variant(
    ctx: &Arc<Ctx>,
    spec: &StageSpec,
    index: &GraphIndex<'_>,
    loops: &Loops,
    out: &Outlets,
) -> Result<Box<dyn Variant>> {
    let node = index.node(&spec.node);
    let v: Box<dyn Variant> = match &node.kind {
        NodeKind::Call {
            shape: Shape::Row, ..
        } => Box::new(RowOp::new(ctx, spec)?),
        NodeKind::Call {
            shape: Shape::RowStream,
            ..
        } if ctx.plan.loop_of(&spec.node).is_none() => {
            let params = stream_args(node).into_iter().map(|a| {
                let is_live = index.producers(&a.table).iter().any(|p| {
                    ctx.plan.listed.contains(p)
                        && !is_hit_skipped(index, &ctx.plan, &ctx.lease, index.node(p))
                }) || index.table(&a.table).is_ok_and(|t| {
                    t.columns.iter().any(|c| {
                        ctx.plan.listed.contains(&c.node)
                            && !is_hit_skipped(index, &ctx.plan, &ctx.lease, index.node(&c.node))
                    })
                }) || ctx.plan.live_tables.contains(&a.table);
                let source = if is_live {
                    Source::Live {
                        table: a.table.clone(),
                        log: ctx.live_log(&a.table),
                    }
                } else {
                    let version = ctx.lease.inputs.get(&a.table).map_or(0, |h| h.version);
                    Source::Fixed {
                        table: a.table,
                        version,
                    }
                };
                Param {
                    name: a.param,
                    source,
                    column: a.column,
                }
            });
            let feed = Arc::new(CallFeed::new(
                ctx.tables.clone(),
                params.collect(),
                Select::All,
                HashSet::new(),
            ));
            Box::new(RowOp::with_stream(ctx, spec, feed)?)
        }
        NodeKind::Call {
            shape: Shape::Expand,
            ..
        } => Box::new(ExpandOp::new(ctx, spec, out.clone())?),
        NodeKind::Call {
            shape: Shape::Actor,
            ..
        } => Box::new(ActorOp::new(
            ctx,
            spec,
            index,
            ctx.actors.clone(),
            out.clone(),
        )?),
        NodeKind::Call { .. } => Box::new(StreamOp::new(ctx, spec, index, loops, out.clone())?),
        NodeKind::View { sources, .. } if !sources.is_empty() => {
            Box::new(WritersOp::new(ctx, spec, index, out.clone())?)
        }
        NodeKind::View { .. } => Box::new(ViewOp::new(ctx, spec, index, out.clone())?),
        NodeKind::Of { .. } => Box::new(OfOp::new(ctx, spec, index, out.clone())?),
        NodeKind::Graph { .. } => {
            return Err(Error::Planning(format!(
                "node {} cannot run as a stage",
                spec.node
            )));
        }
    };
    Ok(v)
}

async fn send_all(
    readers: &[(Sender, Reads)],
    live: Option<&Arc<LiveLog>>,
    m: Msg,
) -> Result<()> {
    if let Some(log) = live {
        log.push(&m)?;
    }
    for (tx, _) in readers {
        tx.send(m.clone()).await?
    }
    Ok(())
}

struct FragCursor {
    fragment: FragmentRef,
    stream: lance::dataset::scanner::DatasetRecordBatchStream,
    batch: Option<RecordBatch>,
    pos: Vec<Vec<i64>>,
    at: usize,
    rows: u64,
    done: bool,
}

fn count_read(ctx: &Ctx, read_ops: &[String], n: u64) {
    if n == 0 {
        return;
    }
    for op in read_ops {
        ctx.count(
            op,
            Progress {
                read: n,
                ..Default::default()
            },
        );
    }
}

impl FragCursor {
    async fn refill(
        &mut self,
        ctx: &Ctx,
        set: &str,
        mode: SplitMode,
        pace: Option<&Arc<Pace>>,
        read_ops: &[String],
    ) -> Result<()> {
        self.batch = None;
        self.pos.clear();
        self.at = 0;
        while let Some(b) = self.stream.next().await {
            ctx.check_cancelled()?;
            let raw = b.map_err(Error::storage)?;
            count_read(ctx, read_ops, raw.num_rows() as u64);
            let (b, parts) = own_rows(ctx, set, raw, mode, pace.is_some())?;
            let b = match pace {
                Some(x) => x.hand_on_cancel(Some(ctx), &b, &parts).await?,
                None => Some(b),
            };
            let Some(b) = b.filter(|b| b.num_rows() > 0) else {
                continue;
            };
            self.pos = positions(&b);
            self.batch = Some(b);
            return Ok(());
        }
        self.done = true;
        Ok(())
    }
}

async fn read_input(
    ctx: Arc<Ctx>,
    set: String,
    table: String,
    readers: Vec<(Sender, Reads)>,
    read_ops: Vec<String>,
    live: Option<Arc<LiveLog>>,
    projected_cols: Option<Vec<String>>,
) -> Result<u64> {
    let cap = ctx.plan.cap(&table);
    if let Some(i) = ctx.lease.inputs.get(&table).and_then(|h| h.rows) {
        let mut batch = fg_protocol::ipc_decode(Buffer::from(ctx.body.get(i)?.to_vec()))?;
        if let Some(c) = cap
            && batch.num_rows() as u64 > c
        {
            batch = batch.slice(0, c as usize);
        }
        let n = batch.num_rows() as u64;
        count_read(&ctx, &read_ops, n);
        let mut frag = ctx
            .lease
            .sets
            .iter()
            .find(|s| s.set == set)
            .and_then(|s| s.fragments.get(&table))
            .and_then(|fs| fs.first())
            .copied()
            .map(FragmentRef::Id);
        if frag.is_none()
            && ctx
                .lease
                .inputs
                .get(&table)
                .is_some_and(|h| h.version > 0)
        {
            frag = ctx
                .open_input(&table)
                .await
                .ok()
                .and_then(|ds| ds.manifest().fragments.first().map(|f| FragmentRef::Id(f.id)));
        }
        send_all(&readers, live.as_ref(), Msg::rows(batch, true, frag)).await?;
        if let Some(fragment) = frag {
            send_all(
                &readers,
                None,
                Msg::marker(Kind::FragmentEnd { fragment, rows: n }, Some(fragment)),
            )
            .await?;
        }
        return Ok(n);
    }
    if ctx
        .lease
        .inputs
        .get(&table)
        .is_none_or(|h| h.version == 0)
        && fg_graph::APPENDED_TABLES.contains(&table.as_str())
    {
        return Ok(0);
    }
    let ds = ctx.open_input(&table).await?;
    let scan_proj: Option<Vec<String>> = projected_cols.map(|wanted| {
        let schema = ds.schema();
        let mut names = Vec::new();
        let mut add = |name: &str| {
            if schema.field(name).is_some() && !names.iter().any(|n| n == name) {
                names.push(name.to_string());
            }
        };
        add("_id");
        add("_pos");
        add("_parent");
        for c in &wanted {
            add(c);
            add(&format!("{FAILED}{c}"));
        }
        names
    });
    let leased = ctx.lease.sets.iter().find(|s| s.set == set);
    let mode = leased.map_or(SplitMode::Home, |s| s.mode);
    let pace = ctx.paces.lock().get(&(set.clone(), table.clone())).cloned();
    let ids: Vec<u64> = match leased.and_then(|s| s.fragments.get(&table)) {
        Some(fs) => fs.clone(),
        None => ds.manifest().fragments.iter().map(|f| f.id).collect(),
    };
    let groups: Vec<Vec<u64>> = if ids.len() <= 1 {
        ids.into_iter().map(|f| vec![f]).collect()
    } else {
        let mut bounds = pos_bounds(&ds, &ids).await?;
        bounds.sort_by(|a, b| a.1.cmp(&b.1));
        let mut groups: Vec<Vec<u64>> = Vec::new();
        let mut cur_end: Option<Vec<i64>> = None;
        for (f, first, last) in bounds {
            let overlaps =
                mode != SplitMode::Fragments && cur_end.as_ref().is_some_and(|hi| first <= *hi);
            if overlaps {
                groups.last_mut().expect("non-empty").push(f);
                if let Some(hi) = cur_end.as_mut()
                    && last > *hi
                {
                    *hi = last;
                }
            } else {
                groups.push(vec![f]);
                cur_end = Some(last);
            }
        }
        groups
    };
    let mut total = 0u64;
    'groups: for group in groups {
        if cap.is_some_and(|c| total >= c) {
            break;
        }
        if group.len() == 1 {
            let f = group[0];
            ctx.check_cancelled()?;
            let fragment = FragmentRef::Id(f);
            let part = fragment_partition(fragment, ctx.lease.partitions.max(1));
            let given =
                mode == SplitMode::Fragments && pace.as_ref().is_some_and(|x| !x.start_fragment(part));
            let Some(frag) = ds.get_fragment(f as usize).filter(|_| !given) else {
                continue;
            };
            let mut scan = ds.scan();
            if let Some(cols) = &scan_proj {
                scan.project(cols).map_err(Error::storage)?;
            }
            scan.with_fragments(vec![frag.metadata().clone()]);
            scan.scan_in_order(true);
            let frag_rows = frag.metadata().physical_rows.unwrap_or(0);
            let step = if mode == SplitMode::Rows && pace.is_some() {
                (frag_rows / 32).clamp(8, 4096)
            } else {
                usize::MAX
            };
            let (mut stream, mut rows) =
                (scan.try_into_stream().await.map_err(Error::storage)?, 0u64);
            let mut hit_cap = false;
            'scan: while let Some(b) = stream.next().await {
                ctx.check_cancelled()?;
                let raw = b.map_err(Error::storage)?;
                count_read(&ctx, &read_ops, raw.num_rows() as u64);
                let mut off = 0usize;
                while off < raw.num_rows() {
                    let len = (raw.num_rows() - off).min(step);
                    let chunk = if len == raw.num_rows() {
                        raw.clone()
                    } else {
                        raw.slice(off, len)
                    };
                    off += len;
                    let (b, parts) = own_rows(&ctx, &set, chunk, mode, pace.is_some())?;
                    if b.num_rows() == 0 {
                        continue;
                    }
                    let b = match &pace {
                        Some(x) => x.hand_on_cancel(Some(&ctx), &b, &parts).await?,
                        None => Some(b),
                    };
                    let Some(mut b) = b.filter(|b| b.num_rows() > 0) else {
                        continue;
                    };
                    if let Some(c) = cap {
                        let rem = c.saturating_sub(total + rows);
                        if rem == 0 {
                            hit_cap = true;
                            break 'scan;
                        }
                        if b.num_rows() as u64 > rem {
                            b = b.slice(0, rem as usize);
                            hit_cap = true;
                        }
                    }
                    rows += b.num_rows() as u64;
                    send_all(&readers, live.as_ref(), Msg::rows(b, true, Some(fragment))).await?;
                    if hit_cap {
                        break 'scan;
                    }
                }
            }
            total += rows;
            send_all(
                &readers,
                None,
                Msg::marker(Kind::FragmentEnd { fragment, rows }, Some(fragment)),
            )
            .await?;
            if hit_cap {
                break 'groups;
            }
            continue;
        }
        // Overlapping fragments: k-way merge in global `_pos` order preserving each fragment's id.
        let mut cursors = Vec::with_capacity(group.len());
        for f in group {
            ctx.check_cancelled()?;
            let Some(frag) = ds.get_fragment(f as usize) else {
                continue;
            };
            let mut scan = ds.scan();
            if let Some(cols) = &scan_proj {
                scan.project(cols).map_err(Error::storage)?;
            }
            scan.with_fragments(vec![frag.metadata().clone()]);
            scan.scan_in_order(true);
            let stream = scan.try_into_stream().await.map_err(Error::storage)?;
            let mut c = FragCursor {
                fragment: FragmentRef::Id(f),
                stream,
                batch: None,
                pos: Vec::new(),
                at: 0,
                rows: 0,
                done: false,
            };
            c.refill(&ctx, &set, mode, pace.as_ref(), &read_ops).await?;
            if c.done {
                send_all(
                    &readers,
                    None,
                    Msg::marker(
                        Kind::FragmentEnd {
                            fragment: c.fragment,
                            rows: 0,
                        },
                        Some(c.fragment),
                    ),
                )
                .await?;
            } else {
                cursors.push(c);
            }
        }
        loop {
            if cap.is_some_and(|c| total >= c) {
                for c in &mut cursors {
                    if !c.done {
                        c.done = true;
                        send_all(
                            &readers,
                            None,
                            Msg::marker(
                                Kind::FragmentEnd {
                                    fragment: c.fragment,
                                    rows: c.rows,
                                },
                                Some(c.fragment),
                            ),
                        )
                        .await?;
                    }
                }
                break 'groups;
            }
            let Some((best, _)) = cursors
                .iter()
                .enumerate()
                .filter(|(_, c)| c.batch.is_some())
                .min_by(|(_, a), (_, b)| a.pos[a.at].cmp(&b.pos[b.at]))
            else {
                break;
            };
            let next_other: Option<Vec<i64>> = cursors
                .iter()
                .enumerate()
                .filter(|(i, c)| *i != best && c.batch.is_some())
                .map(|(_, c)| &c.pos[c.at])
                .min()
                .cloned();
            let c = &mut cursors[best];
            let mut end = c.at + 1;
            while end < c.pos.len() && next_other.as_ref().is_none_or(|o| c.pos[end] <= *o) {
                end += 1;
            }
            if let Some(lim) = cap {
                let rem = lim.saturating_sub(total) as usize;
                end = end.min(c.at + rem);
            }
            let slice = c
                .batch
                .as_ref()
                .expect("checked")
                .slice(c.at, end - c.at);
            let n = slice.num_rows() as u64;
            c.rows += n;
            c.at = end;
            total += n;
            send_all(
                &readers,
                live.as_ref(),
                Msg::rows(slice, true, Some(c.fragment)),
            )
            .await?;
            if c.at >= c.pos.len() {
                c.refill(&ctx, &set, mode, pace.as_ref(), &read_ops).await?;
                if c.done {
                    send_all(
                        &readers,
                        None,
                        Msg::marker(
                            Kind::FragmentEnd {
                                fragment: c.fragment,
                                rows: c.rows,
                            },
                            Some(c.fragment),
                        ),
                    )
                    .await?;
                }
            }
        }
    }
    if let Some(x) = pace {
        x.state.lock().done = true
    }
    Ok(total)
}

/// Row mode: rows of this lease's partitions (the pace's when paced) after `after`, with their partitions.
fn own_rows(
    ctx: &Ctx,
    set: &str,
    b: RecordBatch,
    mode: SplitMode,
    paced: bool,
) -> Result<(RecordBatch, Vec<u32>)> {
    if mode != SplitMode::Rows {
        return Ok((b, Vec::new()));
    }
    let p = ctx.lease.partitions.max(1);
    let roots = if b.column_by_name("_parent").is_some() {
        strings(&b, "_parent")
    } else {
        Vec::new()
    };
    let ids = strings(&b, "_id");
    let root = |i: usize| {
        roots
            .get(i)
            .cloned()
            .flatten()
            .or_else(|| ids[i].clone())
            .unwrap_or_default()
    };
    let parts: Vec<u32> = (0..b.num_rows())
        .map(|i| fg_core::partition_of(&root(i), p))
        .collect();
    let (lo, hi, after) = ctx.own_range(set).unwrap_or((0, p - 1, None));
    let pos = positions(&b);
    let ok = |x: &u32, pos: &Vec<i64>| {
        (paced || (lo..=hi).contains(x)) && after.as_ref().is_none_or(|a| pos > a)
    };
    let keep: BooleanArray = parts
        .iter()
        .zip(&pos)
        .map(|(x, pos)| Some(ok(x, pos)))
        .collect();
    let kept = parts
        .iter()
        .zip(&pos)
        .filter(|(x, pos)| ok(*x, *pos))
        .map(|(x, _)| *x)
        .collect();
    Ok((
        filter_record_batch(&b, &keep).map_err(Error::storage)?,
        kept,
    ))
}

// plan gap: schema_version raises, `ReaderWaits` and `resume::Covering` are left to their owners.
async fn follow_notices(ctx: Arc<Ctx>, mut rx: broadcast::Receiver<Notice>) {
    let raise = |t: &str, version: u64| {
        ctx.versions_tx.send_modify(|v| {
            let e = v.entry(t.to_string()).or_insert(0);
            *e = (*e).max(version);
        })
    };
    loop {
        match rx.recv().await {
            Ok(n)
                if ctx.lease.inputs.contains_key(&n.0.table)
                    || ctx.lease.outputs.contains_key(&n.0.table)
                    || ctx.live.lock().contains_key(&n.0.table) =>
            {
                raise(&n.0.table, n.0.version);
                if let Some((_, sv)) = n.0.schema {
                    ctx.publisher.schema_changed(&n.0.table, sv)
                }
                let log = ctx.live.lock().get(&n.0.table).cloned();
                if let Some(log) = log {
                    log.committed(&n.0.ranges, n.0.version)
                }
            }
            Ok(_) => {}
            Err(broadcast::error::RecvError::Lagged(_)) => {
                for t in ctx.lease.inputs.keys() {
                    if let Ok((h, _)) = ctx.control.head(t, None).await {
                        raise(t, h.version)
                    }
                }
            }
            Err(broadcast::error::RecvError::Closed) => return,
        }
    }
}

fn blame(index: &GraphIndex<'_>, node: &str) -> String {
    match index.try_node(node) {
        _ if node.is_empty() => String::new(),
        Ok(n) => match &n.kind {
            NodeKind::Call { op, .. } => op.clone(),
            _ => index.table_of(node).unwrap_or(node).to_string(),
        },
        Err(_) => index
            .producers(node)
            .first()
            .map_or_else(|| node.to_string(), |p| blame(index, p)),
    }
}

// plan gap: `WireError` has no op field, so `op` is not carried.
fn wire_error(_op: &str, e: &Error) -> WireError {
    WireError::from(e)
}

fn is_hit_call(index: &GraphIndex<'_>, plan: &JobPlan, id: &str) -> bool {
    !plan.follow
        && plan.limit.is_none()
        && plan
            .calls
            .get(id)
            .is_some_and(|cp| cp.by.is_none() && cp.hits.contains(&0))
        && !index.op_of(id).is_some_and(|o| plan.refreshes(&o.name))
}

fn is_hit_skipped(
    index: &GraphIndex<'_>,
    plan: &JobPlan,
    lease: &LeaseSpec,
    node: &NodeSpec,
) -> bool {
    if is_hit_call(index, plan, &node.id) {
        return true;
    }
    if let NodeKind::Of { table, .. } = &node.kind {
        let prods = index.producers(table);
        if !prods.is_empty()
            && prods.iter().all(|p| is_hit_call(index, plan, p))
            && index
                .table_of(&node.id)
                .and_then(|t| lease.inputs.get(t))
                .is_some_and(|h| h.version > 0)
        {
            return true;
        }
    }
    false
}

// plan gap: no `inputs` field: every chain head of a table without a producer reads it from the store.
struct Wiring {
    set_of: BTreeMap<String, String>,
    producers: BTreeMap<String, Vec<String>>,
    consumers: BTreeMap<String, Vec<(String, Reads)>>,
    columns: BTreeMap<String, Vec<String>>,
}

impl Wiring {
    // plan gap: `skip_unread` (W2) is not folded in: `LeaseSpec.coverage` lists uncovered fragments, not cache hits.
    fn new(index: &GraphIndex<'_>, plan: &JobPlan, lease: &LeaseSpec) -> Result<Wiring> {
        let (set_of, producers, consumers, columns) = Default::default();
        let mut w = Wiring {
            set_of,
            producers,
            consumers,
            columns,
        };
        for (id, (stages, _)) in fg_graph::stage_sets(index.spec, plan, &lease.placement) {
            w.set_of.extend(stages.into_iter().map(|s| (s, id.clone())));
        }
        lease.sets.iter().for_each(|s| {
            w.set_of
                .extend(s.stages.iter().map(|x| (x.clone(), s.set.clone())))
        });
        let listed = |n: &&NodeSpec| {
            plan.listed.contains(&n.id)
                && !matches!(n.kind, NodeKind::Graph { .. })
                && !is_hit_skipped(index, plan, lease, n)
        };
        let listed: Vec<&NodeSpec> = index.spec.nodes.iter().filter(listed).collect();
        for n in &listed {
            match (&n.kind, index.table_of(&n.id)) {
                (
                    NodeKind::Call {
                        shape: Shape::Row | Shape::RowStream,
                        row_table,
                        ..
                    },
                    _,
                ) => {
                    let t = index
                        .column_of(&n.id)
                        .map(|(t, _)| t.to_string())
                        .or_else(|| row_table.clone());
                    let t = t.ok_or_else(|| {
                        Error::Planning(format!("column node {} has no table", n.id))
                    })?;
                    w.columns.entry(t).or_default().push(n.id.clone());
                }
                (
                    NodeKind::Call {
                        shape: Shape::Actor,
                        ..
                    },
                    _,
                )
                | (_, None) => {}
                (_, Some(t)) => w
                    .producers
                    .entry(t.to_string())
                    .or_default()
                    .push(n.id.clone()),
            }
        }
        // Topologically order each table's column chain so producers run before consumers
        // (unnamed / chained columns can appear in reverse order in GraphSpec.nodes).
        for (t, chain) in w.columns.iter_mut() {
            if chain.len() <= 1 {
                continue;
            }
            let by_col: HashMap<&str, usize> = chain
                .iter()
                .enumerate()
                .filter_map(|(i, id)| Some((index.column_of(id)?.1, i)))
                .collect();
            let n = chain.len();
            let mut deps: Vec<Vec<usize>> = vec![Vec::new(); n];
            let mut indeg = vec![0usize; n];
            for (i, id) in chain.iter().enumerate() {
                for input in index.inputs(id) {
                    if input.table != *t {
                        continue;
                    }
                    for col in &input.columns {
                        if let Some(&p) = by_col.get(col.as_str())
                            && p != i
                            && !deps[p].contains(&i)
                        {
                            deps[p].push(i);
                            indeg[i] += 1;
                        }
                    }
                }
            }
            let mut ready: Vec<usize> = (0..n).filter(|&i| indeg[i] == 0).collect();
            let mut ordered = Vec::with_capacity(n);
            while !ready.is_empty() {
                let u = ready.remove(0);
                ordered.push(chain[u].clone());
                for &v in &deps[u] {
                    indeg[v] -= 1;
                    if indeg[v] == 0 {
                        ready.push(v);
                    }
                }
            }
            if ordered.len() == n {
                *chain = ordered;
            }
        }
        w.producers
            .values_mut()
            .for_each(|ps| ps.sort_by_key(|p| index.writer_of(p).map_or(0, |(_, r)| r)));
        if let Some(t) = w
            .producers
            .keys()
            .find(|t| index.producers(t).iter().any(|p| !plan.listed.contains(p)))
        {
            return Err(Error::Planning(format!("{t} has an unlisted producer")));
        }
        for n in &listed {
            let is_by = index.op_of(&n.id).is_some_and(|o| o.options.by.is_some());
            let is_writers =
                matches!(&n.kind, NodeKind::View { sources, .. } if !sources.is_empty());
            for input in index.inputs(&n.id) {
                let t = &input.table;
                let live = w.producers.contains_key(t)
                    || w.columns.contains_key(t)
                    || plan.live_tables.contains(t)
                    || (plan.follow && fg_graph::APPENDED_TABLES.contains(&t.as_str()));
                let edge = match input.kind {
                    InputKind::Rows | InputKind::Of => true,
                    InputKind::Stream => live || is_by,
                    InputKind::Sql => live || is_writers,
                    InputKind::Value => false,
                };
                let in_chain = w.columns.get(t).is_some_and(|c| c.contains(&n.id));
                let c = w.consumers.entry(t.clone()).or_default();
                if edge
                    && (index.has_table(t) || fg_graph::APPENDED_TABLES.contains(&t.as_str()))
                    && !in_chain
                    && !c.iter().any(|(x, _)| *x == n.id)
                {
                    c.push((n.id.clone(), Reads::of(n, t)));
                }
            }
            if plan.follow
                && let NodeKind::View { inputs, .. } = &n.kind
            {
                for t in inputs
                    .iter()
                    .filter(|t| fg_graph::APPENDED_TABLES.contains(&t.as_str()))
                {
                    let c = w.consumers.entry(t.clone()).or_default();
                    if !c.iter().any(|(x, _)| *x == n.id) {
                        c.push((n.id.clone(), Reads::of(n, t)));
                    }
                }
            }
        }
        Ok(w)
    }

    fn edges(&self) -> Vec<(String, Option<String>, String)> {
        let mut out = Vec::new();
        for t in self
            .columns
            .keys()
            .chain(self.consumers.keys())
            .collect::<BTreeSet<_>>()
        {
            let chain = self.columns.get(t).cloned().unwrap_or_default();
            let sinks: Vec<String> = self
                .consumers
                .get(t)
                .into_iter()
                .flatten()
                .map(|(n, _)| n.clone())
                .collect();
            let heads = if chain.is_empty() {
                sinks.clone()
            } else {
                vec![chain[0].clone()]
            };
            let ups: Vec<Option<String>> = self
                .producers
                .get(t)
                .map_or(vec![None], |ps| ps.iter().cloned().map(Some).collect());
            out.extend(
                heads
                    .iter()
                    .flat_map(|r| ups.iter().map(move |u| (t.clone(), u.clone(), r.clone()))),
            );
            out.extend(
                chain
                    .windows(2)
                    .map(|w| (t.clone(), Some(w[0].clone()), w[1].clone())),
            );
            out.extend(chain.last().into_iter().flat_map(|l| {
                sinks
                    .iter()
                    .map(move |s| (t.clone(), Some(l.clone()), s.clone()))
            }));
        }
        out
    }

    fn spec(&self, index: &GraphIndex<'_>, plan: &JobPlan, node: &str) -> StageSpec {
        let op = index.op_of(node).map(|o| Arc::new(o.clone()));
        // plan gap: views and `.of` have no `Shape`; they get `Row`, which their variants ignore.
        let shape = index.shape(node).unwrap_or(Shape::Row);
        let is_of = |x: &NodeSpec, t: &str| {
            plan.listed.contains(&x.id)
                && matches!(&x.kind, NodeKind::Of { table, .. } if table == t)
        };
        let output = match (
            &index.node(node).kind,
            index.column_of(node),
            index.table_of(node),
        ) {
            (
                NodeKind::Call {
                    shape: Shape::Row | Shape::RowStream,
                    ..
                },
                Some((t, c)),
                _,
            ) => Output::Column {
                table: t.to_string(),
                column: c.to_string(),
                stored: index.stored(node),
            },
            (
                NodeKind::Call {
                    shape: Shape::Row | Shape::RowStream | Shape::Reduce | Shape::Value,
                    ..
                },
                _,
                _,
            ) => Output::None,
            (NodeKind::View { store: false, .. }, _, Some(t)) => Output::Unstored(t.to_string()),
            (_, _, Some(t)) if index.spec.nodes.iter().any(|x| is_of(x, t)) => {
                Output::Yields(t.to_string())
            }
            (_, _, Some(t)) => Output::Table(t.to_string()),
            _ => Output::None,
        };
        let reads = |t: &&String| {
            self.consumers
                .get(*t)
                .is_some_and(|cs| cs.iter().any(|(c, _)| c == node))
                || self
                    .columns
                    .get(*t)
                    .is_some_and(|cs| cs.iter().any(|c| c == node))
        };
        let inputs = self
            .consumers
            .keys()
            .chain(self.columns.keys())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter(reads);
        StageSpec {
            node: node.to_string(),
            op,
            shape,
            output,
            inputs: inputs.cloned().collect(),
        }
    }

    fn reads_in_order(&self, index: &GraphIndex<'_>, node: &str, t: &str) -> bool {
        let mut seen = BTreeSet::new();
        self.reads_in_order_inner(index, node, t, &mut seen)
    }

    fn reads_in_order_inner(
        &self,
        index: &GraphIndex<'_>,
        node: &str,
        t: &str,
        seen: &mut BTreeSet<(String, String)>,
    ) -> bool {
        if !seen.insert((node.to_string(), t.to_string())) {
            return false;
        }
        let n = index.node(node);
        if stream_args(n).iter().any(|a| a.table == t) {
            return true;
        }
        // A column stage on `t` must preserve `_pos` order whenever any downstream consumer of `t`
        // reads `t` in order (otherwise out-of-order batches reach an ordered `Inbox` and get dropped).
        if self
            .columns
            .get(t)
            .is_some_and(|chain| chain.iter().any(|c| c == node))
            && self.consumers.get(t).is_some_and(|cs| {
                cs.iter()
                    .any(|(c, _)| c != node && self.reads_in_order_inner(index, c, t, seen))
            })
        {
            return true;
        }
        if let Some(out) = index.table_of(node) {
            if self.consumers.get(out).is_some_and(|cs| {
                cs.iter()
                    .any(|(c, _)| c != node && self.reads_in_order_inner(index, c, out, seen))
            }) {
                return true;
            }
            if self.columns.get(out).is_some_and(|chain| {
                chain
                    .iter()
                    .any(|c| c != node && self.reads_in_order_inner(index, c, out, seen))
            }) {
                return true;
            }
        }
        false
    }

    fn kind(&self, index: &GraphIndex<'_>, node: &str) -> EdgeKind {
        if index.stored(node) {
            EdgeKind::Stored
        } else {
            EdgeKind::Bounded
        }
    }
}

pub struct Ctx {
    pub job: String,
    pub generation: u64,
    pub plan: Arc<JobPlan>,
    pub lease: Arc<LeaseSpec>,
    pub tables: Arc<Tables>,
    pub sql: Arc<SqlEngine>,
    pub workers: Arc<dyn WorkerPool>,
    pub control: Arc<dyn ControlPlane>,
    pub config: Config,
    pub memory: Budget,
    pub publisher: NodePublisher,
    pub cells: CellWriters,
    pub cancelled: watch::Receiver<bool>,
    pub body: Arc<Body>,
    pub graph: Arc<GraphSpec>,
    pub routes: Routes,
    pub node: String,
    pub actors: Arc<Actors>,
    pub versions: watch::Receiver<BTreeMap<String, u64>>,
    pub(crate) live: Mutex<HashMap<String, Arc<LiveLog>>>,
    op_caches: Mutex<HashMap<String, Arc<OpCache>>>,
    values: Mutex<HashMap<String, watch::Sender<Option<std::result::Result<Key, String>>>>>,
    totals: Mutex<BTreeMap<String, Progress>>,
    totals_changed: Notify,
    // plan gap: not in the signature: the `versions` sender, `value`'s `Blobs`, the paces per (set, table).
    versions_tx: watch::Sender<BTreeMap<String, u64>>,
    blobs: OnceLock<Arc<Blobs>>,
    paces: Mutex<HashMap<(String, String), Arc<Pace>>>,
}

/// `blobs.lance` rows of blobs a worker of the lease made, as the lease's own publish
/// (spec 7.13, `Trigger::BlobPack`).
// plan gap: the pack name is read from the rows' `pack` column.
pub(crate) fn publish_blobs(publisher: &NodePublisher, rows: RecordBatch) {
    if rows.column_by_name("bytes").is_some() {
        publisher.add_inline_blobs(rows);
        return;
    }
    let pack = strings(&rows, "pack")
        .into_iter()
        .flatten()
        .next()
        .unwrap_or_default();
    publisher.add_blobs(rows, pack);
}

impl Ctx {
    /// The lease's `Blobs` over its store (made once).
    pub(crate) fn blobs(&self) -> Arc<Blobs> {
        self.blobs
            .get_or_init(|| Arc::new(Blobs::new(self.tables.store().clone(), None)))
            .clone()
    }

    pub fn check_cancelled(&self) -> Result<()> {
        if *self.cancelled.borrow() {
            Err(Error::Cancelled)
        } else {
            Ok(())
        }
    }

    pub async fn cancelled(&self) {
        if self.cancelled.clone().wait_for(|c| *c).await.is_err() {
            std::future::pending::<()>().await
        }
    }

    pub fn recipe(&self, table: &str, column: &str) -> Option<&str> {
        self.plan.recipe(table, column)
    }

    pub fn refresh(&self, op: &str) -> bool {
        self.plan.refreshes(op)
    }

    pub async fn open_input(&self, table: &str) -> Result<Dataset> {
        let head = self.lease.inputs.get(table);
        let head =
            head.ok_or_else(|| Error::NotFound(format!("{table} is not an input of this lease")))?;
        self.tables.open(table, head, &self.body).await
    }

    pub fn op_cache(&self, op: &str) -> Result<Arc<OpCache>> {
        if let Some(c) = self.op_caches.lock().get(op) {
            return Ok(c.clone());
        }
        let head = self
            .lease
            .caches
            .get(op)
            .ok_or_else(|| Error::NotFound(format!("no cache head of op {op}")))?;
        let cache = Arc::new(OpCache::open(
            self.tables.store(),
            &format!("cache:{op}"),
            head,
            &self.body,
        )?);
        Ok(self
            .op_caches
            .lock()
            .entry(op.to_string())
            .or_insert(cache)
            .clone())
    }

    /// A Value node's value (one row, column `value`) and its result-blob hash.
    pub async fn value(&self, node: &str) -> Result<(Key, RecordBatch)> {
        let hash = match self.lease.values.get(node) {
            Some(k) => *k,
            None if self.set_of(node).is_some() => {
                let mut rx = self
                    .values
                    .lock()
                    .entry(node.to_string())
                    .or_insert_with(|| watch::channel(None).0)
                    .subscribe();
                let got = tokio::select! {
                    r = rx.wait_for(|v| v.is_some()) => r.map_err(|_| Error::Cancelled)?.clone(),
                    _ = self.cancelled() => return Err(Error::Cancelled),
                };
                got.and_then(|r| r.ok()).ok_or_else(|| {
                    Error::Planning(format!("the call producing the Value of {node} failed"))
                })?
            }
            None if self.plan.listed.contains(node) => {
                // Producer runs on another node in this job: wait for its committed value blob.
                let mut notices = self.control.committed();
                let mut rx = self
                    .values
                    .lock()
                    .entry(node.to_string())
                    .or_insert_with(|| watch::channel(None).0)
                    .subscribe();
                let op = match self.graph.node(node).map(|n| &n.kind) {
                    Some(NodeKind::Call { op, .. }) => op.clone(),
                    _ => node.to_string(),
                };
                loop {
                    if let Some(res) = rx.borrow().clone() {
                        break res.map_err(|_| {
                            Error::Planning(format!("the call producing the Value of {node} failed"))
                        })?;
                    }
                    if let Some(k) = self.control.job_call_blob(&self.job, &op).await? {
                        break k;
                    }
                    if let Ok((head, body)) = self.control.head("fg.calls", None).await
                        && head.version > 0
                        && let Ok(ds) = self.tables.open("fg.calls", &head, &body).await
                        && let Ok(Some(k)) = find_value_blob(&ds, &self.job, &op).await
                    {
                        break k;
                    }
                    tokio::select! {
                        _ = self.cancelled() => return Err(Error::Cancelled),
                        _ = rx.changed() => {}
                        _ = notices.recv() => {}
                        _ = tokio::time::sleep(Duration::from_millis(200)) => {}
                    }
                }
            }
            None => {
                let op = match self.graph.node(node).map(|n| &n.kind) {
                    Some(NodeKind::Call { op, .. }) => op.as_str(),
                    _ => node,
                };
                return Err(Error::Planning(format!(
                    "the Value of op {op} has never been computed: list the call that produces it"
                )));
            }
        };
        let blobs = self.blobs();
        if blobs.path(&hash).await.is_err() {
            self.workers.fetch_blobs("", &blobs, &[hash]).await?
        }
        let bytes = tokio::fs::read(blobs.path(&hash).await?).await?;
        Ok((hash, fg_protocol::ipc_decode(Buffer::from(bytes))?))
    }

    pub fn value_ready(&self, node: &str, blob: std::result::Result<Key, String>) {
        self.values
            .lock()
            .entry(node.to_string())
            .or_insert_with(|| watch::channel(None).0)
            .send_replace(Some(blob));
    }

    pub fn live_log(&self, table: &str) -> Arc<LiveLog> {
        self.live
            .lock()
            .entry(table.to_string())
            .or_insert_with(|| Arc::new(LiveLog::new(table, &self.memory)))
            .clone()
    }

    pub fn count(&self, op: &str, delta: Progress) {
        for o in if op.is_empty() {
            vec![""]
        } else {
            vec![op, ""]
        } {
            let total = {
                let mut t = self.totals.lock();
                let e = t.entry(o.to_string()).or_default();
                *e += delta.clone();
                e.clone()
            };
            self.control.progress(&self.job, self.generation, o, total);
        }
        self.totals_changed.notify_waiters();
    }

    pub(crate) fn processed(&self, op: &str) -> u64 {
        self.totals
            .lock()
            .get(op)
            .map_or(0, |p| p.done + p.cached + p.failed)
    }

    pub(crate) fn totals_notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.totals_changed.notified()
    }

    pub(crate) fn paces_of(&self, set: &str) -> Vec<Arc<Pace>> {
        self.paces
            .lock()
            .iter()
            .filter(|((s, _), _)| s == set)
            .map(|(_, p)| p.clone())
            .collect()
    }

    pub(crate) fn set_of(&self, stage: &str) -> Option<&str> {
        self.lease
            .sets
            .iter()
            .find(|s| s.stages.iter().any(|x| x == stage))
            .map(|s| s.set.as_str())
    }

    fn is_me(&self, r: &LeaseRoute) -> bool {
        r.node == self.node && r.generation == self.generation
    }

    pub(crate) fn own_range(&self, set: &str) -> Option<(u32, u32, Option<Vec<i64>>)> {
        let routes = self.routes.read();
        let s = routes
            .iter()
            .find(|r| self.is_me(r))?
            .sets
            .iter()
            .find(|s| s.set == set)?;
        Some((s.lo, s.hi, s.after.clone()))
    }
}

/// Producers whose concurrent buckets or writer arms emit disjoint `_pos` ranges in arrival
/// order rather than globally monotonic `_pos` order on a single peer edge.
fn emits_unordered(index: &GraphIndex<'_>, id: &str) -> bool {
    let Ok(n) = index.try_node(id) else {
        return false;
    };
    match &n.kind {
        NodeKind::Call { op, .. } => index.op(op).is_ok_and(|o| o.options.by.is_some()),
        NodeKind::View { sources, .. } => !sources.is_empty(),
        NodeKind::Of { table, .. } => index
            .producers(table)
            .iter()
            .any(|p| emits_unordered(index, p)),
        _ => false,
    }
}

async fn find_value_blob(ds: &lance::Dataset, job: &str, op: &str) -> Result<Option<Key>> {
    let filter = format!(
        "job = {} AND op = {} AND status = 'succeeded'",
        quote(job),
        quote(op)
    );
    let mut scan = ds.scan();
    scan.filter(&filter).map_err(Error::storage)?;
    let mut stream = scan.try_into_stream().await.map_err(Error::storage)?;
    let mut found = None;
    while let Some(b) = stream.next().await {
        let b = b.map_err(Error::storage)?;
        for col_name in ["result_blob", "cursor"] {
            if b.column_by_name(col_name).is_some() {
                for s in strings(&b, col_name).into_iter().flatten() {
                    if let Some(k) = Key::from_hex(&s) {
                        found = Some(k);
                    }
                }
            }
        }
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array};

    use super::*;

    fn batch(n: i64) -> RecordBatch {
        let pos = fg_store::tables::columns::pos_array((0..n).map(|i| vec![i]));
        RecordBatch::try_from_iter([
            ("_pos", pos),
            (
                "x",
                Arc::new(Int64Array::from((0..n).collect::<Vec<_>>())) as ArrayRef,
            ),
        ])
        .unwrap()
    }

    #[test]
    fn fragment_mode_gives_only_all_unread_upper_partitions() {
        // Partitions 0..=7, two fragments each.
        let parts: Vec<u32> = (0..8).flat_map(|p| [p, p]).collect();
        let pace = Pace::new(SplitMode::Fragments, (0, 7), &parts);
        assert!(pace.start_fragment(6));
        // 7 is all unread, 6 was begun: only [7, 7] can go.
        assert_eq!(pace.give(5), Some(((7, 7), None)));
        assert!(!pace.start_fragment(7), "a given partition is not read");
        assert_eq!(pace.unread(), 13);
    }

    #[tokio::test]
    async fn row_mode_gives_the_upper_half_after_the_last_handed_on_row() {
        let pace = Pace::new(SplitMode::Rows, (0, 9), &[]);
        let b = batch(3);
        assert!(pace.hand_on(&b, &[1, 2, 3]).await.is_some());
        assert_eq!(pace.give(1), Some(((5, 9), Some(vec![2]))));
        // Rows of the given partitions are not handed on any more.
        let left = pace.hand_on(&b, &[6, 7, 1]).await.unwrap();
        assert_eq!(left.num_rows(), 1);
    }

    #[tokio::test]
    async fn the_reader_hands_rows_on_only_against_asks() {
        let pace = Arc::new(Pace::new(SplitMode::Rows, (0, 9), &[]));
        pace.ask("s", 1);
        assert!(pace.hand_on(&batch(1), &[0]).await.is_some());
        let p = pace.clone();
        let waiting = tokio::spawn(async move { p.hand_on(&batch(1), &[0]).await.is_some() });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert!(!waiting.is_finished(), "no ask left: the reader waits");
        pace.ask("s", 1);
        assert!(waiting.await.unwrap());
    }

    #[tokio::test]
    async fn filtered_empty_chunks_do_not_consume_asks() {
        let pace = Pace::new(SplitMode::Rows, (0, 9), &[]);
        pace.ask("s", 1);
        // Shrink before any row is handed on: stays in row mode with empty `after`.
        assert_eq!(pace.give(1), Some(((5, 9), Some(vec![]))));
        // Repeated out-of-range chunks must not leak asks.
        for _ in 0..16 {
            assert!(pace.hand_on(&batch(2), &[6, 7]).await.is_none());
        }
        assert!(pace.hand_on(&batch(1), &[2]).await.is_some());
    }
}
