//! Coordinator role: planning, leases, commit rounds, edits, jobs, fences, notices, and control RPCs.

#![recursion_limit = "256"] // futures over lance reads nest deeper than 128 levels
#[cfg(debug_assertions)]
extern crate fg_deps_dylib;

mod admin;
pub use admin::{seal_key_file, sealing_key};
pub mod blocks;
mod cache_admin;
mod cache_summary;
mod chains;
mod control;
mod edges;
pub mod edits;
mod facts;
mod fence;
mod groups;
mod indexes;
pub mod intake;
pub mod jobs;
mod leases;
mod literal;
mod metrics;
mod options;
mod pipeline;
mod placement;
mod preflight;
mod resume;
pub mod round;
mod rows;
mod server;
pub use server::serve;
mod blobs;
pub mod catalog;
mod catalog_ops;
mod catalog_put;
mod frag_cache;
mod gc;
mod scan;
mod sql_srv;
mod sql_tbl;
mod stage;
mod sys_tbl;
mod system;
mod tables;
pub mod validate;
mod values;

pub use catalog::Catalog;
pub use sql_srv::Fleet;

use arrow_array::RecordBatch;
use blocks::Blocks;
use fence::Why;
use fg_model::Result;
use fg_model::ids::{GenId, JobId, Key, TableId};
use fg_model::record::JobState;
use fg_model::wire::{Ended, ErrorKind, Notice, Outcome, Reply, Rpc};
use fg_store::objstore::Store;
use intake::Intake;
pub use jobs::ControlError;
use jobs::{Count, Event, Jobs};
use pipeline::Locks;
use round::{Flight, Trigger};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, broadcast};

const NOTICES: usize = 256;

#[derive(Clone, Debug)]
pub struct Config {
    pub commit_interval: Duration,
    pub window: u64,
    pub beat: Duration,
    pub lease_ttl: Duration,
}

#[derive(Debug)]
pub struct ControlAnswer {
    pub reply: Reply,
    pub rows: Vec<RecordBatch>,
}

pub(crate) struct Run {
    record: fg_model::record::Job,
    counts: BTreeMap<String, Count>,
    open: usize,
    ops: BTreeMap<String, String>,
    since: Instant,
    meters: BTreeMap<String, metrics::Meter>,
    restarts: u32,
    edges: edges::Edges,
    again: Option<Again>,
    stale: bool,
}

impl Run {
    pub(crate) fn new(
        record: fg_model::record::Job,
        open: usize,
        counts: BTreeMap<String, Count>,
        ops: BTreeMap<String, String>,
        edges: edges::Edges,
        again: Option<Again>,
    ) -> Self {
        let (since, meters, restarts, stale) = (Instant::now(), BTreeMap::new(), 0, false);
        Self { record, counts, open, ops, since, meters, restarts, edges, again, stale }
    }
}

type Again = (Arc<fg_model::rpc::Submit>, Vec<(TableId, u64)>, BTreeSet<jobs::TargetKey>);
pub(crate) type Carried = (String, Vec<u8>, BTreeSet<u64>, rows::Pack);

pub(crate) struct Shared {
    store: Store,
    catalog: Catalog,
    blocks: Blocks,
    jobs: Jobs,
    intake: Mutex<Intake>,
    flight: Mutex<Flight>,
    runs: Mutex<HashMap<JobId, Run>>,
    due: Mutex<BTreeSet<TableId>>,
    appends: Mutex<HashMap<String, u64>>,
    claims: Mutex<HashMap<(TableId, String), (JobId, Key)>>,
    writers: Mutex<HashMap<GenId, JobId>>,
    locks: Locks,
    links: pipeline::Links,
    fleet: Mutex<leases::Fleet>,
    notices: broadcast::Sender<Notice>,
    facts: facts::HeadCache,
    asked: Mutex<Option<Trigger>>,
    wake: Arc<Notify>,
    hellos: Notify,
    node_gcs: Mutex<HashMap<u64, tokio::sync::oneshot::Sender<String>>>,
    projects: OnceLock<Arc<dyn Fleet>>,
    closed: AtomicBool,
    started: AtomicU64,
    ended: AtomicU64,
    round: AtomicU64,
    config: Config,
    key: OnceLock<[u8; 32]>,
    blobs: Mutex<HashMap<String, [u8; 16]>>,
    carried: Mutex<VecDeque<Carried>>,
    manifests: Mutex<VecDeque<(TableId, u64, fg_model::lease::Base64)>>,
}

#[derive(Clone)]
pub struct Coordinator(Arc<Shared>);

impl Coordinator {
    pub fn set_key(&self, key: [u8; 32]) -> Result<()> {
        self.0.key.set(key).map_err(|_| fg_model::Error::Invalid("the sealing key is already set".into()))
    }

    /// Starts the coordinator over a store and catalog, failing unfinished jobs from prior hosts.
    pub async fn open(store: Store, catalog: Catalog, config: Config) -> Result<Coordinator> {
        catalog.fail_unfinished().await?;
        gc::placement::load(&store, &catalog).await?;
        let blocks = Blocks::new(catalog.clone());
        let s = Arc::new(Shared {
            store,
            catalog,
            blocks,
            jobs: Default::default(),
            intake: Default::default(),
            flight: Default::default(),
            runs: Default::default(),
            due: Default::default(),
            appends: Default::default(),
            claims: Default::default(),
            writers: Default::default(),
            locks: Default::default(),
            links: Default::default(),
            fleet: Default::default(),
            notices: broadcast::channel(NOTICES).0,
            facts: Default::default(),
            asked: Default::default(),
            wake: Default::default(),
            hellos: Notify::new(),
            node_gcs: Default::default(),
            projects: OnceLock::new(),
            closed: AtomicBool::new(false),
            started: AtomicU64::new(0),
            ended: AtomicU64::new(0),
            round: AtomicU64::new(0),
            config,
            key: OnceLock::new(),
            blobs: Default::default(),
            carried: Default::default(),
            manifests: Default::default(),
        });
        tokio::spawn(rounds(Arc::downgrade(&s), s.wake.clone()));
        tokio::spawn(watch(Arc::downgrade(&s)));
        Ok(Coordinator(s))
    }

    pub async fn control(&self, rpc: Rpc, rows: Vec<RecordBatch>) -> Result<ControlAnswer, ControlError> {
        system::control(&self.0, rpc, rows).await
    }

    pub async fn wait(&self, job: JobId) -> Result<JobState> {
        Ok(self.0.status(job, control::Wait::End).await?.0)
    }

    pub fn set_projects(&self, projects: Arc<dyn Fleet>) {
        let _ = self.0.projects.set(projects);
    }

    pub async fn hellos(&self, n: usize, deadline: tokio::time::Instant) {
        loop {
            let hello = self.0.hellos.notified();
            if self.0.fleet.lock().unwrap().capacities().len() >= n {
                return;
            }
            if tokio::time::timeout_at(deadline, hello).await.is_err() {
                return;
            }
        }
    }

    pub async fn shutdown(self) -> Result<()> {
        let s = self.0;
        s.closed.store(true, Relaxed);
        s.wake.notify_one();
        blocks::flush(&s).await?;
        let gens = s.fleet.lock().unwrap().gens();
        for g in gens {
            s.fence(g, Why::Cancel).await;
        }
        Ok(())
    }

    pub async fn cancel(&self, job: JobId) {
        self.0.stop(job, Event::Cancel).await;
    }
}

async fn rounds(s: Weak<Shared>, wake: Arc<Notify>) {
    let next = |i: Duration| Instant::now() + fg_model::part::till_tick(i, i / 4);
    let mut at = s.upgrade().map_or_else(Instant::now, |s| next(s.config.commit_interval));
    loop {
        let Some(s) = s.upgrade().filter(|s| !s.closed.load(Relaxed)) else { return };
        let asked = s.asked.lock().unwrap().take();
        let (interval, wait) = (s.config.commit_interval, at.saturating_duration_since(Instant::now()));
        if round::due(asked, interval.saturating_sub(wait), interval).is_some() {
            at = next(interval);
            tokio::spawn(async move { round::run(&s).await });
            continue;
        }
        drop(s);
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = wake.notified() => {}
        }
    }
}

async fn watch(s: Weak<Shared>) {
    let mut tick = tokio::time::interval(s.upgrade().map_or(Duration::from_secs(1), |s| s.config.beat));
    loop {
        tick.tick().await;
        let Some(s) = s.upgrade().filter(|s| !s.closed.load(Relaxed)) else { return };
        let lost = s.fleet.lock().unwrap().silence(Instant::now(), s.config.lease_ttl);
        let _ = metrics::list_nodes(&s).await;
        let _ = metrics::list_workers(&s).await;
        let _ = blocks::flush_old(&s).await;
        for g in &lost {
            s.fence(*g, Why::Lost).await;
        }
        if !lost.is_empty() {
            s.kick(Trigger::Now);
        }
    }
}

impl Shared {
    pub(crate) fn kick(&self, why: Trigger) {
        self.asked.lock().unwrap().get_or_insert(why);
        self.wake.notify_one();
    }

    pub(crate) async fn ended(&self, Ended { generation, last, outcome }: Ended) {
        match &outcome {
            Outcome::Failed(f) if f.kind == ErrorKind::Gone => {
                return self.fence(generation, Why::Lost).await;
            }
            Outcome::Failed(f) if self.rank_failed(generation, f).await => return,
            _ => {}
        }
        let (job, fenced) = {
            let mut intake = self.intake.lock().unwrap();
            intake.end(generation, last.into_iter().collect());
            (intake.job(generation), intake.fenced(generation))
        };
        match (outcome, job) {
            (Outcome::Failed(f), Some(job)) if !fenced => self.fail_gen(job, generation, &f.message).await,
            _ => self.kick(Trigger::JobEnd),
        }
    }

    pub(crate) async fn refill(&self, generation: GenId) -> Range<u64> {
        let Some(mut grant) = self.intake.lock().unwrap().grant(generation).cloned() else { return 0..0 };
        let ids = self.blocks.ids(&mut grant).await;
        let mut intake = self.intake.lock().unwrap();
        match ids {
            Ok(ids) => {
                intake.refilled(generation, ids.clone());
                ids
            }
            Err(_) => {
                intake.unask(generation);
                0..0
            }
        }
    }

    pub(crate) async fn end_drained(self: &Arc<Self>) {
        let drained = self.intake.lock().unwrap().drained();
        let mut tables = BTreeSet::new();
        for (g, job, published) in drained {
            tables.extend(published);
            tables.extend(self.fleet.lock().unwrap().leases.get(&g).map(|h| h.lease.table));
            self.release(g).await;
            let counts = {
                let mut runs = self.runs.lock().unwrap();
                let Some(run) = runs.get_mut(&job) else { continue };
                run.open -= 1;
                (run.open == 0).then(|| run.counts.values().copied().collect())
            };
            if let Some(counts) = counts
                && !self.caught_up(job).await
            {
                self.finish(job, Event::End(counts)).await;
            }
        }
        if !tables.is_empty() {
            self.due.lock().unwrap().extend(tables);
            self.kick(Trigger::Now);
        }
    }

    pub(crate) async fn place(&self, name: &str, location: Option<&str>) -> Result<()> {
        let Some(location) = location else { return Ok(()) };
        let t = match self.catalog.table_id(name).await? {
            None => {
                gc::placement::open(location).await?;
                self.blocks.table(name, fg_model::record::TableKind::Editable).await?
            }
            Some(t) if gc::placement::placed(&self.catalog, t).await?.as_deref() == Some(location) => {
                return Ok(());
            }
            Some(_) => self.idle(name).await?,
        };
        let _lock = self.locks.lock([t]).await;
        gc::placement::place(&self.store, &self.catalog, t, location).await
    }
}

pub(crate) fn op_spec(n: &fg_logic::ir::Node) -> Option<&fg_logic::ir::OpSpec> {
    use fg_logic::ir::Node;
    match n {
        Node::Column { op, .. } | Node::Value { op, .. } | Node::Rows { op, .. } | Node::Actor { op, .. } => {
            Some(op)
        }
        Node::Writer { .. } | Node::View { .. } => None,
    }
}
