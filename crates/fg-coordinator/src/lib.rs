//! Coordinator role: planning, leases with blocks and id blocks, commit rounds, edits, jobs,
//! fences, notices and the one control handler that local mode (`fg-embed`) and the server call.
//!
//! - `serve_client` answers `rpc/<n>` streams through `control` and serves `notice`;
//! - `serve_node` takes a node's `node`, `publish/*` and `notice` streams and opens its `lease/<gen>`s;
//! - rows never pass through the coordinator except for edits and SQL (O-D5).
//!
//! State is per job, generation, node and stream, never per row. One background task runs rounds.

#![recursion_limit = "256"] // futures over lance reads nest deeper than 128 levels
#[cfg(debug_assertions)]
extern crate fg_deps_dylib;

mod admin;
pub use admin::{seal_key_file, sealing_key};
pub mod blocks;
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
mod system;
pub mod validate;
mod values;

use arrow_array::RecordBatch;
use blocks::Blocks;
use fence::Why;
use fg_model::Result;
use fg_model::ids::{GenId, JobId, Key, TableId};
use fg_model::record::JobState;
use fg_model::wire::{Ended, ErrorKind, Notice, Outcome, Reply, Rpc};
use fg_store::{catalog::Catalog, objstore::Store};
use intake::Intake;
pub use jobs::ControlError;
use jobs::{Count, Event, Jobs};
use pipeline::Locks;
use round::{Flight, Trigger};
use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, broadcast};

/// Notices kept for slow subscribers; one that falls further behind resubscribes.
const NOTICES: usize = 256;

#[derive(Clone, Debug)]
pub struct Config {
    /// `FG_COMMIT_INTERVAL_MS`.
    pub commit_interval: Duration,
    /// A generation's pending bytes that start a round at once: the node's outbox window.
    pub window: u64,
    /// How often nodes beat (K7): 5 s, 200 ms in test mode.
    pub beat: Duration,
    /// A node silent this long has its generations fenced: 3 beats.
    pub lease_ttl: Duration,
}

/// A control answer: the reply and, for SQL and `get`, its rows.
#[derive(Debug)]
pub struct ControlAnswer {
    pub reply: Reply,
    pub rows: Vec<RecordBatch>,
}

pub(crate) struct Run {
    /// The job's record, rewritten with its terminal state.
    record: fg_model::record::Job,
    counts: BTreeMap<String, Count>,
    /// Generations not yet drained, relets included.
    open: usize,
    /// The op name of each column the job computes, for its failure records.
    ops: BTreeMap<String, String>,
    since: Instant,
    meters: BTreeMap<String, metrics::Meter>,
    restarts: u32, // rank group restarts after a rank failed (`groups::rank_failed`)
    edges: edges::Edges,
    /// Its run and the editable tables it reads with the heads it read (`groups::caught_up`).
    again: Option<Again>,
    /// Its `fg.jobs` row lacks inputs it followed since (`Shared::followed`): its next round writes it.
    stale: bool,
}

/// A job's run, the editable tables it read at the heads it read, and its targets granted once
/// its others drained (`edges::later`).
type Again = (Arc<fg_model::rpc::Submit>, Vec<(TableId, u64)>, std::collections::BTreeSet<jobs::TargetKey>);
/// A carried blob: its hash, its bytes, the nodes it was sent to, and its pack.
pub(crate) type Carried = (String, Vec<u8>, std::collections::BTreeSet<u64>, rows::Pack);

pub(crate) struct Shared {
    store: Store,
    catalog: Catalog,
    blocks: Blocks,
    jobs: Jobs,
    intake: Mutex<Intake>,
    flight: Mutex<Flight>,
    runs: Mutex<HashMap<JobId, Run>>,
    /// Tables whose leases ended since the last round: the next one checks them (`maintain`).
    due: Mutex<std::collections::BTreeSet<TableId>>,
    /// The columns running jobs define: `(table, column) → (job, op key)`.
    claims: Mutex<HashMap<(TableId, String), (JobId, Key)>>,
    /// Client writer gens and their tags, while their publish streams are open.
    writers: Mutex<HashMap<GenId, JobId>>,
    locks: Locks,
    /// The chains of rounds in flight per table (`pipeline`).
    links: pipeline::Links,
    /// Catalog edits applied but in no manifest yet: the next round or the edit log records them.
    fleet: Mutex<leases::Fleet>,
    notices: broadcast::Sender<Notice>,
    facts: facts::HeadCache,
    asked: Mutex<Option<Trigger>>,
    wake: Arc<Notify>,
    /// Woken when a node says hello.
    hellos: Notify,
    /// Per node, who waits for its answer to `Gc` (`fg cache gc`).
    node_gcs: Mutex<HashMap<u64, tokio::sync::oneshot::Sender<String>>>,
    /// The cluster's other projects, for SQL (`set_projects`).
    projects: std::sync::OnceLock<Arc<dyn fg_store::serve::Fleet>>,
    closed: AtomicBool,
    /// Rounds started, and the latest round ended, for relets.
    started: AtomicU64,
    ended: AtomicU64,
    /// The latest committed round's number, for notices.
    round: AtomicU64,
    config: Config,
    /// The sealing key (`admin::sealing_key`), set once by the host.
    key: std::sync::OnceLock<[u8; 32]>,
    /// Where client blobs (bundles) sit, by hash: at most `admin::BLOBS` entries.
    blobs: Mutex<HashMap<String, [u8; 16]>>,
    /// The last blobs of at most 1 MiB clients sent, which leases carry (`chains::CARRIED`).
    carried: Mutex<std::collections::VecDeque<Carried>>,
}

#[derive(Clone)]
pub struct Coordinator(Arc<Shared>);

impl Coordinator {
    /// Sets the key secrets and store keys are sealed with: `sealing_key(state dir)`. Once only.
    pub fn set_key(&self, key: [u8; 32]) -> Result<()> {
        self.0.key.set(key).map_err(|_| fg_model::Error::Invalid("the sealing key is already set".into()))
    }

    /// Starts the coordinator over a store and catalog. Jobs a previous host left queued or
    /// running are failed first.
    pub async fn open(store: Store, catalog: Catalog, config: Config) -> Result<Coordinator> {
        catalog.fail_unfinished().await?;
        fg_store::placement::load(&store, &catalog).await?;
        let blocks = Blocks::new(catalog.clone());
        let s = Arc::new(Shared {
            store,
            catalog,
            blocks,
            jobs: Jobs::default(),
            intake: Mutex::default(),
            flight: Mutex::default(),
            runs: Mutex::default(),
            due: Mutex::default(),
            claims: Mutex::default(),
            writers: Mutex::default(),
            locks: Locks::default(),
            links: pipeline::Links::default(),
            fleet: Mutex::default(),
            notices: broadcast::channel(NOTICES).0,
            facts: facts::HeadCache::default(),
            asked: Mutex::default(),
            wake: Arc::default(),
            hellos: Notify::new(),
            node_gcs: Mutex::default(),
            projects: std::sync::OnceLock::new(),
            closed: AtomicBool::new(false),
            started: AtomicU64::new(0),
            ended: AtomicU64::new(0),
            round: AtomicU64::new(0),
            config,
            key: std::sync::OnceLock::new(),
            blobs: Mutex::default(),
            carried: Mutex::default(),
        });
        tokio::spawn(rounds(Arc::downgrade(&s), s.wake.clone()));
        tokio::spawn(watch(Arc::downgrade(&s)));
        Ok(Coordinator(s))
    }

    /// The one control handler: a client request and the rows that came with it.
    pub async fn control(&self, rpc: Rpc, rows: Vec<RecordBatch>) -> Result<ControlAnswer, ControlError> {
        system::control(&self.0, rpc, rows).await
    }

    /// The job's terminal state: from memory while this coordinator holds it, else the catalog.
    pub async fn wait(&self, job: JobId) -> Result<JobState> {
        Ok(self.0.status(job, control::Wait::End).await?.0)
    }

    /// The cluster's projects, which this project's SQL may name (once, as it opens).
    pub fn set_projects(&self, projects: Arc<dyn fg_store::serve::Fleet>) {
        let _ = self.0.projects.set(projects);
    }

    /// Waits until `n` nodes have said hello, or `deadline`.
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

    /// Stops starting rounds, and fences every lease (no frontier).
    pub async fn shutdown(self) -> Result<()> {
        let s = self.0;
        s.closed.store(true, Relaxed);
        s.wake.notify_one();
        blocks::flush(&s).await?;
        let gens = s.fleet.lock().unwrap().gens();
        for g in gens {
            s.fence(g, fence::Why::Cancel).await;
        }
        Ok(())
    }

    /// Cancels a job: fences its generations; committed output stays.
    pub async fn cancel(&self, job: JobId) {
        self.0.stop(job, Event::Cancel).await;
    }
}

/// Runs rounds while the coordinator lives.
async fn rounds(s: Weak<Shared>, wake: Arc<Notify>) {
    let mut last = Instant::now();
    loop {
        let Some(s) = s.upgrade().filter(|s| !s.closed.load(Relaxed)) else { return };
        let asked = s.asked.lock().unwrap().take();
        let interval = s.config.commit_interval;
        if round::due(asked, last.elapsed(), interval).is_some() {
            last = Instant::now();
            tokio::spawn(async move { round::run(&s).await });
            continue;
        }
        let wait = interval.saturating_sub(last.elapsed());
        drop(s);
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = wake.notified() => {}
        }
    }
}

/// Fences the leases of every node silent for the lease TTL, checking once per beat. The node
/// stays: once it beats again it takes leases.
async fn watch(s: Weak<Shared>) {
    let every = s.upgrade().map_or(Duration::from_secs(1), |s| s.config.beat);
    let mut tick = tokio::time::interval(every);
    loop {
        tick.tick().await;
        let Some(s) = s.upgrade().filter(|s| !s.closed.load(Relaxed)) else { return };
        let lost = s.fleet.lock().unwrap().silence(Instant::now(), s.config.lease_ttl);
        // Fails only with the catalog; the next beat writes the stale rows again.
        let _ = metrics::list_nodes(&s).await;
        let _ = metrics::list_workers(&s).await;
        let _ = blocks::flush_old(&s).await; // retried on the next beat
        for g in &lost {
            s.fence(*g, fence::Why::Lost).await;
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

    /// A lease ended. A failed one fails its job, unless its rank group restarts or its live edge
    /// lost rows (`Gone`): then it is relet from the store; a done one drains once its last parts commit.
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
            (intake.job(generation), intake.fenced(generation)) // a fenced gen's work is relet or gone
        };
        match (outcome, job) {
            (Outcome::Failed(f), Some(job)) if !fenced => self.fail_gen(job, generation, &f.message).await,
            _ => self.kick(Trigger::JobEnd),
        }
    }

    /// A new id block for `generation`, granted on an ack; none while the catalog fails.
    pub(crate) async fn refill(&self, generation: GenId) -> Range<u64> {
        let Some(mut grant) = self.intake.lock().unwrap().grant(generation).cloned() else { return 0..0 };
        let ids = self.blocks.ids(&mut grant).await;
        let mut intake = self.intake.lock().unwrap();
        match ids {
            Ok(ids) => {
                intake.refilled(generation, ids.clone());
                ids
            }
            // The catalog failed: no block now, and the next ack asks again.
            Err(_) => {
                intake.unask(generation);
                0..0
            }
        }
    }

    /// Ends every job whose generations have all committed their last parts; the tables whose
    /// leases it released are `due` a check by the next round.
    pub(crate) async fn end_drained(self: &Arc<Self>) {
        if std::env::var_os("FG_HGDBG").is_some() {
            static LAST: Mutex<String> = Mutex::new(String::new());
            let mut d = self.intake.lock().unwrap().hgdbg();
            for (j, r) in self.runs.lock().unwrap().iter() {
                d += &format!("run {j:?} open {} later {:?}\n", r.open, r.again.as_ref().map(|a| &a.2));
            }
            for (g, h) in &self.fleet.lock().unwrap().leases {
                let l = &h.lease;
                let ins: Vec<_> = l
                    .inputs
                    .iter()
                    .map(|i| (i.table, i.producers.iter().map(|p| p.0).collect::<Vec<_>>()))
                    .collect();
                d += &format!(
                    "lease {g:?} job {:?} t {:?} node {} stream {} inputs {ins:?}\n",
                    l.job,
                    l.table,
                    h.node,
                    h.stream.is_some()
                );
            }
            let mut last = LAST.lock().unwrap();
            if *last != d {
                eprintln!("HGDBG {:?}\n{d}", std::time::SystemTime::now());
                *last = d;
            }
        }
        let drained = self.intake.lock().unwrap().drained();
        let mut tables = std::collections::BTreeSet::new();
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

    /// Table `name` in the store at `location` (`store=`), created as editable when missing: a
    /// store that cannot hold it fails first; a move waits for no running job to write it.
    pub(crate) async fn place(&self, name: &str, location: Option<&str>) -> Result<()> {
        let Some(location) = location else { return Ok(()) };
        let t = match self.catalog.table_id(name).await? {
            None => {
                fg_store::placement::open(location).await?;
                self.blocks.table(name, fg_model::record::TableKind::Editable).await?
            }
            Some(t) if fg_store::placement::placed(&self.catalog, t).await?.as_deref() == Some(location) => {
                return Ok(());
            }
            Some(_) => self.idle(name).await?,
        };
        let _lock = self.locks.lock([t]).await;
        fg_store::placement::place(&self.store, &self.catalog, t, location).await
    }
}

/// The op a node runs, if it runs one.
pub(crate) fn op_spec(n: &fg_logic::ir::Node) -> Option<&fg_logic::ir::OpSpec> {
    use fg_logic::ir::Node;
    match n {
        Node::Column { op, .. } | Node::Value { op, .. } | Node::Rows { op, .. } | Node::Actor { op, .. } => {
            Some(op)
        }
        Node::Writer { .. } | Node::View { .. } => None,
    }
}
