//! Coordinator role: planning, leases with blocks and id blocks, commit rounds, edits, jobs,
//! fences, notices and the one control handler that local mode (`fg-embed`) and the server call.
//!
//! - `serve_client` answers `rpc/<n>` streams through `control` and serves `notice`;
//! - `serve_node` takes a node's `node`, `publish/*` and `notice` streams, and opens a
//!   `lease/<gen>` stream on the node's link for each lease it places there (`leases`);
//! - rows never pass through the coordinator except for edits and SQL (O-D5).
//!
//! State is per job, generation, node and stream, never per row. One background task runs rounds.

#[cfg(debug_assertions)]
extern crate fg_deps_dylib;

mod admin;
pub use admin::{seal_key_file, sealing_key};
pub mod blocks;
mod chains;
mod control;
pub mod edits;
mod facts;
mod fence;
mod groups;
pub mod intake;
pub mod jobs;
mod leases;
mod metrics;
mod options;
mod preflight;
pub mod round;
mod server;
mod system;
pub mod validate;

use arrow_array::RecordBatch;
use blocks::Blocks;
use fg_model::Result;
use fg_model::ids::{GenId, JobId, Key, TableId};
use fg_model::record::JobState;
use fg_model::wire::{Ended, Notice, Outcome, Reply, Rpc};
use fg_store::{catalog::Catalog, objstore::Store};
use intake::{Answer, Intake, Pending, Refusal};
pub use jobs::ControlError;
use jobs::{Count, Event, Jobs};
use round::{Flight, Locks, Trigger};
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
}

pub(crate) struct Shared {
    store: Store,
    catalog: Catalog,
    blocks: Blocks,
    jobs: Jobs,
    intake: Mutex<Intake>,
    flight: Mutex<Flight>,
    runs: Mutex<HashMap<JobId, Run>>,
    /// The columns running jobs define: `(table, column) → (job, op key)`.
    claims: Mutex<HashMap<(TableId, String), (JobId, Key)>>,
    /// Client writer gens and their tags, while their publish streams are open.
    writers: Mutex<HashMap<GenId, JobId>>,
    locks: Locks,
    fleet: Mutex<leases::Fleet>,
    notices: broadcast::Sender<Notice>,
    facts: facts::HeadCache,
    asked: Mutex<Option<Trigger>>,
    wake: Arc<Notify>,
    /// Woken when a node says hello.
    hellos: Notify,
    /// The cluster's other projects, for SQL (`set_projects`).
    projects: std::sync::OnceLock<Arc<dyn fg_store::serve::Fleet>>,
    closed: AtomicBool,
    /// Rounds started, for relets.
    started: AtomicU64,
    /// The latest committed round's number, for notices.
    round: AtomicU64,
    config: Config,
    /// The sealing key (`admin::sealing_key`), set once by the host.
    key: std::sync::OnceLock<[u8; 32]>,
    /// Where client blobs (bundles) sit, by hash: at most `admin::BLOBS` entries.
    blobs: Mutex<HashMap<String, [u8; 16]>>,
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
            claims: Mutex::default(),
            writers: Mutex::default(),
            locks: Locks::default(),
            fleet: Mutex::default(),
            notices: broadcast::channel(NOTICES).0,
            facts: facts::HeadCache::default(),
            asked: Mutex::default(),
            wake: Arc::default(),
            hellos: Notify::new(),
            projects: std::sync::OnceLock::new(),
            closed: AtomicBool::new(false),
            started: AtomicU64::new(0),
            round: AtomicU64::new(0),
            config,
            key: std::sync::OnceLock::new(),
            blobs: Mutex::default(),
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

    /// Serves one client link: `rpc/*` and `notice` streams, until the client is gone; as
    /// `grant` when given (a cluster router checked its token), else as its token grants here.
    pub async fn serve_client(
        &self,
        link: fg_link::Link,
        grant: Option<fg_store::auth::Grant>,
    ) -> Result<()> {
        server::serve_client(&self.0, link, grant).await
    }

    /// The cluster's projects, which this project's SQL may name (once, as it opens).
    pub fn set_projects(&self, projects: Arc<dyn fg_store::serve::Fleet>) {
        let _ = self.0.projects.set(projects);
    }

    /// A TCP link's token check against this coordinator's tokens (`preflight::admit`): its
    /// grant, `None` when the cluster has no tokens or the link is local. A refused link has every
    /// stream answered with why (`refuse`).
    pub async fn admit(
        &self,
        link: &fg_link::Link,
        node: bool,
    ) -> std::result::Result<Option<fg_store::auth::Grant>, String> {
        preflight::admit(&self.0, link, node).await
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

    pub async fn refuse(link: &fg_link::Link, why: &str) -> Result<()> {
        preflight::refuse(link, why).await
    }

    /// Serves one node link: `node`, `publish/*` and `notice` streams; leases go out on it.
    pub async fn serve_node(&self, link: fg_link::Link) -> Result<()> {
        server::serve_node(&self.0, link).await
    }

    /// Stops starting rounds, and fences every lease (no frontier).
    pub async fn shutdown(self) -> Result<()> {
        let s = self.0;
        s.closed.store(true, Relaxed);
        s.wake.notify_one();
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

/// `fg server`: serves client and node links until the listeners close.
pub async fn serve(c: Coordinator, clients: fg_link::Listener, nodes: fg_link::Listener) -> Result<()> {
    server::serve(c, clients, nodes).await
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
        let _ = server::list_nodes(&s).await;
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

    /// Takes a part from a writer; the ack follows the round that commits it.
    pub(crate) fn publish(&self, part: Pending) -> Result<Answer, Refusal> {
        let mut intake = self.intake.lock().unwrap();
        let pending = intake.pending_bytes(part.part.generation) + intake::part_bytes(&part.part);
        let ask = round::trigger(&part.part, pending, self.config.window);
        let answer = intake.accept(part)?;
        drop(intake);
        if let (Answer::Queued, Some(why)) = (answer, ask) {
            self.kick(why);
        }
        Ok(answer)
    }

    /// A generation's lease ended after publishing `last` parts; its job ends once they commit.
    /// A lease ended. A failed one fails its job; a done one drains once its last parts commit.
    pub(crate) async fn ended(&self, Ended { generation, last, outcome }: Ended) {
        let job = {
            let mut intake = self.intake.lock().unwrap();
            intake.end(generation, last.into_iter().collect());
            intake.job(generation)
        };
        match (outcome, job) {
            (Outcome::Failed(f), Some(job)) => {
                self.fail(job, format!("gen {}: {}", generation.0, f.message)).await
            }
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

    /// Ends every job whose generations have all committed their last parts; returns the tables
    /// whose leases it released.
    pub(crate) async fn end_drained(&self) -> std::collections::BTreeSet<TableId> {
        let drained = self.intake.lock().unwrap().drained();
        let mut tables = std::collections::BTreeSet::new();
        for (g, job, published) in drained {
            tables.extend(published);
            self.release(g).await;
            let counts = {
                let mut runs = self.runs.lock().unwrap();
                let Some(run) = runs.get_mut(&job) else { continue };
                run.open -= 1;
                (run.open == 0).then(|| run.counts.values().copied().collect())
            };
            if let Some(counts) = counts {
                self.finish(job, Event::End(counts)).await;
            }
        }
        tables
    }

    /// Table `name` in the store at `location` (`store=`), created as editable when missing: a
    /// store that cannot hold it fails first; a move waits for no running job to write it.
    pub(crate) async fn place(&self, name: &str, location: Option<&str>) -> Result<()> {
        let Some(location) = location else { return Ok(()) };
        let t = match self.catalog.table_id(name).await? {
            None => {
                fg_store::placement::open(location).await?;
                self.catalog.table(name, fg_model::record::TableKind::Editable).await?
            }
            Some(t) if fg_store::placement::placed(&self.catalog, t).await?.as_deref() == Some(location) => {
                return Ok(());
            }
            Some(_) => self.idle(name).await?,
        };
        let _lock = self.locks.lock([t]).await;
        fg_store::placement::place(&self.store, &self.catalog, t, location).await
    }

    pub(crate) async fn fail(&self, job: JobId, why: String) {
        self.refuse_writer(job, &why).await;
        self.stop(job, Event::Fail(why)).await;
    }

    /// Fences the job's generations (once each, no frontier) and ends it.
    pub(crate) async fn stop(&self, job: JobId, event: Event) {
        let gens = self.intake.lock().unwrap().gens_of(job);
        for g in gens {
            self.fence(g, fence::Why::Cancel).await;
            self.intake.lock().unwrap().end(g, BTreeMap::new());
        }
        self.finish(job, event).await;
    }

    /// Records the job's terminal state; `wait` reports a record that could not be stored.
    pub(crate) async fn finish(&self, job: JobId, event: Event) {
        let Some(run) = self.runs.lock().unwrap().remove(&job) else { return };
        self.claims.lock().unwrap().retain(|_, (j, _)| *j != job);
        let state = jobs::next(self.jobs.state(job).unwrap_or(JobState::Running), &event);
        let reason = match &event {
            Event::Fail(why) => Some(why.clone()),
            _ => None,
        };
        let finished = Some(jobs::now());
        let record = fg_model::record::Job { status: state, finished, error: reason.clone(), ..run.record };
        let stored = self.catalog.put_job(&record).await;
        let state = self.jobs.settle(job, state, reason, stored);
        self.notify(Notice { jobs: vec![(job, state)], ..Notice::default() });
    }
}
