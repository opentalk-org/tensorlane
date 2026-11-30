//! Coordinator role: planning, leases with blocks and id blocks, commit rounds, edits, jobs and
//! the one control handler that local mode (`fg-embed`) and the server call.
//!
//! The logic sits behind plain async functions and bounded channels, with no Link:
//! - `control` answers a client `Rpc` (rows ride along as batches, both ways);
//! - `publish` and `ended` take what a node sends; `Out` carries what goes to nodes: leases,
//!   acks and fences, as the wire messages the caller sends over Link.
//!
//! State is per job, generation and stream, never per row. One background task runs rounds.

#[cfg(debug_assertions)]
extern crate fg_deps_dylib;

pub mod blocks;
mod control;
pub mod edits;
mod facts;
mod fence;
mod groups;
pub mod intake;
pub mod jobs;
mod leases;
mod metrics;
mod preflight;
pub mod round;
mod server;

use arrow_array::RecordBatch;
use blocks::Blocks;
use fg_model::ids::{GenId, JobId, Key, TableId};
use fg_model::record::{JobState, TableKind, Time};
use fg_model::wire::{Ended, Lease, Part, Reply, Rpc};
use fg_model::{Error, Result};
use fg_store::{catalog::Catalog, objstore::Store, sql};
use intake::{Answer, Intake, Refusal};
pub use jobs::ControlError;
use jobs::{Count, Event, Jobs};
use lance::deps::datafusion::arrow::compute::concat_batches;
use round::{Flight, Locks, Recent, Trigger};
use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, mpsc};

/// Messages to nodes in flight; senders wait beyond this.
const OUT: usize = 1024;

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

/// What the coordinator sends to nodes.
#[derive(Debug)]
pub enum Out {
    Lease(Box<Lease>),
    /// The stream `(generation, table)` is committed up to `seq`; `ids` refills (empty: none).
    Ack {
        generation: GenId,
        table: TableId,
        seq: u64,
        ids: Range<u64>,
    },
    /// Stop the generation: its job was cancelled or failed.
    Fence(GenId),
}

/// A control answer: the reply and, for SQL and `get`, its rows.
#[derive(Debug)]
pub struct ControlAnswer {
    pub reply: Reply,
    pub rows: Vec<RecordBatch>,
}

pub(crate) struct Run {
    submitted: Time,
    counts: BTreeMap<String, Count>,
    open: usize,
}

pub(crate) struct Shared {
    store: Store,
    catalog: Catalog,
    blocks: Blocks,
    jobs: Jobs,
    intake: Mutex<Intake>,
    flight: Mutex<Flight>,
    recent: Mutex<Recent>,
    runs: Mutex<HashMap<JobId, Run>>,
    /// The columns running jobs define: `(table, column) → (job, op key)`.
    claims: Mutex<HashMap<(TableId, String), (JobId, Key)>>,
    locks: Locks,
    out: mpsc::Sender<Out>,
    asked: Mutex<Option<Trigger>>,
    wake: Arc<Notify>,
    config: Config,
}

#[derive(Clone)]
pub struct Coordinator(Arc<Shared>);

impl Coordinator {
    /// Starts the coordinator over a store and catalog; the receiver yields what goes to nodes.
    /// Jobs a previous host left queued or running are failed first.
    pub async fn open(
        store: Store,
        catalog: Catalog,
        config: Config,
    ) -> Result<(Coordinator, mpsc::Receiver<Out>)> {
        catalog.fail_unfinished().await?;
        let (out, rx) = mpsc::channel(OUT);
        let blocks = Blocks::new(catalog.clone());
        let (intake, flight, runs, claims) =
            (Mutex::default(), Mutex::default(), Mutex::default(), Mutex::default());
        let (asked, wake, jobs, locks) =
            (Mutex::default(), Arc::default(), Jobs::default(), Locks::default());
        let s = Arc::new(Shared {
            store,
            catalog,
            blocks,
            jobs,
            intake,
            flight,
            recent: Mutex::default(),
            runs,
            claims,
            locks,
            out,
            asked,
            wake,
            config,
        });
        tokio::spawn(rounds(Arc::downgrade(&s), s.wake.clone()));
        Ok((Coordinator(s), rx))
    }

    /// The one control handler: a client request and the rows that came with it.
    pub async fn control(&self, rpc: Rpc, rows: Vec<RecordBatch>) -> Result<ControlAnswer, ControlError> {
        let s = &self.0;
        let done = |rows| Ok(ControlAnswer { reply: Reply::Done, rows });
        let cx = edits::Ctx { store: &s.store, catalog: &s.catalog, blocks: &s.blocks };
        match rpc {
            Rpc::Define { table } => {
                let t = s.catalog.table(&table, TableKind::Editable).await?;
                let _lock = s.locks.lock([t]).await;
                edits::define(&cx, &table, &one(rows)?).await?;
                done(vec![])
            }
            Rpc::Append { table } => {
                let _lock = s.locks.lock([s.table(&table).await?]).await;
                edits::append(&cx, &table, &one(rows)?).await?;
                done(vec![])
            }
            Rpc::Update { table, id } => {
                let _lock = s.locks.lock([s.table(&table).await?]).await;
                edits::update(&cx, &table, &id, &one(rows)?).await?;
                done(vec![])
            }
            Rpc::Delete { table, ids } => {
                let _lock = s.locks.lock([s.table(&table).await?]).await;
                edits::delete(&cx, &table, &ids).await?;
                done(vec![])
            }
            Rpc::Run(submit) => {
                Ok(ControlAnswer { reply: Reply::Job(s.submit(&submit.ir).await?), rows: vec![] })
            }
            Rpc::Wait { job, .. } => {
                Ok(ControlAnswer { reply: Reply::State(self.wait(job).await?), rows: vec![] })
            }
            Rpc::Sql { query, .. } => done(sql::query(&s.store, &s.catalog, &query).await?),
            Rpc::Get { table, column } => {
                let quote = |n: &str| format!("\"{}\"", n.replace('"', "\"\""));
                let q = format!("SELECT {} FROM {} ORDER BY _pos", quote(&column), quote(&table));
                done(sql::query(&s.store, &s.catalog, &q).await?)
            }
            _ => todo!("C"),
        }
    }

    /// The job's terminal state: from memory while this coordinator holds it, else the catalog.
    pub async fn wait(&self, job: JobId) -> Result<JobState> {
        if let Some(status) = self.0.jobs.wait(job).await {
            return Ok(status.state);
        }
        let record = self.0.catalog.job(job).await?;
        Ok(record.ok_or_else(|| Error::NotFound(format!("{job}")))?.status)
    }

    /// Takes a part from a node; the ack follows the round that commits it.
    pub fn publish(&self, part: Part) -> Result<Answer, Refusal> {
        let s = &self.0;
        let mut intake = s.intake.lock().unwrap();
        let pending = intake.pending_bytes(part.generation) + intake::part_bytes(&part);
        let ask = round::trigger(&part, pending, s.config.window);
        let answer = intake.accept(part)?;
        drop(intake);
        if let (Answer::Queued, Some(why)) = (answer, ask) {
            s.kick(why);
        }
        Ok(answer)
    }

    /// A generation's lease ended after publishing `last` parts; its job ends once they commit.
    pub fn ended(&self, Ended { generation, last, .. }: Ended) {
        self.0.intake.lock().unwrap().end(generation, last.into_iter().collect());
        self.0.kick(Trigger::JobEnd);
    }

    /// Serves one client link: `rpc/*` and `notice` streams.
    pub async fn serve_client(&self, _link: fg_link::Link) -> Result<()> {
        todo!("C")
    }

    /// Serves one node link: `node`, `lease/*`, `publish/*` and `notice` streams.
    pub async fn serve_node(&self, _link: fg_link::Link) -> Result<()> {
        todo!("C")
    }

    /// Stops rounds and releases the store lease.
    pub async fn shutdown(self) -> Result<()> {
        todo!("C")
    }

    /// Cancels a job: fences its generations; committed output stays.
    pub async fn cancel(&self, job: JobId) {
        self.0.stop(job, Event::Cancel).await;
    }
}

/// `fg server`: serves client and node links until the listeners close.
pub async fn serve(_c: Coordinator, _clients: fg_link::Listener, _nodes: fg_link::Listener) -> Result<()> {
    todo!("C")
}

/// The rows of a request as one batch.
fn one(rows: Vec<RecordBatch>) -> Result<RecordBatch> {
    let first = rows.first().ok_or_else(|| Error::Invalid("the request has no rows".into()))?;
    Ok(concat_batches(&first.schema(), &rows)?)
}

/// Runs rounds while the coordinator lives.
async fn rounds(s: Weak<Shared>, wake: Arc<Notify>) {
    let mut last = Instant::now();
    loop {
        let Some(s) = s.upgrade() else { return };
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

impl Shared {
    pub(crate) fn kick(&self, why: Trigger) {
        self.asked.lock().unwrap().get_or_insert(why);
        self.wake.notify_one();
    }

    async fn table(&self, name: &str) -> Result<TableId> {
        self.catalog.table_id(name).await?.ok_or_else(|| Error::NotFound(format!("table {name:?}")))
    }

    /// A new id block for `generation`, granted on an ack.
    pub(crate) async fn refill(&self, generation: GenId) -> Range<u64> {
        let Some(mut grant) = self.intake.lock().unwrap().grant(generation).cloned() else { return 0..0 };
        let ids = self.blocks.ids(&mut grant).await.unwrap_or(0..0);
        self.intake.lock().unwrap().refilled(generation, ids.clone());
        ids
    }

    /// Ends every job whose generations have all committed their last parts.
    pub(crate) async fn end_drained(&self) {
        let drained = self.intake.lock().unwrap().drained();
        for (_, job) in drained {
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
    }

    pub(crate) async fn fail(&self, job: JobId, why: String) {
        self.stop(job, Event::Fail(why)).await;
    }

    /// Fences the job's generations and ends it.
    async fn stop(&self, job: JobId, event: Event) {
        let gens = self.intake.lock().unwrap().gens_of(job);
        for g in gens {
            {
                let mut intake = self.intake.lock().unwrap();
                intake.fence(g);
                intake.end(g, BTreeMap::new());
            }
            let _ = self.out.send(Out::Fence(g)).await;
        }
        self.finish(job, event).await;
    }

    /// Records the job's terminal state; `wait` reports a record that could not be stored.
    async fn finish(&self, job: JobId, event: Event) {
        let Some(run) = self.runs.lock().unwrap().remove(&job) else { return };
        self.claims.lock().unwrap().retain(|_, (j, _)| *j != job);
        let state = jobs::next(self.jobs.state(job).unwrap_or(JobState::Running), &event);
        let stored = self.catalog.put_job(&jobs::record(job, state, run.submitted)).await;
        self.jobs.settle(job, state, stored);
    }
}
