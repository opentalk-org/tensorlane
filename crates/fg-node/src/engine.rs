//! The engine (core-model §5): runs a lease's stage set. MVP 1 has 1→1 ops only, each driven by
//! the Cell driver (`cell`) in its own worker processes (`procs`).
//!
//! One stage loop with no per-shape branches: read → coverage → probe → batch → exec → sink →
//! upload window. Every input event takes a place in one FIFO of at most `IN_FLIGHT` events and is
//! released in that order, so calls complete in seq order and a void or mark that arrives behind a
//! batch leaves behind it. Only computed rows go downstream: hits and covered rows are already
//! stored, so a producer never re-emits them. Each round (the commit interval, or the input's end)
//! flushes one cell run per fragment per stored stage and publishes them as one part.

use crate::cell::{Computed, Driver, Stage};
use crate::procs::{Launcher, Procs, Slots, Spawn, Worker};
use crate::publish::Publisher;
use crate::upload::{Outbox, Window};
use arrow_array::{RecordBatch, UInt32Array};
use fg_link::Stream;
use fg_logic::ir;
use fg_model::config::Backoff;
use fg_model::ids::{FileId, GenId, TableId};
use fg_model::wire::{Msg, Round};
use fg_model::{Error, Result};
use fg_store::cellrun_io::CellWriter;
use fg_store::objstore::Store;
use futures::stream::{FuturesOrdered, StreamExt};
use std::future::Future;
use std::ops::Range;
use std::pin::Pin;
use std::time::Duration;
use tokio::sync::mpsc;

/// Input events in flight per lease.
const IN_FLIGHT: usize = 8;
/// Idle workers exit after this long.
const IDLE: Duration = Duration::from_secs(60);

/// What a node runs for one lease.
pub struct Lease {
    pub generation: GenId,
    pub table: TableId,
    /// In dependency order: a stage reads the columns of the stages before it.
    pub stages: Vec<Stage>,
    /// The gen's first file-id block.
    pub ids: Range<u64>,
    /// Files the lease's version holds: reading them adds no dep.
    pub committed: Vec<FileId>,
}

/// The node role: its store, process table and upload window.
pub struct Node {
    store: Store,
    procs: Procs,
    window: Window,
    interval: Duration,
    deadline: Duration,
}

impl Node {
    /// `interval` is the commit interval: a part per round. A lease that waits on the coordinator
    /// (acks, window room, id refills) for `backoff.deadline` with no ack fails.
    pub fn new(store: Store, launchers: Vec<Launcher>, interval: Duration, backoff: Backoff) -> Result<Node> {
        let window = Window::new(fg_store::objstore::window(0));
        let (procs, deadline) = (Procs::new(launchers, IDLE)?, backoff.deadline);
        Ok(Node { store, procs, window, interval, deadline })
    }

    /// Runs `lease` over the edge events of `input` (rows with `_rowaddr`, `_id` and the columns
    /// read; voids; marks) until it closes, publishing on `publish` and sending computed rows to
    /// `out`. Returns once every part is committed. Worker failures become failure records; an
    /// error here fails the lease, never the node.
    pub async fn run(
        &self,
        lease: Lease,
        input: mpsc::Receiver<Msg>,
        publish: Stream,
        out: mpsc::Sender<Msg>,
    ) -> Result<()> {
        let outbox = Outbox::new(self.window.clone(), lease.ids);
        let mut p = Publisher::new(lease.generation, lease.table, publish, outbox.clone());
        p.notice(&lease.committed);
        let mut drivers = vec![];
        let ran = async {
            for stage in lease.stages {
                let slots = self.slots(&stage).await?;
                drivers.push(Driver::new(stage, self.store.clone(), slots));
            }
            let stall = (&*outbox, self.deadline);
            drive(self.store.clone(), &drivers, input, p, out, self.interval, stall).await
        }
        .await;
        for (w, up) in drivers.into_iter().flat_map(Driver::into_workers) {
            match ran.is_ok() && up {
                true => self.procs.give(w),
                false => w.kill().await,
            }
        }
        self.procs.reap().await;
        ran
    }
}

impl Node {
    /// `stage.slots` workers of the stage's language, each respawned when it dies in the lease.
    async fn slots<'a>(&'a self, stage: &Stage) -> Result<Slots<'a>> {
        let (lang, name) = (stage.op.lang.clone(), Driver::stream(&stage.op));
        let spawn: Spawn<'a> = Box::new(move || {
            let (lang, name) = (lang.clone(), name.clone());
            Box::pin(async move {
                let w = self.procs.take(&lang).await?;
                match w.link().open(&name).await {
                    Ok(stream) => Ok((stream, Some(w))),
                    Err(e) => (w.kill().await, Err(e)).1,
                }
            })
        });
        let mut started = vec![];
        for _ in 0..stage.slots {
            match spawn().await {
                Ok(slot) => started.push(slot),
                Err(e) => {
                    futures::future::join_all(started.into_iter().filter_map(|s| s.1).map(Worker::kill))
                        .await;
                    return Err(e);
                }
            }
        }
        Ok(Slots::new(started, Some(spawn)))
    }
}

/// An input event's way through the stages.
enum Done {
    Rows { file: FileId, stages: Vec<Computed> },
    Pass(Msg),
}

type Pending<'a> = Pin<Box<dyn Future<Output = Result<Done>> + Send + 'a>>;

async fn compute(drivers: &[Driver<'_>], mut batch: RecordBatch, file: FileId) -> Result<Done> {
    let mut stages = vec![];
    for d in drivers {
        let c = d.compute(batch).await?;
        batch = c.batch.clone();
        stages.push(c);
    }
    Ok(Done::Rows { file, stages })
}

/// The stage loop of one lease; returns once the input closed and every part is committed. It fails
/// once a wait on the coordinator goes `stall.1` without an ack.
pub(crate) async fn drive(
    store: Store,
    drivers: &[Driver<'_>],
    input: mpsc::Receiver<Msg>,
    p: Publisher,
    out: mpsc::Sender<Msg>,
    interval: Duration,
    stall: (&Outbox, Duration),
) -> Result<()> {
    let deadline = stall.1;
    tokio::select! {
        done = stages(store, drivers, input, p, out, interval) => done,
        _ = stall.0.stalled(deadline) => {
            Err(Error::Failed(format!("the coordinator sent no ack for {deadline:?}: the lease fails")))
        }
    }
}

async fn stages(
    store: Store,
    drivers: &[Driver<'_>],
    mut input: mpsc::Receiver<Msg>,
    mut p: Publisher,
    out: mpsc::Sender<Msg>,
    interval: Duration,
) -> Result<()> {
    let writer = |d: &Driver| match d.stage.store {
        ir::Store::Stored => Some(CellWriter::new(&d.stage.column, d.stage.op.op_key)),
        ir::Store::Unstored => None,
    };
    let mut writers: Vec<Option<CellWriter>> = drivers.iter().map(writer).collect();
    let mut pending: FuturesOrdered<Pending> = FuturesOrdered::new();
    let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
    let mut open = true;
    while open || !pending.is_empty() {
        tokio::select! {
            event = input.recv(), if open && pending.len() < IN_FLIGHT => match event {
                Some(Msg::Rows { batch, file }) => {
                    p.read(&[file]);
                    pending.push_back(Box::pin(compute(drivers, batch, file)));
                }
                Some(event) => pending.push_back(Box::pin(std::future::ready(Ok(Done::Pass(event))))),
                None => open = false,
            },
            Some(done) = pending.next() => match done? {
                Done::Pass(event) => drop(out.send(event).await),
                Done::Rows { file, stages } => sink(&store, &mut writers, &mut p, &out, file, stages).await?,
            },
            _ = tick.tick() => round(&store, &mut writers, &mut p, Round::Interval).await?,
        }
    }
    round(&store, &mut writers, &mut p, Round::Now).await?;
    p.settled().await;
    Ok(())
}

/// Writes the cells of one batch, records its failures and sends its computed rows downstream.
async fn sink(
    store: &Store,
    writers: &mut [Option<CellWriter>],
    p: &mut Publisher,
    out: &mpsc::Sender<Msg>,
    file: FileId,
    stages: Vec<Computed>,
) -> Result<()> {
    let mut computed: Vec<u32> = vec![];
    for (c, w) in stages.iter().zip(writers) {
        if let Some(w) = w {
            for run in c.sink(w)? {
                p.write(store, run).await?;
            }
        }
        p.fail(c.errors.clone());
        computed.extend(&c.computed);
    }
    computed.sort();
    computed.dedup();
    let batch = &stages.last().expect("a lease has stages").batch;
    let batch = match computed.len() == batch.num_rows() {
        true => batch.clone(),
        false => {
            lance::deps::datafusion::arrow::compute::take_record_batch(batch, &UInt32Array::from(computed))?
        }
    };
    if batch.num_rows() > 0 {
        drop(out.send(Msg::Rows { batch, file }).await);
    }
    Ok(())
}

/// Ends a round: one run per fragment per stored stage, published as one part.
async fn round(
    store: &Store,
    writers: &mut [Option<CellWriter>],
    p: &mut Publisher,
    round: Round,
) -> Result<()> {
    for w in writers.iter_mut().flatten() {
        for run in w.round()? {
            p.write(store, run).await?;
        }
    }
    if round == Round::Now || !p.is_idle() {
        p.publish(round).await?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests/engine.rs"]
pub(crate) mod tests;
