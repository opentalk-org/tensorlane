//! `LocalRunOwner`: the peer that accepted a run hands out its work and collects the results.
mod checkpoint;
mod dispatch;
mod fold;
mod needs;
mod permits;
mod queue;
mod run;
mod tasks;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::stream;
use tl_core::{Error, Result, invalid};
use tl_refs::Refs;
use tl_run::{CommitId, RunId};
use tl_types::{Completion, FailedRunRecord, PackReceipt, PeerId, PeerInfo, RunRecord, RunStatus, WorkUnit};
use tokio::sync::broadcast::{self, error::RecvError};
use tokio::sync::{Notify, Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;

use self::checkpoint::{Salvage, Saved};
pub use self::needs::StageNeeds;
use self::run::Run;
use crate::{Mesh, OwnerEvent, OwnerEventStream, RunOwner};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnerConfig {
    /// Units that a peer holds at once, over all runs of this owner. The peer decides how many it runs.
    pub prefetch: usize,
    /// A unit that fails to run this often stops its run.
    pub max_attempts: u32,
    /// Report a run without any progress after this time.
    pub stall_timeout: Duration,
    /// Units of a run that wait or whose stage is not sealed. `enqueue` is rate limited beyond that.
    pub max_units: usize,
    /// An owner without a heartbeat for this long is gone, and others may salvage its run.
    pub stale_owner: Duration,
}

impl Default for OwnerConfig {
    fn default() -> Self {
        Self {
            prefetch: 8,
            max_attempts: 8,
            stall_timeout: Duration::from_secs(60),
            max_units: 1 << 20,
            stale_owner: Duration::from_secs(30),
        }
    }
}

/// Owner of the runs that this peer accepted. Everything but the checkpoints is in memory.
///
/// A run stays here after it was cancelled or has failed, so that its receipts can be salvaged. `finish` or
/// `salvage_failed` ends it.
pub struct LocalRunOwner {
    inner: Arc<Inner>,
    _tasks: JoinSet<()>,
}

struct Inner {
    mesh: Arc<dyn Mesh>,
    refs: Arc<dyn Refs>,
    config: OwnerConfig,
    state: Mutex<State>,
    /// Work or room for it appeared.
    ready: Notify,
    /// Number of runs. The background tasks sleep while there are none.
    count: watch::Sender<usize>,
}

#[derive(Default)]
struct State {
    runs: HashMap<RunId, Run>,
    peers: HashMap<PeerId, PeerInfo>,
    avoid: HashMap<PeerId, Avoid>,
    /// Bumped when the first run starts after an idle gap so an older refresh cannot overwrite cleared peers.
    peer_epoch: u64,
}

impl State {
    fn start(&mut self, run_id: RunId, run: Run) -> Result<()> {
        if self.runs.contains_key(&run_id) {
            return Err(invalid(format!("run {run_id:?} has started already")));
        }
        if self.runs.is_empty() {
            // Nobody followed the peers since the last run. `watch_peers` asks for them at once.
            self.peers.clear();
            self.peer_epoch = self.peer_epoch.wrapping_add(1);
        }
        self.runs.insert(run_id, run);
        Ok(())
    }
}

/// Why a peer gets no work for now.
enum Avoid {
    /// It is full.
    Until(Instant),
    /// It failed. A newer heartbeat than this one shows that it works again.
    Heartbeat(u64),
}

impl LocalRunOwner {
    /// Must be called within a Tokio runtime.
    pub fn new(mesh: Arc<dyn Mesh>, refs: Arc<dyn Refs>, config: OwnerConfig) -> Result<Self> {
        if config.prefetch == 0 || config.max_attempts == 0 {
            return Err(invalid("a peer must get at least one unit, and a unit at least one attempt"));
        }
        let (state, ready, count) = (Mutex::default(), Notify::new(), watch::Sender::new(0));
        let inner = Arc::new(Inner { mesh, refs, config, state, ready, count });
        let mut tasks = JoinSet::new();
        tasks.spawn(inner.clone().hand_out());
        tasks.spawn(inner.clone().watch_peers());
        tasks.spawn(inner.clone().watch_runs());
        Ok(Self { inner, _tasks: tasks })
    }

    /// Add units whose inputs became ready.
    pub fn enqueue(&self, run_id: &str, units: Vec<WorkUnit>) -> Result<()> {
        self.inner.run(run_id, |run| run.enqueue(units, self.inner.config.max_units))??;
        self.inner.ready.notify_one();
        Ok(())
    }

    /// Declare the ports of a stage with several outputs, before its units are enqueued. Every partition has
    /// to report all of them, also empty ones. A stage without declared ports returns a single value.
    pub fn declare_ports(&self, run_id: &str, stage: &str, ports: &[String]) -> Result<()> {
        self.inner.run(run_id, |run| run.declare_ports(stage, ports.iter().cloned().collect()))?
    }

    /// Declare what a stage asks of peers, before its units are enqueued. They wait for as long as no peer has what
    /// they need, and hold up no other work. A stage without declared needs runs on any peer.
    pub fn declare_needs(&self, run_id: &str, stage: &str, needs: StageNeeds) -> Result<()> {
        self.inner.run(run_id, |run| run.declare_needs(stage, needs))?
    }

    /// Let peers have only as many units of a run at once as `limit` has permits. Other work may share it. A unit takes
    /// its permit when it goes to a peer, and gives it back with its receipt.
    pub fn limit_run(&self, run_id: &str, limit: Arc<Semaphore>) -> Result<()> {
        self.inner.run(run_id, |run| run.permits.limit(limit))
    }

    /// Free the receipts of a stage once its completions are safe elsewhere, or give the stage up. Units that wait are
    /// dropped, and it takes no more.
    pub fn seal_stage(&self, run_id: &str, stage: &str) -> Result<()> {
        self.inner.run(run_id, |run| run.seal(stage))
    }

    /// `on_receipt` for a receipt that came from another peer. Only the worker that has the unit may report
    /// it.
    pub fn accept_receipt(&self, from: &str, receipt: PackReceipt) -> Result<()> {
        self.inner.accept(Some(from), receipt)
    }

    /// Try a unit again that failed as a whole on `from`. The run fails if that happened too often. Does
    /// nothing if `from` does not have the unit any more.
    pub async fn unit_failed(&self, from: &str, unit: WorkUnit, error: Error) -> Result<()> {
        self.inner.unit_failed(from, unit, error).await
    }

    /// Follow a run. Further subscribers cost no requests. One that falls behind misses events.
    pub fn subscribe(&self, run_id: &str) -> Result<OwnerEventStream> {
        Ok(follow(self.inner.run(run_id, |run| run.events.subscribe())?))
    }

    /// Accepted receipts of a stage in order of partition and attempt. They name the packs that hold the
    /// rows counted by `fold_receipts`.
    pub fn accepted_receipts(&self, run_id: &str, stage: &str) -> Result<Vec<PackReceipt>> {
        self.inner.run(run_id, |run| {
            let receipts = run.stages.get(stage).map(|stage| stage.receipts.values().cloned().collect());
            receipts.unwrap_or_default()
        })
    }

    /// Time since the store last confirmed a checkpoint of the run, or `None` if it has none. After too long,
    /// garbage collection may have removed what the run saved, so its owner must not publish.
    pub fn checkpoint_age(&self, run_id: &str) -> Result<Option<Duration>> {
        self.inner.run(run_id, |run| run.checkpoint.age())
    }

    /// The latest failure that the run survived, or the one that stopped it.
    pub fn last_error(&self, run_id: &str) -> Result<Option<Error>> {
        self.inner.run(run_id, |run| run.last_error.clone())
    }

    /// End a run whose result is published. Can be repeated if it fails.
    pub async fn finish(&self, run_id: &str, status: RunStatus, commit: Option<CommitId>) -> Result<()> {
        let (checkpoint, record, peers) = self.inner.run(run_id, |run| {
            let peers = run.stop(status);
            run.finish(status, commit);
            (run.checkpoint.clone(), run.record.clone(), peers)
        })?;
        self.inner.halt(run_id, peers).await;
        checkpoint.remove(&*self.inner.refs, &record).await?;
        self.inner.forget(run_id);
        Ok(())
    }
}

impl Inner {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn run<T>(&self, run_id: &str, act: impl FnOnce(&mut Run) -> T) -> Result<T> {
        let mut state = self.state();
        let run = state.runs.get_mut(run_id);
        Ok(act(run.ok_or_else(|| Error::NotFound(format!("this peer does not own run {run_id:?}")))?))
    }

    fn forget(&self, run_id: &str) {
        let mut state = self.state();
        state.runs.remove(run_id);
        self.count.send_replace(state.runs.len());
    }

    fn accept(&self, worker: Option<&str>, receipt: PackReceipt) -> Result<()> {
        let run_id = receipt.run_id.clone();
        self.run(&run_id, |run| run.accept(worker, receipt))??;
        self.ready.notify_one();
        Ok(())
    }

    /// Write the current record of a run and react to what others wrote.
    async fn save(&self, run_id: &str) -> Result<()> {
        let checkpoint = self.run(run_id, |run| run.checkpoint.clone())?;
        let current = || self.run(run_id, |run| run.record.clone());
        match checkpoint.save(&*self.refs, current).await? {
            Saved::Running => Ok(()),
            Saved::CancelRequested => self.cancel(run_id).await.map(drop),
            Saved::Lost => {
                let error = tl_core::runtime(format!("run {run_id:?} was taken over or salvaged"));
                self.fail(run_id, error.clone()).await;
                Err(error)
            }
        }
    }

    /// Stop a run that cannot succeed any more.
    async fn fail(&self, run_id: &str, error: Error) {
        let peers = self.run(run_id, |run| {
            if !run.is_active() {
                return Vec::new();
            }
            let peers = run.stop(RunStatus::Failed);
            run.last_error = Some(error);
            run.finish(RunStatus::Failed, None);
            peers
        });
        // It may have ended by itself in the meantime.
        self.halt(run_id, peers.unwrap_or_default()).await;
    }

    async fn cancel(&self, run_id: &str) -> Result<bool> {
        let peers = {
            let mut state = self.state();
            let Some(run) = state.runs.get_mut(run_id).filter(|run| run.is_active()) else {
                return Ok(false);
            };
            run.record.cancel_requested = true;
            let peers = run.stop(RunStatus::Cancelling);
            run.emit(OwnerEvent::Cancelled);
            peers
        };
        self.halt(run_id, peers).await;
        Ok(true)
    }
}

fn follow(events: broadcast::Receiver<OwnerEvent>) -> OwnerEventStream {
    Box::pin(stream::unfold(Some(events), |events| async move {
        let mut events = events?;
        loop {
            match events.recv().await {
                Ok(event) => {
                    let open = !matches!(event, OwnerEvent::Finished { .. });
                    return Some((event, open.then_some(events)));
                }
                Err(RecvError::Lagged(_)) => {}
                Err(RecvError::Closed) => return None,
            }
        }
    }))
}

#[async_trait]
impl RunOwner for LocalRunOwner {
    async fn start_run(&self, record: RunRecord, units: Vec<WorkUnit>) -> Result<OwnerEventStream> {
        if record.owner_peer_id != self.inner.mesh.peer_id() {
            return Err(invalid(format!(
                "run {:?} belongs to peer {:?}",
                record.run_id, record.owner_peer_id
            )));
        }
        let run_id = record.run_id.clone();
        let mut run = Run::new(record);
        // Before the first event.
        let events = run.events.subscribe();
        run.enqueue(units, self.inner.config.max_units)?;
        {
            let mut state = self.inner.state();
            state.start(run_id, run)?;
            self.inner.count.send_replace(state.runs.len());
        }
        self.inner.ready.notify_one();
        Ok(follow(events))
    }

    async fn on_receipt(&self, receipt: PackReceipt) -> Result<()> {
        self.inner.accept(None, receipt)
    }

    async fn on_peer_lost(&self, peer_id: &str) -> Result<Vec<WorkUnit>> {
        Ok(self.inner.lose(peer_id).await)
    }

    async fn fold_receipts(&self, run_id: &str, stage: &str) -> Result<Vec<Completion>> {
        let missing = || Error::NotFound(format!("run {run_id:?} has no stage {stage:?}"));
        self.inner.run(run_id, |run| {
            let stage = run.stages.get(stage).ok_or_else(missing)?;
            Ok(fold::fold(&stage.expected, &stage.ports, &stage.receipts))
        })?
    }

    /// The first checkpoint, and one with new `auto_drops`, is in the store when this returns: the dropped
    /// bytes may only go once their record is safe. Others follow with the next regular write. Drops are never
    /// taken back: a record without earlier ones keeps them.
    async fn checkpoint_run(&self, record: &RunRecord) -> Result<()> {
        let (checkpoint, record) = self.inner.run(&record.run_id, |run| {
            run.record.partial_commit = record.partial_commit.clone();
            checkpoint::add_drops(&mut run.record.auto_drops, &record.auto_drops);
            (run.checkpoint.clone(), run.record.clone())
        })?;
        if checkpoint.is_urgent(&record).await { self.inner.save(&record.run_id).await } else { Ok(()) }
    }

    /// End a failed or cancelled run of this owner, or one whose owner is gone. Fails if another owner has it.
    async fn salvage_failed(&self, failed: &FailedRunRecord) -> Result<()> {
        let run_id = &failed.run_id;
        let refs = &*self.inner.refs;
        let stopped = self.inner.run(run_id, |run| {
            let status = if run.record.cancel_requested { RunStatus::Cancelled } else { RunStatus::Failed };
            (run.stop(status), status, run.checkpoint.clone(), run.record.clone())
        });
        let Ok((peers, status, checkpoint, record)) = stopped else {
            let whose = Salvage::Abandoned(self.inner.mesh.peer_id(), self.inner.config.stale_owner);
            return checkpoint::salvage(refs, failed, whose).await;
        };
        self.inner.halt(run_id, peers).await;
        checkpoint.salvage(refs, &record, failed).await?;
        self.inner.run(run_id, |run| run.finish(status, Some(failed.partial_commit.clone())))?;
        self.inner.forget(run_id);
        Ok(())
    }

    async fn cancel(&self, run_id: &str) -> Result<bool> {
        self.inner.cancel(run_id).await
    }
}
