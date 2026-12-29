//! `refs/runs/<run_id>` and `refs/failed/<run_id>`: what others see of a run. In a cluster the run owner of the
//! mesh keeps them.
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use tl_core::{Error, Result, runtime};
use tl_mesh::{Mesh, OwnerEvent, OwnerEventStream, RunOwner};
use tl_refs::{RefKeys, Refs};
use tl_run::CommitId;
use tl_tables::{decode_cbor, encode_cbor};
use tl_types::{AutoDropRecord, FailedRunRecord, RunRecord, RunStatus};
use tokio::sync::{Mutex, watch};
use tokio::task::JoinSet;

use super::units::cancelled;
use crate::engine::{LocalEngine, now_ms};

const ATTEMPTS: usize = 8;
/// Heartbeats that may fail in a row. After that, collection treats the packs of the run as garbage.
const MISSED: u32 = 6;

/// Change a ref to what `next` makes of its content, and return what it holds then.
pub(crate) async fn update_ref(
    refs: &dyn Refs,
    key: &str,
    next: impl Fn(Option<&Bytes>) -> Result<Option<Bytes>> + Send + Sync,
) -> Result<Option<Bytes>> {
    for _ in 0..ATTEMPTS {
        let state = refs.get(key).await?;
        let body = next(state.body.as_ref())?;
        if state.body == body || refs.cas(key, state.token.as_ref(), body.clone()).await? {
            return Ok(body);
        }
    }
    Err(runtime(format!("{key} keeps changing")))
}

/// Whether a run may still publish. Cheap to ask, right before a branch moves.
#[derive(Clone)]
pub(crate) struct Pulse {
    engine: LocalEngine,
    run_id: String,
    stop: watch::Receiver<bool>,
    /// When the run started, or the store last confirmed its entry.
    seen_ms: Arc<AtomicU64>,
    lost: Arc<AtomicBool>,
    /// What went wrong last between the run and its store.
    trouble: Arc<std::sync::Mutex<Option<Error>>>,
    limit: Duration,
    entry: Arc<Mutex<Entry>>,
}

impl Pulse {
    /// Fail for a run that was cancelled, or that was silent for so long that its packs may be gone.
    pub fn check(&self) -> Result<()> {
        if *self.stop.borrow() {
            return Err(cancelled());
        }
        let known = match &self.engine.services().cluster {
            Some(cluster) => cluster.owner.checkpoint_age(&self.run_id)?,
            None => None,
        };
        let age = known.unwrap_or_else(|| self.age());
        if self.lost.load(SeqCst) || age >= self.limit {
            // Even if it recovers now, nothing protected its packs in the meantime.
            self.lost.store(true, SeqCst);
            return Err(self.silent());
        }
        Ok(())
    }

    /// Let other peers see who owns the run, unless they can already.
    pub async fn announce(&self) -> Result<()> {
        let mut entry = self.entry.lock().await;
        match &self.engine.services().cluster {
            // The owner sends the heartbeats.
            Some(cluster) => cluster.owner.checkpoint_run(&entry.record).await,
            None => write(self, &mut entry).await,
        }
    }

    /// Keep an error that does not stop the run yet, but may be why it stops later.
    pub fn note<T>(&self, done: Result<T>) {
        if let Err(error) = done {
            *self.trouble.lock().unwrap_or_else(PoisonError::into_inner) = Some(error);
        }
    }

    fn silent(&self) -> Error {
        let trouble = self.trouble.lock().unwrap_or_else(PoisonError::into_inner).clone();
        let why = trouble.map(|error| format!(": {error}")).unwrap_or_default();
        runtime(format!("run {} was out of touch with its store for too long{why}", self.run_id))
    }

    /// By the wall clock, which goes on while a machine sleeps.
    fn age(&self) -> Duration {
        Duration::from_millis(now_ms().saturating_sub(self.seen_ms.load(SeqCst)))
    }
}

/// The entry of a local run, which is written on demand and by the heartbeat.
struct Entry {
    record: RunRecord,
    registered: bool,
    ended: bool,
}

/// The entry of a run in the store. Short runs have none.
pub(crate) struct Presence {
    engine: LocalEngine,
    run_id: String,
    /// Results that the run does not keep.
    pub auto_drops: Vec<AutoDropRecord>,
    /// Everything that is done so far.
    pub partial_commit: Option<CommitId>,
    pub pulse: Pulse,
    /// The heartbeat, or in a cluster the task that listens for a cancellation.
    _tasks: JoinSet<()>,
}

impl Presence {
    pub async fn new(engine: &LocalEngine, record: RunRecord, stop: watch::Receiver<bool>) -> Result<Self> {
        let run_id = record.run_id.clone();
        let cluster = engine.services().cluster.clone();
        let addr = match &cluster {
            Some(cluster) => {
                let peers = cluster.mesh.peers().await?;
                peers.into_iter().find(|peer| peer.peer_id == cluster.mesh.peer_id()).map(|peer| peer.addr)
            }
            None => None,
        };
        let record = RunRecord {
            owner_peer_id: engine.peer_id().to_owned(),
            owner_addr: addr.unwrap_or_default(),
            run_epoch: 1,
            heartbeat_ms: now_ms(),
            status: RunStatus::Active,
            ..record
        };
        let pulse = Pulse {
            engine: engine.clone(),
            run_id: run_id.clone(),
            stop,
            seen_ms: Arc::new(AtomicU64::new(now_ms())),
            lost: Arc::default(),
            trouble: Arc::default(),
            limit: engine.services().heartbeat * MISSED,
            entry: Arc::new(Mutex::new(Entry { record: record.clone(), registered: false, ended: false })),
        };
        let mut tasks = JoinSet::new();
        match &cluster {
            Some(cluster) => {
                let events = cluster.owner.start_run(record, Vec::new()).await?;
                tasks.spawn(follow(pulse.clone(), events));
            }
            None => drop(tasks.spawn(beat(pulse.clone()))),
        }
        Ok(Self {
            engine: engine.clone(),
            run_id,
            auto_drops: Vec::new(),
            partial_commit: None,
            pulse,
            _tasks: tasks,
        })
    }

    /// Make the entry visible with what the run did so far.
    pub async fn save(&self) -> Result<()> {
        {
            let mut entry = self.pulse.entry.lock().await;
            entry.record.auto_drops.clone_from(&self.auto_drops);
            entry.record.partial_commit.clone_from(&self.partial_commit);
        }
        self.pulse.announce().await
    }

    /// The run ended and left its result in a branch, or nothing at all.
    pub async fn finish(self, status: RunStatus, commit: Option<CommitId>) -> Result<()> {
        if let Some(cluster) = &self.engine.services().cluster {
            cluster.mesh.close_run(&self.run_id);
            return cluster.owner.finish(&self.run_id, status, commit).await;
        }
        self.remove().await
    }

    /// Keep what the run has done so far for a retry.
    pub async fn salvage(self, failed: &FailedRunRecord) -> Result<()> {
        if let Some(cluster) = &self.engine.services().cluster {
            cluster.mesh.close_run(&self.run_id);
            return cluster.owner.salvage_failed(failed).await;
        }
        // First the new record: the other order leaves a moment in which nothing protects the data.
        let body = Bytes::from(encode_cbor(failed)?);
        let refs = &**self.engine.stores().refs();
        update_ref(refs, &RefKeys::failed(&self.run_id), |_| Ok(Some(body.clone()))).await?;
        self.remove().await
    }

    async fn remove(&self) -> Result<()> {
        // A heartbeat in progress ends first, and none follows.
        let mut entry = self.pulse.entry.lock().await;
        entry.ended = true;
        if entry.registered {
            update_ref(&**self.engine.stores().refs(), &RefKeys::run(&self.run_id), |_| Ok(None)).await?;
        }
        Ok(())
    }
}

/// Write the entry of a local run with a new heartbeat, and stop the run if somebody asked for that.
async fn write(pulse: &Pulse, entry: &mut Entry) -> Result<()> {
    if entry.ended {
        return Ok(());
    }
    if pulse.lost.load(SeqCst) || pulse.age() >= pulse.limit {
        pulse.lost.store(true, SeqCst);
        return Err(pulse.silent());
    }
    // Before the write, so that a slow store makes the run look older and never younger.
    let now = now_ms();
    entry.record.heartbeat_ms = now;
    let (record, registered) = (&entry.record, entry.registered);
    let merge = |found: Option<&Bytes>| {
        let found = found.map(|body| decode_cbor::<RunRecord>(body)).transpose()?;
        if found.is_none() && registered {
            // Whoever removed it also gave up the packs of this run.
            return Err(Error::PlanStale);
        }
        let asked = record.cancel_requested || found.is_some_and(|found| found.cancel_requested);
        Ok(Some(encode_cbor(&RunRecord { cancel_requested: asked, ..record.clone() })?.into()))
    };
    let refs = pulse.engine.stores().refs();
    let written = match update_ref(&**refs, &RefKeys::run(&record.run_id), merge).await {
        Err(Error::PlanStale) => {
            pulse.lost.store(true, SeqCst);
            return Err(runtime(format!("run {} was given up by somebody else", pulse.run_id)));
        }
        written => written?,
    };
    entry.registered = true;
    pulse.seen_ms.store(now, SeqCst);
    let written = written.map(|body| decode_cbor::<RunRecord>(&body)).transpose()?;
    entry.record.cancel_requested = written.is_some_and(|written| written.cancel_requested);
    if entry.record.cancel_requested {
        pulse.engine.stop_here(&pulse.run_id).await?;
    }
    Ok(())
}

/// Keep the entry of a run fresh until its presence is dropped.
async fn beat(pulse: Pulse) {
    while !pulse.lost.load(SeqCst) {
        tokio::time::sleep(pulse.engine.services().heartbeat).await;
        // One that fails is repeated by the next. Too many of them keep the run from publishing.
        let written = write(&pulse, &mut *pulse.entry.lock().await).await;
        pulse.note(written);
    }
}

/// Pass on what the owner of a clustered run learns about it.
async fn follow(pulse: Pulse, mut events: OwnerEventStream) {
    while let Some(event) = events.next().await {
        match event {
            OwnerEvent::Cancelled | OwnerEvent::Finished { status: RunStatus::Cancelled, .. } => {
                pulse.note(pulse.engine.stop_here(&pulse.run_id).await);
            }
            OwnerEvent::Finished { status: RunStatus::Failed, .. } => pulse.lost.store(true, SeqCst),
            _ => {}
        }
    }
}
