//! The engine as its peers see it. Every request comes from an authenticated peer, which the store has to name as
//! the owner of the run that it speaks for.
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_mesh::{BatchCommitRequest, BatchCommitResult, PeerService};
use tl_refs::RefKeys;
use tl_run::RunId;
use tl_tables::decode_cbor;
use tl_types::{PackReceipt, PeerId, RunRecord, RunStatus, WorkUnit};

use crate::engine::{Cluster, LocalEngine};
use crate::publish::Candidate;
use crate::run::serve;

/// Runs whose owner is remembered.
const MAX_KNOWN: usize = 1024;
/// A run may end or change hands, so its owner is looked up again after this time.
const TRUSTED: Duration = Duration::from_secs(5);
const SEND_ATTEMPTS: u32 = 10;
const SEND_DELAY: Duration = Duration::from_millis(100);

struct PeerDoor {
    engine: LocalEngine,
    cluster: Cluster,
    /// Owner of each run that this node works for, and when the store said so.
    owners: Mutex<Map<RunId, (PeerId, Instant)>>,
    working: Working,
}

/// A unit of another peer, until its owner knows what became of it.
struct Unreported(LocalEngine);

impl Unreported {
    fn new(engine: &LocalEngine) -> Self {
        engine.services().guests.send_modify(|open| *open += 1);
        Self(engine.clone())
    }
}

impl Drop for Unreported {
    fn drop(&mut self) {
        self.0.services().guests.send_modify(|open| *open -= 1);
    }
}

/// Units that this node runs for others, by run.
type Working = Arc<Mutex<Map<RunId, usize>>>;

/// One such unit. The executor watches the owner of its run until the last one is gone.
struct Guest {
    engine: LocalEngine,
    working: Working,
    run_id: RunId,
}

impl Guest {
    fn enter(engine: &LocalEngine, working: &Working, run_id: &str, owner: &str) -> Self {
        // Under the lock, so that the end of an earlier unit cannot come in between.
        let mut runs = working.lock().unwrap_or_else(PoisonError::into_inner);
        *runs.entry(run_id.to_owned()).or_default() += 1;
        engine.services().executor.own_run(run_id, owner);
        Self { engine: engine.clone(), working: working.clone(), run_id: run_id.to_owned() }
    }
}

impl Drop for Guest {
    fn drop(&mut self) {
        let mut runs = self.working.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(units) = runs.get_mut(&self.run_id) else { return };
        *units -= 1;
        if *units == 0 {
            runs.remove(&self.run_id);
            self.engine.services().executor.finish_run(&self.run_id);
        }
    }
}

impl LocalEngine {
    /// What the mesh calls for the requests of other peers. Pass it to `PeerMesh::serve`.
    pub fn peer_service(&self) -> Result<Arc<dyn PeerService>> {
        let cluster = self.services().cluster.clone();
        let cluster = cluster.ok_or_else(|| invalid("this engine has no mesh"))?;
        Ok(Arc::new(PeerDoor {
            engine: self.clone(),
            cluster,
            owners: Mutex::default(),
            working: Working::default(),
        }))
    }
}

impl LocalEngine {
    /// Wait until the owners of all units that other peers sent here know what became of them.
    pub async fn reported(&self) {
        // The sender lives as long as this engine.
        let mut guests = self.services().guests.subscribe();
        let _none = guests.wait_for(|open| *open == 0).await;
    }
}

impl PeerDoor {
    /// What the store says about a run.
    async fn record(&self, run_id: &str) -> Result<Option<RunRecord>> {
        let state = self.engine.stores().refs().get(&RefKeys::run(run_id)).await?;
        state.body.map(|body| decode_cbor::<RunRecord>(&body)).transpose()
    }

    fn owners(&self) -> MutexGuard<'_, Map<RunId, (PeerId, Instant)>> {
        self.owners.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Fail unless `from` owns an active run.
    async fn check_owner(&self, from: &str, run_id: &str) -> Result<()> {
        let known = self.owners().get(run_id).cloned();
        if known.is_some_and(|(owner, at)| owner == from && at.elapsed() < TRUSTED) {
            return Ok(());
        }
        let asked = Instant::now();
        let record = self.record(run_id).await?;
        let owns = record.is_some_and(|run| run.owner_peer_id == from && run.status == RunStatus::Active);
        let mut owners = self.owners();
        owners.retain(|_, (_, at)| at.elapsed() < TRUSTED);
        if !owns {
            owners.remove(run_id);
            return Err(Error::PermissionDenied(format!("{from:?} does not own run {run_id:?}")));
        }
        if owners.len() < MAX_KNOWN {
            owners.insert(run_id.to_owned(), (from.to_owned(), asked));
        }
        Ok(())
    }

    async fn run(guest: Guest, cluster: Cluster, owner: PeerId, unit: WorkUnit) {
        // A panic is an error of the unit like any other, and its owner has to hear about it.
        let work = tokio::spawn({
            let (engine, unit) = (guest.engine.clone(), unit.clone());
            async move { serve(&engine, unit).await }
        });
        let result = work.await.map_err(runtime).flatten();
        drop(guest);
        // The owner gives the unit to somebody else once this peer fails or gets lost.
        for attempt in 1..=SEND_ATTEMPTS {
            let sent = match &result {
                Ok(receipt) => cluster.mesh.send_receipt(&owner, receipt.clone()).await,
                Err(error) => cluster.mesh.send_failure(&owner, unit.clone(), error.clone()).await,
            };
            match sent {
                Ok(()) | Err(Error::PermissionDenied(_) | Error::NotFound(_)) => return,
                Err(_) => tokio::time::sleep(SEND_DELAY * attempt).await,
            }
        }
    }

    /// Whether `from` may publish this commit for `branch`.
    async fn may_publish(&self, from: &str, branch: &str, request: &BatchCommitRequest) -> Result<bool> {
        let BatchCommitRequest { branch: named, run_id, commit, read_set } = request;
        if named != branch || read_set.branch != branch || commit.git.run_id != *run_id {
            return Ok(false);
        }
        // Never from memory: a run that was cancelled or taken over must not reach the branch.
        Ok(self.record(run_id).await?.is_some_and(|run| {
            run.owner_peer_id == from
                && run.branch == branch
                && run.status == RunStatus::Active
                && !run.cancel_requested
        }))
    }

    async fn publish_one(
        &self,
        branch: &str,
        from: &str,
        request: BatchCommitRequest,
    ) -> Result<BatchCommitResult> {
        let conflict = BatchCommitResult::Conflicted { failed_ref: RefKeys::failed(&request.run_id) };
        if !self.may_publish(from, branch, &request).await? {
            return Ok(conflict);
        }
        let BatchCommitRequest { branch, commit, read_set, .. } = request;
        let candidate = Candidate { branch, commit, read_set, pulse: None };
        // Asked with the token of its own parent, a commit that fits is rebased onto the newest head.
        match self.engine.advance(candidate, None).await {
            Ok(id) => Ok(BatchCommitResult::Accepted(id)),
            Err(Error::PlanStale | Error::PermissionDenied(_)) => Ok(conflict),
            Err(error) => Err(error),
        }
    }
}

#[async_trait]
impl PeerService for PeerDoor {
    async fn dispatch(&self, from: &str, unit: WorkUnit) -> Result<()> {
        self.check_owner(from, &unit.run_id).await?;
        let guest = Guest::enter(&self.engine, &self.working, &unit.run_id, from);
        let (open, work) =
            (Unreported::new(&self.engine), Self::run(guest, self.cluster.clone(), from.to_owned(), unit));
        tokio::spawn(async move {
            work.await;
            drop(open);
        });
        Ok(())
    }

    async fn receipt(&self, from: &str, receipt: PackReceipt) -> Result<()> {
        self.cluster.owner.accept_receipt(from, receipt)
    }

    async fn unit_failed(&self, from: &str, unit: WorkUnit, error: Error) -> Result<()> {
        self.cluster.owner.unit_failed(from, unit, error).await
    }

    /// Every peer may pass on the wish of a user to stop a run of this node, which that peer has authorized.
    /// Only the owner of a run may stop the work that this node does for it.
    async fn cancel(&self, from: &str, run_id: &str) -> Result<bool> {
        if let Some(stopped) = self.engine.stop_here(run_id).await? {
            return Ok(stopped);
        }
        let known = self.owners().get(run_id).cloned();
        let owner = match known {
            Some((owner, _)) if owner == from => Some(owner),
            _ => self.record(run_id).await?.map(|run| run.owner_peer_id),
        };
        match owner {
            Some(owner) if owner == from => {
                self.owners().remove(run_id);
                Ok(self.engine.services().executor.cancel_run(run_id).await > 0)
            }
            Some(_) => Err(Error::PermissionDenied(format!("{from:?} does not own run {run_id:?}"))),
            None => Ok(false),
        }
    }

    async fn publish(
        &self,
        branch: &str,
        batch: Vec<(PeerId, BatchCommitRequest)>,
    ) -> Vec<Result<BatchCommitResult>> {
        let mut results = Vec::with_capacity(batch.len());
        for (from, request) in batch {
            // One that fails says nothing about the others.
            results.push(self.publish_one(branch, &from, request).await);
        }
        // Whoever queued a commit reports what became of it, and may try again.
        let _later = self.engine.fold(branch).await;
        results
    }
}
