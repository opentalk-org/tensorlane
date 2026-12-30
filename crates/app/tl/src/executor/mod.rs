//! Runs units and actor calls of the engine on the worker of this machine.
mod actor;
mod capacity;
mod operators;
mod stages;

use std::sync::Arc;

use async_trait::async_trait;
use tl_core::{Error, Result, invalid, runtime};
use tl_engine::{ActorOutcome, ActorTurn, EngineStores, Feed, UnitExecutor, UnitRequest};
use tl_graph::{OpKind, OpNode};
use tl_types::PackReceipt;
use tl_worker::{FusedStage, HostCapacity, LocalWorker, UnitReport, Worker, WorkerConfig, WorkerMetrics};

pub use capacity::{gpus, usable_gpus};
use operators::Operators;
use stages::Stages;

use crate::paths::Scratch;
use crate::project::Member;
use crate::source::Catalog;

/// Rows and bytes that one stage hands to the next at once.
const MICRO_BATCH: (usize, usize) = (4096, 16 << 20);

pub struct Executor {
    stages: Arc<Stages>,
    operators: Arc<Operators>,
    pub worker: LocalWorker,
    /// Whether code of the project runs in this process.
    compute: bool,
    /// Deleted after everything that uses it.
    _scratch: Scratch,
}

/// Code of a project could read what this process knows, such as its keys.
fn secluded() -> Error {
    Error::PermissionDenied(
        "this server runs no code of projects; start a worker with `tl node`, or set compute = true".into(),
    )
}

impl Executor {
    pub fn new(
        stores: &EngineStores,
        catalog: Arc<Catalog>,
        scratch: Scratch,
        capacity: &HostCapacity,
        member: Option<&Member>,
        compute: bool,
    ) -> Result<Self> {
        let work = scratch.path().join("worker");
        std::fs::create_dir_all(&work).map_err(runtime)?;
        let config = WorkerConfig::new(member.map_or("local", |member| &member.peer), capacity.budget);
        let operators = Arc::new(Operators::new(catalog, capacity.budget));
        let stages = Arc::new(Stages::new(operators.clone(), capacity.budget));
        let worker = LocalWorker::new(config, stores.tables(), stages.clone(), &work)?;
        let worker = match member {
            Some(member) => worker.with_mesh(member.mesh.clone())?,
            None => worker,
        };
        Ok(Self { stages, operators, worker, compute, _scratch: scratch })
    }

    /// Whether this process computes for others now.
    pub fn open(&self) -> bool {
        self.compute && self.worker.is_open()
    }

    pub fn metrics(&self) -> WorkerMetrics {
        self.worker.metrics()
    }

    async fn call(&self, turn: ActorTurn, feed: Option<Feed>) -> Result<ActorOutcome> {
        if !self.compute {
            return Err(secluded());
        }
        actor::invoke(&self.operators, turn, feed).await
    }

    async fn run(&self, chain: Vec<UnitRequest>) -> Result<Vec<PackReceipt>> {
        if !chain.iter().all(|request| self.accepts(&request.operation)) {
            return Err(secluded());
        }
        let mut units: Vec<_> = chain.iter().map(|request| request.unit.clone()).collect();
        // Leaves with this call, also when the engine gives up on it.
        let _open = self.stages.open(chain);
        let reports = if units.len() == 1 {
            vec![self.worker.run_unit(units.remove(0)).await?]
        } else {
            let (micro_batch_rows, micro_batch_bytes) = MICRO_BATCH;
            self.worker.run_fused(FusedStage { stages: units, micro_batch_rows, micro_batch_bytes }).await?
        };
        Ok(reports.into_iter().map(UnitReport::into_receipt).collect())
    }
}

#[async_trait]
impl UnitExecutor for Executor {
    async fn execute(&self, request: UnitRequest) -> Result<PackReceipt> {
        let receipt = self.run(vec![request]).await?.pop();
        receipt.ok_or_else(|| invalid("the worker returned nothing for a unit"))
    }

    fn fuses(&self) -> bool {
        true
    }

    async fn execute_fused(&self, chain: Vec<UnitRequest>) -> Result<Vec<PackReceipt>> {
        self.run(chain).await
    }

    async fn invoke_actor(&self, turn: ActorTurn) -> Result<ActorOutcome> {
        self.call(turn, None).await
    }

    async fn feed_actor(&self, turn: ActorTurn, feed: Feed) -> Result<ActorOutcome> {
        self.call(turn, Some(feed)).await
    }

    fn accepts(&self, op: &OpNode) -> bool {
        self.compute || !matches!(op.kind, OpKind::Compute { .. })
    }

    fn own_run(&self, run_id: &str, owner: &str) {
        self.worker.own_run(run_id, owner.to_owned());
    }

    fn finish_run(&self, run_id: &str) {
        self.worker.finish_run(run_id);
    }

    async fn cancel_run(&self, run_id: &str) -> u64 {
        self.worker.cancel_run(run_id).await
    }
}
