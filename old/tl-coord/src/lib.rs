//! One store owner for local and hosted projects. Previews and runs share preparation.
//! Reads catalog metadata, checks provider scope and dispatches jobs. Scheduler decisions are pure.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
use std::sync::Arc;
use tl_api::RunState;
use tl_catalog::{InputSnapshots, KeepMap, NodePlanState, ProbeResult, ProbeSpec, ResolvedGraph};
use tl_core::{Hash, Map, Result, Set, invalid};
use tl_graph::{NodeId, TargetPort};
use tl_job::{Capacity, Dispatch, Heartbeat, JobAssignment, JobEvent, JobId, JobTask, Lease, WorkerId};
use tl_plan::{ExecutionPlan, PlanReport, PlanRequest};
use tl_run::{ArtifactId, Caller, GcPlan, GitRun, Reclaimed, StoreId};
use tl_store::{Catalog, Head, PlanningBase, Publication};
use tl_work::{TelemetrySnapshot, WorkVolume};

mod dependencies;
pub use dependencies::{
    Cache as DependencyCache, DependencyMap, Edge as DependencyEdge, Scanned as ScannedProject,
    Summary as DependencySummary, map as dependency_map,
};
mod crowd;
mod owner;
mod project;
mod provenance;
pub use crowd::Crowd;
pub use project::{
    Admission, BRANCH_WALK, BranchPages, Build, ComputeSlot, Declaration, DeclarationKind, HistoryPages,
    Launch, LocalLimits, Project, QueryNode, QueryResult, StartActor, StoreTransfer, Turn, UploadNode,
    archived_declarations, authorize_query,
};
pub use provenance::{Provenance, SourcePolicy};
pub use tl_sql::ordered_keys;
mod ranges;
pub use ranges::WorkCursor;

/// Retire this lease generation before cancellation or reassignment.
pub struct ActiveJob {
    assignment: Arc<JobAssignment>,
    next_sequence: Option<u64>,
    committed: Set<tl_work::UnitKey>,
    persisted: Option<tl_graph::PersistMode>,
    built: bool,
    checkpoints: Map<String, tl_work::CheckpointRef>,
}

/// Only events validated against the active assignment can be journaled.
pub struct AcceptedEvent(JobEvent);

impl AcceptedEvent {
    pub fn event(&self) -> &JobEvent {
        &self.0
    }
}

/// The owner acknowledges durable progress after this call succeeds.
pub trait RunJournal {
    fn record(&self, accepted: &[AcceptedEvent]) -> impl Future<Output = Result<()>> + Send;
}

/// The same owner is assembled in a local host and in each server project.
/// C grants metadata reads. D enqueues jobs on a local node or a joined pool.
pub struct Coordinator<C: Catalog, D: Dispatch> {
    store: StoreId,
    catalog: C,
    workers: Arc<D>,
}

/// Owner-side state. Keep the exact read snapshot for probes and publication.
/// Only an admitted run has access to a worker endpoint.
pub struct StartedRun<S, D> {
    scope: RunScope,
    workers: Arc<D>,
    pub base: PlanningBase,
    pub scheduler: S,
}

pub struct PlanSummary {
    pub plan_hash: Hash,
    pub report: PlanReport,
    pub states: Map<NodeId, NodePlanState>,
    pub volumes: Map<NodeId, WorkVolume>,
}

/// One captured revision covers every lease. Preview and run share PlanRequest.
pub struct RunRequest {
    pub source: GitRun,
    pub plan: PlanRequest,
}

impl<C: Catalog, D: Dispatch> Coordinator<C, D> {
    pub fn new(store: StoreId, catalog: C, workers: D) -> Self {
        Self { store, catalog, workers: Arc::new(workers) }
    }

    pub fn store(&self) -> &StoreId {
        &self.store
    }

    /// Only the host holds storage capabilities. The decision sees only
    /// logical inventory. Dry runs stop before requesting exclusive access.
    pub async fn collect(
        &self,
        caller: &Caller,
        provider: &StoreId,
        dry_run: bool,
        inventory: impl AsyncFnOnce() -> Result<u64>,
        decide: impl FnOnce(u64) -> Result<GcPlan>,
        apply: impl AsyncFnOnce(GcPlan) -> Result<Reclaimed>,
    ) -> Result<GcResult> {
        self.check_store(caller, provider)?;
        let epoch = inventory().await?;
        let plan = decide(epoch)?;
        if plan.expected_epoch != epoch {
            return Err(invalid("retention decision has a different inventory epoch"));
        }
        if dry_run {
            return Ok(GcResult::Preview(plan));
        }
        apply(plan).await.map(GcResult::Applied)
    }

    pub async fn plan(&self, caller: &Caller, request: &PlanRequest) -> Result<PlanSummary> {
        let (plan, _, _) = self.prepare(caller, request).await?;
        Ok(plan.into())
    }

    /// Start directly from the captured run. No client-side plan round trip.
    /// No lease is issued if planning fails or the expected hash has drifted.
    pub async fn start_run<S: Scheduler>(
        &self,
        caller: &Caller,
        request: RunRequest,
        created_at_s: u64,
    ) -> Result<(StartedRun<S, D>, Vec<Decision>)> {
        request.validate()?;
        let (plan, head, base) = self.prepare(caller, &request.plan).await?;
        let scope = RunScope { store: self.store.clone(), head, source: request.source, created_at_s };
        let (scheduler, decisions) = S::start(plan, &scope)?;
        let run = StartedRun { scope, base, scheduler, workers: Arc::clone(&self.workers) };
        Ok((run, decisions))
    }
}

impl<S, D: Dispatch> StartedRun<S, D> {
    pub fn scope(&self) -> &RunScope {
        &self.scope
    }

    /// Complete on admission. Job completion arrives independently as a fact.
    pub async fn dispatch(&self, job: JobAssignment) -> Result<()> {
        self.scope.check_assignment(&job)?;
        self.workers.assign(job).await
    }

    pub async fn cancel(&self, lease: &Lease) -> Result<()> {
        self.scope.check_lease(lease)?;
        self.workers.cancel(lease).await
    }
}

impl RunScope {
    pub fn assign(
        &self,
        job: JobId,
        worker: WorkerId,
        generation: u64,
        resources: Capacity,
        task: JobTask,
    ) -> Result<JobAssignment> {
        let lease = self.lease(job, worker, generation);
        JobAssignment::for_run(&self.source, lease, resources, task)
    }

    /// The scheduler registers one entry per new lease, starting at sequence zero.
    pub fn track(&self, assignment: JobAssignment) -> Result<ActiveJob> {
        self.check_assignment(&assignment)?;
        Ok(ActiveJob::new(assignment))
    }
}

impl ActiveJob {
    pub fn revoke(&mut self) {
        self.next_sequence = None;
    }

    /// Reserve each sequence once, including while its journal write is in flight.
    /// Retry a failed write with the same accepted batch. Acknowledge only on success.
    pub fn accept(&mut self, live_epoch: u64, event: JobEvent) -> Result<AcceptedEvent> {
        self.admit(live_epoch, event)
    }
}

pub enum GcResult {
    Preview(GcPlan),
    Applied(Reclaimed),
}

/// Hard requirements already incorporate worker policy overrides.
pub struct Placement {
    pub capacity: Capacity,
    pub region: Option<String>,
    pub labels: Set<String>,
    pub abi: String,
    pub build: bool,
    pub op_hash: Hash,
    pub inputs: Set<ArtifactId>,
}

/// Capture these values once at admission. All subsequent jobs use that revision
/// and epoch. The owner merges unselected graphs when publishing the result.
#[derive(Clone, Debug)]
pub struct RunScope {
    pub store: StoreId,
    pub head: Head,
    pub source: GitRun,
    pub created_at_s: u64,
}

/// Merge these results with untouched active nodes from the base manifest.
pub struct RunResults {
    pub scope: RunScope,
    pub active: Set<NodeId>,
    pub resolved: ResolvedGraph,
    pub targets: Vec<TargetPort>,
    pub keep_map: KeepMap,
    pub metrics: Map<NodeId, TelemetrySnapshot>,
    pub segments_root: Option<Hash>,
    pub outcome: Outcome,
}

pub enum Outcome {
    Complete,
    Partial,
    Failed,
    Cancelled,
}

impl Outcome {
    /// Resolve the proposed outcome only after the catalog replies durably.
    pub fn published(&self, result: Publication) -> Result<RunState> {
        owner::published(self, result)
    }
}

pub trait Scheduler {
    /// Pure. Filter by hard constraints, then rank by data locality, warm
    /// operation, headroom and stable worker identity. None means wait.
    fn select_node(job: &Placement, available: &[Heartbeat]) -> Option<WorkerId>;
    /// Pure transitions. A fully cached plan yields no assignments.
    fn start(plan: ExecutionPlan, scope: &RunScope) -> Result<(Self, Vec<Decision>)>
    where
        Self: Sized;
    fn transition(&mut self, fact: Fact) -> Result<Vec<Decision>>;
}

pub enum Fact {
    Capacity(Heartbeat),
    /// Owner-verified stage seal for ExecutionPlan::complete_stage.
    Completed(Box<tl_plan::StageCompletion>),
    /// The owner supplies the current store epoch independently of the worker.
    Worker {
        live_epoch: u64,
        event: Box<JobEvent>,
    },
    Expired(Lease),
    Probed {
        request: u64,
        result: Box<ProbeResult>,
        inputs: InputSnapshots,
    },
    Recorded {
        lease: Lease,
        sequence: u64,
    },
    Published(Publication),
    Cancel,
}

pub enum Decision {
    Dispatch(Box<JobAssignment>),
    Cancel(Lease),
    Record(Vec<AcceptedEvent>),
    Reprobe { request: u64, spec: ProbeSpec },
    Publish(Box<RunResults>),
}

mod recovery;
pub use recovery::{expire_backup, recover_backup};
