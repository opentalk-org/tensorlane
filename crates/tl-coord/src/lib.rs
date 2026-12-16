//! One set of typed store operations for the local host and the server.
#![forbid(unsafe_code)]
use std::sync::Arc;
use tl_core::{Error, Hash, Map, Result, Set, invalid};
use tl_gc::{GcPlan, Reclaimed, Retention};
use tl_graph::{NodeId, TargetPort};
use tl_job::{Capacity, Heartbeat, JobAssignment, JobEvent, JobId, JobTask, Lease, WorkerId};
use tl_net::Dispatch;
use tl_plan::{
    ExecutionPlan, InputSnapshots, KeepMap, NodePlanState, PlanReport, PlanRequest, ProbeResult, ProbeSpec,
    ResolvedGraph,
};
use tl_run::{ArtifactId, CommitId, GitRevision, GitRun, RunId, StoreId};
use tl_sql::Query;
use tl_store::{
    Batches, Catalog, CommitManifest, Edit, Head, PinEntry, PlanningBase, Publication, RefEdit, RefEntry,
    Transfer,
};
use tl_work::{TelemetrySnapshot, WorkVolume};

/// The same owner is assembled in a local host and in each server project.
/// C grants metadata reads. D enqueues jobs on a local node or a joined pool.
pub struct Coordinator<C, D> {
    store: StoreId,
    catalog: C,
    workers: Arc<D>,
}

impl<C: Catalog, D: Dispatch> Coordinator<C, D> {
    pub fn new(store: StoreId, catalog: C, workers: D) -> Self {
        Self { store, catalog, workers: Arc::new(workers) }
    }

    pub fn store(&self) -> &StoreId {
        &self.store
    }

    /// The only path from a compiled request to a plan, for both commands.
    async fn prepare(
        &self,
        caller: &Caller,
        request: &PlanRequest,
    ) -> Result<(ExecutionPlan, Head, PlanningBase)> {
        if caller.store != self.store {
            return Err(Error::PermissionDenied("wrong store".into()));
        }
        let branch = request
            .branch
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| invalid("resolve the project branch before planning"))?;
        let retry = request.retry.as_ref().map(|r| &r.run_id);
        let base = self.catalog.base(branch, request.from_ref.as_deref(), retry).await?;
        let (keys, spec) = tl_plan::derive_keys(request, &base.snapshot())?;
        let (probe, inputs) = self.catalog.probe(&base, &spec).await?;
        let plan = tl_plan::finalize_plan(keys, &probe, &inputs, &base.pricing)?;
        let head =
            Head { branch: branch.into(), expected: base.destination.clone(), eviction_epoch: probe.epoch };
        Ok((plan, head, base))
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
        if request.source.run_id.is_empty() {
            return Err(invalid("missing run identity"));
        }
        GitRevision::parse(&request.source.git_sha)?;
        let (plan, head, base) = self.prepare(caller, &request.plan).await?;
        let scope = RunScope { store: self.store.clone(), head, source: request.source, created_at_s };
        let (scheduler, decisions) = S::start(plan, &scope)?;
        let run = StartedRun { scope, base, scheduler, workers: Arc::clone(&self.workers) };
        Ok((run, decisions))
    }
}

/// Owner-side state. Keep the exact read snapshot for probes and publication.
/// Only an admitted run has access to a worker endpoint.
pub struct StartedRun<S, D> {
    scope: RunScope,
    workers: Arc<D>,
    pub base: PlanningBase,
    pub scheduler: S,
}

impl<S, D: Dispatch> StartedRun<S, D> {
    pub fn scope(&self) -> &RunScope {
        &self.scope
    }

    /// Complete on admission. Job completion arrives independently as a fact.
    pub async fn dispatch(&self, job: JobAssignment) -> Result<()> {
        let scope = &self.scope;
        if job.lease.store != scope.store
            || job.lease.run != scope.source.run_id
            || job.lease.eviction_epoch != scope.head.eviction_epoch
            || !job.git_sha.as_str().eq_ignore_ascii_case(&scope.source.git_sha)
        {
            return Err(Error::PermissionDenied("assignment outside admitted run".into()));
        }
        self.workers.assign(job).await
    }
}

/// Constructed by the trusted host after authorization. Never decoded from
/// the client's request. The selected owner must match the store.
pub struct Caller {
    pub principal: String,
    pub store: StoreId,
}

pub struct PlanSummary {
    pub plan_hash: Hash,
    pub report: PlanReport,
    pub states: Map<NodeId, NodePlanState>,
    pub volumes: Map<NodeId, WorkVolume>,
}

impl From<ExecutionPlan> for PlanSummary {
    fn from(plan: ExecutionPlan) -> Self {
        Self {
            plan_hash: plan.plan_hash,
            report: plan.report,
            states: plan.resolved.nodes.into_iter().map(|(id, n)| (id, n.state)).collect(),
            volumes: plan
                .stages
                .into_iter()
                .filter(|s| !matches!(s.work, tl_work::WorkKind::Actor(_)))
                .map(|s| (s.node_id, s.volume))
                .collect(),
        }
    }
}

/// A single captured revision covers every lease in this run. Retry and
/// expected_plan_hash live in the same PlanRequest used by plan().
pub struct RunRequest {
    pub source: GitRun,
    pub plan: PlanRequest,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RunState {
    Queued,
    Running,
    Succeeded(CommitId),
    Partial(CommitId),
    Failed,
    Cancelled,
}

#[derive(Clone, Debug)]
pub struct Status {
    pub run: RunId,
    pub sequence: u64,
    pub state: RunState,
    pub completed_rows: u64,
    pub prefetched_rows: u64,
    pub failed_rows: u64,
}

pub trait Subscription {
    /// Initial state and subsequent updates cover the same run without gaps.
    /// Dropping this handle removes one subscriber only.
    fn initial(&self) -> &Status;
    fn next(&mut self) -> impl Future<Output = Result<Option<Status>>> + Send;
}

pub trait Runs {
    type Events: Subscription;
    fn plan(
        &self,
        caller: &Caller,
        request: &PlanRequest,
    ) -> impl Future<Output = Result<PlanSummary>> + Send;
    /// No client-side plan required. Validate preconditions before dispatch.
    fn run(&self, caller: &Caller, request: RunRequest) -> impl Future<Output = Result<Self::Events>> + Send;
    fn observe(&self, caller: &Caller, run: &RunId) -> impl Future<Output = Result<Self::Events>> + Send;
    fn cancel(&self, caller: &Caller, run: &RunId) -> impl Future<Output = Result<()>> + Send;
}

pub trait Tables {
    type Stream: Batches;
    fn sql(&self, caller: &Caller, query: Query) -> impl Future<Output = Result<Self::Stream>> + Send;
    fn edit(
        &self,
        caller: &Caller,
        head: Head,
        table: TargetPort,
        change: Edit,
    ) -> impl Future<Output = Result<CommitId>> + Send;
}

pub enum GcResult {
    Preview(GcPlan),
    Applied(Reclaimed),
}

pub trait History {
    fn refs(&self, caller: &Caller) -> impl Future<Output = Result<Map<String, RefEntry>>> + Send;
    fn pins(&self, caller: &Caller) -> impl Future<Output = Result<Vec<PinEntry>>> + Send;
    fn resolve(
        &self,
        caller: &Caller,
        reference: &str,
    ) -> impl Future<Output = Result<CommitManifest>> + Send;
    fn edit_ref(&self, caller: &Caller, edit: RefEdit) -> impl Future<Output = Result<()>> + Send;
    fn gc(
        &self,
        caller: &Caller,
        policy: Retention,
        dry_run: bool,
    ) -> impl Future<Output = Result<GcResult>> + Send;
}

pub trait Transfers {
    fn fetch(
        &self,
        caller: &Caller,
        remote: &StoreId,
        reference: &str,
    ) -> impl Future<Output = Result<RefEntry>> + Send;
    fn pull(
        &self,
        caller: &Caller,
        transfer: Transfer,
        slice: Option<Query>,
    ) -> impl Future<Output = Result<CommitId>> + Send;
    fn plan_push(
        &self,
        caller: &Caller,
        head: &Head,
        manifest: &CommitManifest,
    ) -> impl Future<Output = Result<Transfer>> + Send;
    fn commit_push(
        &self,
        caller: &Caller,
        head: Head,
        transfer: Transfer,
    ) -> impl Future<Output = Result<Publication>> + Send;
}

/// Client operations only. The host grants worker event submission separately.
///
/// ```compile_fail,E0599
/// use tl_coord::StoreApi;
/// use tl_job::JobEvent;
/// use tl_net::WorkerEvents;
/// fn submit(client: &impl StoreApi, event: JobEvent) {
///     client.report(event);
/// }
/// ```
pub trait StoreApi: Runs + Tables + History + Transfers {}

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

impl RunScope {
    pub fn assign(
        &self,
        job: JobId,
        worker: WorkerId,
        generation: u64,
        resources: Capacity,
        task: JobTask,
    ) -> Result<JobAssignment> {
        let lease = Lease {
            store: self.store.clone(),
            run: self.source.run_id.clone(),
            job,
            worker,
            generation,
            eviction_epoch: self.head.eviction_epoch,
        };
        JobAssignment::for_run(&self.source, lease, resources, task)
    }
}

/// The owner merges these selected results into its base manifest, carrying
/// forward only untouched nodes still present in active.
pub struct RunResults {
    pub scope: RunScope,
    pub active: Set<NodeId>,
    pub resolved: ResolvedGraph,
    pub targets: Vec<TargetPort>,
    pub keep_map: KeepMap,
    pub metrics: Map<NodeId, TelemetrySnapshot>,
    pub segments: Vec<ArtifactId>,
    pub outcome: Outcome,
}

pub enum Outcome {
    Complete,
    Partial,
    Failed,
    Cancelled,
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
    Worker(Box<JobEvent>),
    Expired(Lease),
    Probed { request: u64, result: ProbeResult, inputs: InputSnapshots },
    Recorded { lease: Lease, sequence: u64 },
    Published(Publication),
    Cancel,
}

pub enum Decision {
    Dispatch(Box<JobAssignment>),
    Cancel(Lease),
    Record(Vec<JobEvent>),
    Reprobe { request: u64, spec: ProbeSpec },
    Publish(Box<RunResults>),
}
