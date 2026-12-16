//! One set of typed store operations for the local host and the server.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
use arrow_array::RecordBatch;
use futures_core::Stream;
use std::sync::Arc;
use tl_core::{Hash, Map, Result, Set};
use tl_gc::{GcPlan, Reclaimed, Retention};
use tl_graph::{NodeId, TargetPort};
use tl_job::{Capacity, Heartbeat, JobAssignment, JobEvent, Lease, WorkerId};
use tl_plan::{ExecutionPlan, PlanReport, PlanRequest};
use tl_run::{ArtifactId, CommitId, GitRun, RunId, StoreId};
use tl_sql::Query;
use tl_store::{
    CommitManifest, Edit, Head, PinEntry, PlanningBase, Publication, RefEdit, RefEntry, Transfer,
};
use tl_work::{
    InputSnapshots, KeepMap, NodePlanState, ProbeResult, ProbeSpec, ResolvedGraph, TelemetrySnapshot,
    WorkVolume,
};

mod owner;
pub use owner::apply_gc;

/// Admission and cancellation must remain available while jobs run.
/// The node sends heartbeats and progress independently.
pub trait Dispatch: Send + Sync {
    fn assign(&self, job: JobAssignment) -> impl Future<Output = Result<()>> + Send;
    fn cancel(&self, lease: &Lease) -> impl Future<Output = Result<()>> + Send;
}

/// Scheduler-owned state for one lease generation. Retire it before
/// requesting cancellation or issuing a replacement lease.
pub struct ActiveJob {
    assignment: JobAssignment,
    next_sequence: Option<u64>,
}

/// Only events validated against the active assignment can be journaled.
pub struct AcceptedEvent(JobEvent);

impl AcceptedEvent {
    pub fn event(&self) -> &JobEvent {
        &self.0
    }
}

/// The owner acknowledges durable progress after this call succeeds.
///
/// ```compile_fail,E0308
/// fn bypass(journal: &impl tl_coord::RunJournal, raw: tl_job::JobEvent) {
///     let _ = journal.record(&[raw]);
/// }
/// ```
pub trait RunJournal {
    fn record(&self, accepted: &[AcceptedEvent]) -> impl Future<Output = Result<()>> + Send;
}

/// The same owner is assembled in a local host and in each server project.
/// C grants metadata reads. D enqueues jobs on a local node or a joined pool.
pub struct Coordinator<C, D> {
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
    type Stream: Stream<Item = Result<RecordBatch>> + Send;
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
    /// The owner supplies the current store epoch independently of the worker.
    Worker {
        live_epoch: u64,
        event: Box<JobEvent>,
    },
    Expired(Lease),
    Probed {
        request: u64,
        result: ProbeResult,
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
