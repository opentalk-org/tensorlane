//! Validate assignments and bind compute hosts, worker pools and event reporting.
//! Pool, host and event interfaces grant session, peer and progress access.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
#[cfg(target_os = "linux")]
mod assigned;
mod query;
pub use query::query_worker;
#[cfg(all(test, target_os = "linux"))]
#[path = "../../tl-job/tests/assignment/mod.rs"]
mod assignment;
#[cfg(target_os = "linux")]
mod build;
#[cfg(target_os = "linux")]
mod process;
#[cfg(target_os = "linux")]
pub use assigned::launch;
#[cfg(target_os = "linux")]
pub use build::build;
#[cfg(target_os = "linux")]
pub use process::{ProcessWorker, start_actor};
use tl_core::{Hash, Result, invalid};
use tl_exec::{Driver, Progress, Report, Task, WorkerCall};
use tl_graph::{OpKind, Runtime};
use tl_job::{
    Capacity, Dispatch, Execution, Heartbeat, JobAssignment, JobTask, Lease, WorkerEvents, WorkerId,
};
use tl_net::PeerTicket;
use tl_run::GitRevision;
use tl_sql::View;

pub struct WorkerProfile {
    pub runtime: Runtime,
    pub op_hash: Hash,
    pub abi: String,
    pub resources: Capacity,
}

impl WorkerProfile {
    /// Select workers by executable code, even when KEEP aliases its data identity.
    pub fn from_compute(job: &JobAssignment, abi: String) -> Result<(Self, &Execution)> {
        let JobTask::Execute(work) = &job.task else {
            return Err(invalid("expected execution job"));
        };
        job.validate()?;
        if abi.is_empty() {
            return Err(invalid("missing worker ABI"));
        }
        let OpKind::Compute { runtime, .. } = work.operation.kind else {
            return Err(invalid("expected compute operation"));
        };
        Ok((
            Self { runtime, op_hash: work.operation.op_hash.clone(), abi, resources: job.resources.clone() },
            work,
        ))
    }
}

/// Account for reserved and live memory together. A drained worker receives
/// no new calls. Return an isolated session scoped to the current lease.
pub trait WorkerPool {
    type Session: Send;
    /// Reopen the assigned source before serving a call. A revision scopes
    /// the work, while executable and ABI compatibility govern pool reuse.
    fn acquire(
        &self,
        lease: &Lease,
        revision: &GitRevision,
        profile: WorkerProfile,
    ) -> impl Future<Output = Result<Self::Session>> + Send;
    fn scale(&self, profile: WorkerProfile, count: u32) -> impl Future<Output = Result<()>> + Send;
    fn drain(&self, profile: WorkerProfile) -> impl Future<Output = Result<()>> + Send;
}

/// Bind a worker event sink at session creation. Local and joined nodes
/// use the same event interface. Dispatch is bound at project assembly.
pub trait ComputeHost {
    /// Install the lifetime-owned progress sink before advertising capacity.
    fn bind(&mut self, events: impl WorkerEvents + 'static) -> Result<()>;
    fn capabilities(&self) -> Heartbeat;
    fn connect_peer(&self, ticket: PeerTicket<WorkerId>) -> impl Future<Output = Result<()>> + Send;
}

/// Bind the progress path before advertising either a local or a joined node.
/// The returned host is itself a dispatch endpoint.
pub async fn bind<N: ComputeHost + Dispatch>(
    mut host: N,
    events: impl WorkerEvents + Clone + 'static,
) -> Result<N> {
    host.bind(events.clone())?;
    events.heartbeat(host.capabilities()).await?;
    Ok(host)
}

/// Acquire and use the session for the same assignment. The session cannot
/// escape to a later job. Pool selection and validation stay with the node.
pub async fn execute_compute<P: WorkerPool>(
    job: &JobAssignment,
    abi: String,
    pool: &P,
    driver: &impl Driver,
    sql: &impl View,
    progress: &mut impl Progress,
) -> Result<Report>
where
    P::Session: WorkerCall,
{
    let (profile, work) = WorkerProfile::from_compute(job, abi)?;
    let worker = pool.acquire(&job.lease, &job.git_sha, profile);
    driver.execute(task(work, &job.lease), |spec, inputs| sql.view(spec, inputs), worker, progress).await
}

fn task<'a>(work: &'a Execution, lease: &Lease) -> Task<'a> {
    Task {
        execution: &work.execution,
        dependencies: &work.dependencies,
        attempt: lease.generation,
        operation: &work.operation,
        stage: &work.stage,
        units: &work.units,
    }
}
