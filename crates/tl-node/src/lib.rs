//! Validate assignments and bind compute hosts, worker pools and event reporting.
//! Pool, host and event interfaces grant session, peer and progress access.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
use tl_core::{Hash, Result, invalid};
use tl_graph::{OpKind, Runtime};
use tl_job::{Capacity, Execution, Heartbeat, JobAssignment, JobEvent, JobTask, Lease, WorkerId};
use tl_net::PeerTicket;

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
        work.validate()?;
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
    fn acquire(
        &self,
        lease: &Lease,
        profile: WorkerProfile,
    ) -> impl Future<Output = Result<Self::Session>> + Send;
    fn scale(&self, profile: WorkerProfile, count: u32) -> impl Future<Output = Result<()>> + Send;
    fn drain(&self, profile: WorkerProfile) -> impl Future<Output = Result<()>> + Send;
}

pub trait WorkerEvents: Send + Sync {
    fn heartbeat(&self, capabilities: Heartbeat) -> impl Future<Output = Result<()>> + Send;
    fn report(&self, event: JobEvent) -> impl Future<Output = Result<()>> + Send;
}

/// Bind a worker event sink at session creation. Local and joined nodes
/// use the same event interface. Dispatch is bound at project assembly.
pub trait ComputeHost {
    /// Install the lifetime-owned progress sink before advertising capacity.
    fn bind(&mut self, events: impl WorkerEvents + 'static) -> Result<()>;
    fn capabilities(&self) -> Heartbeat;
    fn connect_peer(&self, ticket: PeerTicket<WorkerId>) -> impl Future<Output = Result<()>> + Send;
}
