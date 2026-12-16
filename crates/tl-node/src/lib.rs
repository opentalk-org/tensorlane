//! Compute host interfaces used by both local and joined workers.
#![forbid(unsafe_code)]
use tl_core::{Hash, Result, invalid};
use tl_exec::WorkerCall;
use tl_graph::{OpKind, Runtime};
use tl_job::{Capacity, Heartbeat, JobAssignment, JobTask, Lease};
use tl_net::{Dispatch, PeerTicket, WorkerEvents};

pub struct WorkerProfile {
    pub runtime: Runtime,
    pub op_hash: Hash,
    pub abi: String,
    pub resources: Capacity,
}

impl WorkerProfile {
    /// Select workers by executable code, even when KEEP aliases its data identity.
    pub fn from_compute(job: &JobAssignment, abi: String) -> Result<Self> {
        let JobTask::Execute(work) = &job.task else {
            return Err(invalid("expected execution job"));
        };
        work.validate()?;
        let OpKind::Compute { runtime, .. } = work.operation.kind else {
            return Err(invalid("expected compute operation"));
        };
        Ok(Self { runtime, op_hash: work.operation.op_hash.clone(), abi, resources: job.resources.clone() })
    }
}

/// Account for reserved and live memory together. A drained worker receives
/// no new calls. Return an isolated session scoped to the current lease.
pub trait WorkerPool {
    type Session: WorkerCall;
    fn acquire(
        &self,
        lease: &Lease,
        profile: WorkerProfile,
    ) -> impl Future<Output = Result<Self::Session>> + Send;
    fn scale(&self, profile: WorkerProfile, count: u32) -> impl Future<Output = Result<()>> + Send;
    fn drain(&self, profile: WorkerProfile) -> impl Future<Output = Result<()>> + Send;
}

/// Bind a worker event sink at session creation. Local and joined nodes
/// accept the same assignments and cancellation messages through Dispatch.
pub trait ComputeHost: Dispatch {
    /// Install the lifetime-owned progress sink before advertising capacity.
    fn bind(&mut self, events: impl WorkerEvents + 'static) -> Result<()>;
    fn capabilities(&self) -> Heartbeat;
    fn connect_peer(&self, ticket: PeerTicket) -> impl Future<Output = Result<()>> + Send;
}
