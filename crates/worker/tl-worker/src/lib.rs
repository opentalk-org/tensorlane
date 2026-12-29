//! Worker runtime: local CPU/GPU/RAM admission, 3-level stage fusion, prefetching, and subprocess execution.
#![forbid(unsafe_code)]

mod admission;
mod background;
mod capacity;
mod exec;
mod fusion;
mod gate;
mod lease;
mod metrics;
mod process;
mod queue;
mod runs;
mod stage;
mod worker;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use tl_core::{Result, invalid};
use tl_exec::Feed;
use tl_graph::Runtime;
use tl_types::{PackReceipt, PeerId, WorkUnit};

pub use admission::{AdmissionBudget, AdmissionController, AdmissionGuard, PrefetchWindow};
pub use capacity::{GpuCapacity, HostCapacity};
pub use exec::{UnitReport, read_receipt};
pub use fusion::FusedStage;
pub use metrics::{
    DEFAULT_METRIC_RING_CAPACITY, LoopMetricPoint, MetricCollector, UnitMetric, WorkerMetrics,
};
pub use process::{FrameMode, Launch, ProcessConfig, Secret, SubprocessOp, UnitEvidence, UnitLogs};
pub use runs::OwnerPulse;
pub use stage::{
    EarlierResult, EarlierTable, InputProvenance, InputSource, InputTable, Operator, RowIdentities,
    ShuffleOutput, StageResolver, StageSpec,
};
pub use worker::LocalWorker;

/// Worker peer execution limits and prefetch/fusion bounds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerConfig {
    pub peer_id: PeerId,
    pub budget: AdmissionBudget,
    /// Units that may prepare their inputs while others run.
    pub prefetch_window: usize,
    /// Largest batch between two stages of a chain: at most 16 MiB and 4,096 rows. A single row that is
    /// larger passes alone.
    pub fused_batch_max_bytes: usize,
    pub fused_batch_max_rows: usize,
    /// Output of one stage that may wait for the store in RAM. More overflows to local disk.
    pub tee_ram_cap_bytes: usize,
    pub owner_heartbeat_timeout_ms: u64,
}

impl WorkerConfig {
    pub fn new(peer_id: impl Into<PeerId>, budget: AdmissionBudget) -> Self {
        Self {
            peer_id: peer_id.into(),
            budget,
            prefetch_window: 8,
            fused_batch_max_bytes: fusion::MAX_BYTES,
            fused_batch_max_rows: fusion::MAX_ROWS,
            tee_ram_cap_bytes: 128 << 20,
            owner_heartbeat_timeout_ms: 5000,
        }
    }
}

/// Isolated Python (`tl-python`) or Rust (`rs-worker`) leaf subprocess boundary.
#[async_trait]
pub trait OpProcess: Send + Sync {
    fn runtime(&self) -> Runtime;
    async fn invoke(&self, unit: &WorkUnit, input: RecordBatch) -> Result<RecordBatch>;
    /// Call `method` of `actor`, which continues from `state`. Returns the next state and the reply.
    async fn invoke_actor(
        &self,
        actor: &str,
        state: Option<&[u8]>,
        method: &str,
        payload: &[u8],
    ) -> Result<(Vec<u8>, Vec<u8>)>;
    /// Do the same while the values of one argument arrive. What a generator yields goes to the feed instead of
    /// the reply, before the caller has the next state.
    async fn feed_actor(
        &self,
        _actor: &str,
        _state: Option<&[u8]>,
        _method: &str,
        _payload: &[u8],
        _feed: Feed,
    ) -> Result<(Vec<u8>, Vec<u8>)> {
        Err(invalid("this process takes no streamed arguments"))
    }
}

/// Peer worker executing prefetched units without holding coordinator leases.
#[async_trait]
pub trait Worker: Send + Sync {
    /// Enforce local CPU/GPU/RAM/disk admission so concurrent owners cannot oversubscribe a node.
    fn admit(&self, required: &AdmissionBudget) -> bool;
    async fn execute_unit(&self, unit: WorkUnit) -> Result<PackReceipt>;
    async fn execute_fused(&self, fused: FusedStage) -> Result<Vec<PackReceipt>>;
    /// Abort all active units for a run whose owner missed its 5s heartbeat deadline.
    async fn on_owner_heartbeat_lost(&self, run_id: &str) -> Result<u64>;
    fn metrics(&self) -> WorkerMetrics;
}
