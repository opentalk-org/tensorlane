//! Worker runtime: local CPU/GPU/RAM admission, 3-level stage fusion, prefetching, and subprocess execution.
#![forbid(unsafe_code)]

use arrow_array::RecordBatch;
use async_trait::async_trait;
use tl_core::Result;
use tl_graph::Runtime;
use tl_types::{ActorCheckpoint, PackReceipt, PeerId, WorkUnit};

/// Resource reservation enforced locally per worker process across concurrent per-run owners.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AdmissionBudget {
    pub cpu_millis: u32,
    pub ram_bytes: u64,
    pub gpu_millis: u32,
    pub vram_bytes: u64,
    pub disk_bytes: u64,
}

impl AdmissionBudget {
    pub fn fits_within(&self, available: &Self) -> bool {
        self.cpu_millis <= available.cpu_millis
            && self.ram_bytes <= available.ram_bytes
            && self.gpu_millis <= available.gpu_millis
            && self.vram_bytes <= available.vram_bytes
            && self.disk_bytes <= available.disk_bytes
    }
}

/// Worker peer execution limits and prefetch/fusion bounds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerConfig {
    pub peer_id: PeerId,
    pub budget: AdmissionBudget,
    pub prefetch_window: usize,
    pub fused_batch_max_bytes: usize,
    pub fused_batch_max_rows: usize,
    pub tee_ram_cap_bytes: usize,
    pub owner_heartbeat_timeout_ms: u64,
}

/// Contiguous cold `1->1`/filter/bounded `1->N` chain fused in-process in RAM.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FusedStage {
    pub stages: Vec<WorkUnit>,
    pub micro_batch_rows: usize,
    pub micro_batch_bytes: usize,
}

/// Runtime telemetry counters exposed for Prometheus/OTLP and `tl status`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WorkerMetrics {
    pub active_units: u32,
    pub completed_units: u64,
    pub failed_units: u64,
    pub fused_batches: u64,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub tee_spilled_bytes: u64,
}

/// Isolated Python (`tl-python`) or Rust (`rs-worker`) leaf subprocess boundary.
#[async_trait]
pub trait OpProcess: Send + Sync {
    fn runtime(&self) -> Runtime;
    async fn invoke(&self, unit: &WorkUnit, input: RecordBatch) -> Result<RecordBatch>;
    async fn invoke_actor(
        &self,
        checkpoint: &ActorCheckpoint,
        method: &str,
        payload: &[u8],
    ) -> Result<(Vec<u8>, Vec<u8>)>;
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
