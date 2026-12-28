//! Peer-to-peer cluster transport (`PeerLink`, `memfd`/CUDA IPC), Ray-style per-run ownership, and branch commit batching.
#![forbid(unsafe_code)]

use std::pin::Pin;

use async_trait::async_trait;
use bytes::Bytes;
use futures_core::Stream;
use tl_core::Result;
use tl_run::{CommitId, RunId};
use tl_storage::PeerFetcher;
use tl_types::{
    Commit, Completion, FailedRunRecord, PackId, PackReceipt, PeerId, PeerInfo, ReadSet, RunRecord,
    RunStatus, StageId, UnitKey, WorkUnit,
};

/// Active live data-movement tier selected by `PeerLink` / local transport.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransportTier {
    InProcess,
    Memfd,
    CudaIpc,
    TcpMtls,
    QuicMtls,
    Relay,
}

/// Multiplexed P2P stream or shuffle frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamFrame {
    pub stage: StageId,
    pub partition: u32,
    pub seq: u64,
    pub tier: TransportTier,
    pub payload: Bytes,
    pub end_of_stream: bool,
}

/// Ordered stream of P2P stage or hash-shuffle frames.
pub type FrameStream = Pin<Box<dyn Stream<Item = Result<StreamFrame>> + Send>>;

/// Live lifecycle event emitted by a per-run owner (zero store requests for subscribers).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OwnerEvent {
    Dispatched { unit: UnitKey, peer: PeerId },
    Receipt(PackReceipt),
    Progress { completed_rows: u64, failed_rows: u64 },
    PeerLost(PeerId),
    StallDetected { idle_ms: u64 },
    Cancelled,
    Finished { commit: Option<CommitId>, status: RunStatus },
}

/// Stream of live events from a per-run owner.
pub type OwnerEventStream = Pin<Box<dyn Stream<Item = OwnerEvent> + Send>>;

/// Peer node mesh configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MeshConfig {
    pub peer_id: PeerId,
    pub advertise_addr: String,
    pub region: String,
    pub labels: Vec<String>,
    pub heartbeat_interval_ms: u64,
    pub stale_owner_ms: u64,
    pub stall_timeout_ms: u64,
}

/// Branch commit submitted to the rendezvous-hashed P2P batcher (`H(branch)`) or `inbox/`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchCommitRequest {
    pub branch: String,
    pub run_id: RunId,
    pub commit: Commit,
    pub read_set: ReadSet,
}

/// Result of submitting a commit through P2P batching / `inbox/` fallback.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchCommitResult {
    Accepted(CommitId),
    InboxQueued { entry_key: String, seq: u64 },
    Conflicted { failed_ref: String },
}

/// Same-host cross-process zero-copy transport shared by `tl-mesh` and `tl-worker`.
#[async_trait]
pub trait LocalTransport: Send + Sync {
    async fn send_memfd(&self, channel: &str, bytes: Bytes) -> Result<()>;
    async fn recv_memfd(&self, channel: &str) -> Result<Bytes>;
    async fn send_cuda_ipc(&self, channel: &str, handle: &[u8]) -> Result<()>;
}

/// Cluster membership, `PeerLink` data streams, locality tracking, and `PeerFetcher` serving.
#[async_trait]
pub trait Mesh: PeerFetcher + Send + Sync {
    fn peer_id(&self) -> &str;
    async fn peers(&self) -> Result<Vec<PeerInfo>>;
    /// Rendezvous-hashed `H(branch)` peer for branch commit batching.
    async fn peer_for_branch(&self, branch: &str) -> Result<Option<PeerInfo>>;
    async fn heartbeat(&self, info: &PeerInfo) -> Result<()>;
    async fn dispatch(&self, peer: &str, unit: WorkUnit) -> Result<()>;
    async fn cancel_remote(&self, owner_addr: &str, run_id: &str) -> Result<bool>;
    async fn open_shuffle(&self, run_id: &str, stage: &str, partition: u32) -> Result<FrameStream>;
    async fn push_shuffle(&self, run_id: &str, frame: StreamFrame) -> Result<()>;
    async fn submit_branch_commit(&self, req: BatchCommitRequest) -> Result<BatchCommitResult>;
    async fn advertise_pack(&self, pack_id: PackId) -> Result<()>;
    async fn locate_pack(&self, pack_id: PackId) -> Result<Vec<PeerId>>;
}

/// Ray-style ephemeral per-run owner holding the in-memory DAG queue, receipts, and salvage state.
#[async_trait]
pub trait RunOwner: Send + Sync {
    async fn start_run(&self, record: RunRecord, units: Vec<WorkUnit>) -> Result<OwnerEventStream>;
    async fn on_receipt(&self, receipt: PackReceipt) -> Result<()>;
    /// Re-queue in-flight units owned by a vanished peer for deterministic speculative retry.
    async fn on_peer_lost(&self, peer_id: &str) -> Result<Vec<WorkUnit>>;
    /// Deduplicate `(stage, partition, attempt)` receipts and seal multi-port `Completion`s.
    async fn fold_receipts(&self, run_id: &str, stage: &str) -> Result<Vec<Completion>>;
    async fn checkpoint_run(&self, record: &RunRecord) -> Result<()>;
    async fn salvage_failed(&self, failed: &FailedRunRecord) -> Result<()>;
    async fn cancel(&self, run_id: &str) -> Result<bool>;
}
