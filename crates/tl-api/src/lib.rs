//! Typed arguments and responses shared by clients and project handlers.
#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize};
use tl_core::{Error, Map};
use tl_run::{CommitId, RunId, StoreId};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Scalar {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Parameters {
    pub positional: Vec<Scalar>,
    pub named: Map<String, Scalar>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Query {
    pub statement: String,
    pub parameters: Parameters,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Target {
    File { path: String, names: Vec<String> },
    Preset(String),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Selection {
    pub target: Target,
    pub from_ref: Option<String>,
    /// One ordered --cache program. Binding to anonymous IDs belongs to tl-plan.
    pub cache: Option<String>,
}

/// The server binds the immutable revisions under the authorized project.
/// Machine paths, executable stages and access grants are never request fields.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub source: tl_run::Preview,
    pub overrides: Map<String, tl_run::Preview>,
    pub selection: Selection,
    pub branch: Option<String>,
    pub local_branch: Option<String>,
    pub user_branch: Option<String>,
    pub locked: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanSummary {
    pub plan_hash: String,
    pub branch: String,
    pub seed: Option<String>,
    pub destination: Option<String>,
    pub generation: u64,
    pub cached: usize,
    pub targets: Vec<String>,
    pub nodes: Vec<PlanNode>,
    pub stages: Vec<PlanStage>,
    pub warnings: Vec<String>,
    pub est_worker_s: Option<f64>,
    pub est_usd: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanNode {
    pub name: String,
    pub outputs: Vec<String>,
    pub state: String,
    pub reasons: Vec<String>,
    pub pending: bool,
    pub pruned: bool,
    pub persistence: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanStage {
    pub name: String,
    pub work: String,
    pub volume: Volume,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Volume {
    Exact { chunks: u64, rows_upper_bound: u64 },
    Dynamic { blocked_by: Vec<String> },
}

/// Session layout. Each stream has one operation in flight. Reserve the
/// first for short requests even when every data stream is out of credit.
pub const SESSION_STREAMS: usize = 4;
pub const FRAME_BYTES: usize = 1 << 20;
pub const WINDOW_FRAMES: u32 = 4;
pub const PROTOCOL_VERSION: u32 = 2;
pub const PLAN_FRAGMENT: u8 = 1;
pub const PLAN_BYTES: usize = 16 * FRAME_BYTES;

/// SDK edit frames carry raw NDJSON fragments and one little-endian u64 byte count.
pub const EDIT_FRAGMENT: u8 = 2;
pub const EDIT_END: u8 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EditAction {
    Append,
    Upsert,
    Delete,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EditRequest {
    pub source: tl_run::Preview,
    pub path: String,
    pub name: String,
    pub branch: Option<String>,
    pub local_branch: Option<String>,
    pub user_branch: Option<String>,
    pub locked: bool,
    pub action: EditAction,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BranchHead {
    pub name: String,
    pub commit: CommitId,
    pub updated_at: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum BranchChange {
    Delete,
    Reset(String),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub store: StoreId,
    pub operation: Operation,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Operation {
    Resources,
    Inspect {
        branch: String,
        query: Query,
        read: Inspection,
    },
    Plan(Box<Plan>),
    Run(Box<Run>),
    OpenActor(Box<OpenActor>),
    Retry(Retry),
    Edit(Box<EditRequest>),
    Observe {
        branch: String,
        run: Option<RunId>,
        mode: Observe,
    },
    CancelRun(RunId),
    Branches,
    ChangeBranch {
        branch: String,
        change: BranchChange,
    },
    Log {
        branch: String,
        limit: u32,
    },
    Sql {
        branch: String,
        query: Query,
    },
    Health {
        watch: bool,
    },
    /// Releases the subscription or pending read on this stream only.
    Cancel,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Health {
    pub store: StoreId,
    pub owner_term: u64,
    pub active_queries: u32,
    pub active_runs: u32,
}

/// Sampled on request. Slot occupancy is scheduler capacity, not CPU usage.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Resources {
    pub health: Health,
    pub execution_slots: usize,
    pub available_slots: usize,
    pub query_slots: usize,
    pub available_queries: usize,
}

/// A successful read ends explicitly. Socket closure is always interruption.
/// SQL streams Arrow IPC with tag 0. Plans stream a single PlanSummary as
/// JSON with tag PLAN_FRAGMENT. Terminal errors invalidate partial results.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Reply {
    Resources(Box<Resources>),
    Snapshot(Box<Snapshot>),
    Ready { version: u32, store: StoreId },
    Health(Health),
    Run(Box<RunInfo>),
    Edited(CommitId),
    Actor(ActorPeer),
    Branch(BranchHead),
    Moved(Option<CommitId>),
    Cancelled(bool),
    History(Box<HistoryEntry>),
    Done,
    Failed(Error),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum RunState {
    Queued,
    Running,
    Succeeded(CommitId),
    Partial(CommitId),
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Status {
    pub run: RunId,
    pub sequence: u64,
    pub state: RunState,
    pub completed_rows: u64,
    pub prefetched_rows: u64,
    pub failed_rows: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Run {
    pub plan: Plan,
    pub expected_plan_hash: Option<String>,
    pub message: String,
    pub detach: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Retry {
    pub branch: String,
    pub run: Option<RunId>,
    pub workers: Option<std::num::NonZeroU32>,
    pub only_errors: bool,
    pub filter: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunInfo {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_of: Option<RunId>,
    pub progress: Status,
    pub branch: String,
    pub git_sha: String,
    pub run_message: String,
    pub plan_hash: String,
    pub failed_commit: Option<CommitId>,
    /// Identifies a failed full-domain assignment. Absence does not imply success.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_node: Option<String>,
    pub workers: Map<String, u32>,
    pub leases: u64,
    pub cached: usize,
    pub error: Option<Error>,
}

impl RunState {
    pub fn terminal(&self) -> bool {
        !matches!(self, Self::Running | Self::Queued)
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Observe {
    Once,
    Watch,
    Wait { timeout_ms: Option<u64> },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryEntry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_of: Option<RunId>,
    pub commit: CommitId,
    pub parent: Option<CommitId>,
    pub branch: String,
    pub run_id: RunId,
    pub git_sha: String,
    pub run_message: String,
    pub status: String,
    pub created_at: u64,
    pub targets: Vec<String>,
    pub keeps: Map<String, String>,
    pub completed_rows: u64,
    pub leases: u64,
}

mod inspection;
pub use inspection::{ColumnInfo, Inspection, PythonInputs, Snapshot, TableInfo, TraceRow};

/// The owner resolves the declaration. No client-supplied module or method.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenActor {
    pub lifetime: String,
    pub resume: bool,
    pub name: String,
    pub source: tl_run::Preview,
    pub branch: Option<String>,
    pub user_branch: Option<String>,
    pub locked: bool,
}

/// Private ticket, consumed only by the authenticated client.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActorPeer {
    pub address: String,
    pub ticket: String,
}

impl std::fmt::Debug for ActorPeer {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("ActorPeer(..)")
    }
}
