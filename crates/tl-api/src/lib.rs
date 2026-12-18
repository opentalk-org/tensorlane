//! Typed arguments and responses shared by clients and project handlers.
#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize};
use tl_core::{Error, Map};
use tl_run::StoreId;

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

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub store: StoreId,
    pub operation: Operation,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Operation {
    Plan(Box<Plan>),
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
}

/// A successful read ends explicitly. Socket closure is always interruption.
/// SQL streams Arrow IPC with tag 0. Plans stream a single PlanSummary as
/// JSON with tag PLAN_FRAGMENT. Terminal errors invalidate partial results.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Reply {
    Ready { version: u32, store: StoreId },
    Health(Health),
    Done,
    Failed(Error),
}
