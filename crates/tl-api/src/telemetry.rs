//! Run-local measurements. A commit here is a verified assignment seal.
//! It can contribute to throughput before final branch publication.
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Progress {
    #[serde(default, skip_serializing_if = "tl_core::Map::is_empty")]
    pub nodes: tl_core::Map<String, NodeCapacity>,
    pub known_input_rows_upper_bound: u64,
    pub dynamic_inputs: usize,
    pub completed_stages: usize,
    pub pending_stages: usize,
    pub elapsed_ms: u64,
    pub last_commit_age_ms: Option<u64>,
    pub commits: u64,
    pub commit_latency_ms: Option<f64>,
    pub commits_per_s: f64,
    pub rows_per_s_5m: f64,
    pub rows_per_s_15m: f64,
    pub stage_eta_s: Option<f64>,
    pub stalled: bool,
    /// Live state per graph node ID of every operation this run has started
    /// or reused. Watchers read it instead of the store; it ends with the run.
    #[serde(default, skip_serializing_if = "tl_core::Map::is_empty")]
    pub ops: tl_core::Map<String, OpProgress>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum OpState {
    #[default]
    Running,
    Done,
    Reused,
    Failed,
}

/// Assignments started for one operation and the rows their verified seals hold.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpProgress {
    pub state: OpState,
    pub calls: u64,
    pub rows_sealed: u64,
}

pub use tl_run::NodeCapacity;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Recovery {
    pub stalled_runs: usize,
    pub longest_stall_ms: Option<u64>,
    pub synchronous_replication: bool,
    pub last_verified_export: Option<String>,
    pub protected_git_refs: u64,
}
