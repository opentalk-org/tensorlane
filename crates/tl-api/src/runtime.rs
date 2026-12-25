//! Pure run/health/observation types shared by clients and project handlers.
use crate::{Failure, NodeCapacity, Operation, Plan, Progress, Recovery, Reply};
use serde::{Deserialize, Serialize};
use tl_core::{Error, Map};
use tl_run::{CommitId, RunId, StoreId};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Health {
    pub store: StoreId,
    pub owner_term: u64,
    pub active_queries: u32,
    pub active_runs: u32,
}

/// Sampled on request. Slot occupancy is scheduler capacity, not CPU usage.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Resources {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery: Option<Recovery>,
    pub nodes: Map<String, NodeCapacity>,
    pub health: Health,
    pub execution_slots: usize,
    pub available_slots: usize,
    pub query_slots: usize,
    pub available_queries: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RunState {
    Queued,
    Running,
    Succeeded(CommitId),
    Partial(CommitId),
    Failed,
    Cancelled,
}

impl RunState {
    pub fn terminal(&self) -> bool {
        !matches!(self, Self::Running | Self::Queued)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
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
pub struct Run<S = tl_run::Preview> {
    #[serde(bound(deserialize = "S: Deserialize<'de> + Default"))]
    pub plan: Plan<S>,
    pub expected_plan_hash: Option<String>,
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub detach: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trial: Option<Trial>,
}

/// Recompute only the first rows of each target into a branch of its own,
/// which replaces the previous try. The plan's branch stays as it is.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Trial {
    pub rows: std::num::NonZeroU64,
    /// Its branch, `try/<branch>` unless named.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub into: Option<String>,
}

impl Trial {
    pub fn branch(tried: &str) -> String {
        format!("try/{tried}")
    }
}

impl<S> Run<S> {
    pub fn with<T>(self, change: impl FnOnce(S) -> T) -> Run<T> {
        let Run { plan, expected_plan_hash, message, detach, trial } = self;
        Run { plan: plan.with(change), expected_plan_hash, message, detach, trial }
    }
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
pub struct RunInfo {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live: Option<Progress>,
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
    /// Every failed assignment, by operation, each in arrival order.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub failures: Map<String, Vec<Failure>>,
    pub workers: Map<String, u32>,
    pub leases: u64,
    pub cached: usize,
    pub error: Option<Error>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Observe {
    Once,
    Watch,
    Wait { timeout_ms: Option<u64> },
}

/// Ordered table streams received by a local store under one publication fence.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pull {
    pub name: String,
    pub commit: CommitId,
    pub slice: Option<String>,
    pub tables: Vec<String>,
}

/// How many operations one `Watch` may follow.
pub const WATCHES: usize = 256;

/// One answer of an operation that `Watch` follows.
#[derive(Debug, Serialize, Deserialize)]
pub struct Event {
    /// Which of the watched operations answers.
    pub of: u32,
    /// Sent back as `since`, the next answer is the one after this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<String>,
    /// `Done` or `Failed` ends this one. The others go on.
    pub reply: Reply,
}

impl Event {
    pub fn new(of: u32, reply: Reply) -> Self {
        let position = match &reply {
            Reply::Delta(delta) => Some(delta.commit_id.clone()),
            Reply::Run(info) => Some(info.progress.sequence.to_string()),
            _ => None,
        };
        Event { of, position, reply }
    }
}

/// What `Watch` can follow changes nothing and ends only with its subject.
pub fn watchable(watched: &[Operation]) -> tl_core::Result<()> {
    let one = |operation: &Operation| {
        matches!(
            operation,
            Operation::Subscribe(_)
                | Operation::Health { watch: true }
                | Operation::Observe { mode: Observe::Watch, .. }
        )
    };
    if (1..=WATCHES).contains(&watched.len()) && watched.iter().all(one) {
        return Ok(());
    }
    let kinds = "tables (Subscribe), runs (Observe with Watch) and Health";
    Err(tl_core::invalid(format!("Watch follows 1 to {WATCHES} of: {kinds}")))
}
