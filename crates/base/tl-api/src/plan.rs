use super::{CommitId, Deserialize, Map, Serialize, StoreId};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PlanOrigin {
    pub store: StoreId,
    pub commit: CommitId,
    /// Ordered field declarations for each imported output.
    pub ports: Map<String, Vec<String>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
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
    /// Why a run of this plan would be refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refused: Option<String>,
    pub est_worker_s: Option<f64>,
    pub est_usd: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PlanNode {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<PlanOrigin>,
    pub name: String,
    pub outputs: Vec<String>,
    pub state: String,
    pub reasons: Vec<String>,
    pub pending: bool,
    pub pruned: bool,
    pub persistence: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PlanStage {
    pub name: String,
    pub work: String,
    pub volume: Volume,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Volume {
    Exact { chunks: u64, rows_upper_bound: u64 },
    Dynamic { blocked_by: Vec<String> },
}

/// What a run of each file would do now, all with the same frozen code.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanFiles {
    /// That code, for reads of exactly what was planned.
    pub source: crate::Revision,
    /// No checkout: this is the branch head's code.
    pub hosted: bool,
    /// The checkout's `PlanFingerprint` when it was frozen.
    pub fingerprint: Option<String>,
    /// One for each file that defines tables, or none if only the source was asked for.
    pub plans: Vec<FilePlan>,
}

/// A file's plan or why it has none.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FilePlan {
    pub file: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<PlanSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}
