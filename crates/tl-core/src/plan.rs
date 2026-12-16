use super::*;
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum UnitKey {
    Chunk(Hash),
    Global,
    Bucket(BucketKey),
}
pub type ResolvedUnits = Map<(Option<PortId>, UnitKey), ArtifactId>;
mod pairs {
    use super::*;
    pub fn serialize<S: serde::Serializer>(m: &ResolvedUnits, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.collect_seq(m.iter())
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        d: D,
    ) -> std::result::Result<ResolvedUnits, D::Error> {
        let items: Vec<_> = Deserialize::deserialize(d)?;
        let mut units = ResolvedUnits::new();
        for (key, artifact) in items {
            if units.insert(key, artifact).is_some() {
                return Err(serde::de::Error::custom("duplicate resolved unit"));
            }
        }
        Ok(units)
    }
}
pub type KeepMap = Map<Hash, Hash>;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ChunkVersion {
    pub artifact: Option<ArtifactId>,
    pub writer: Option<LineageId>,
    pub selection: Vec<u8>,
    pub hash: Hash,
    pub rows: u64,
    pub mask: Option<ArtifactId>,
    pub overlay: Option<RefreshOverlay>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RefreshOverlay {
    pub mask: ArtifactId,
    pub delta: ArtifactId,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CheckpointRef {
    pub state: ArtifactId,
    pub input_digest: Hash,
    pub position: u64,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ResolvedTable {
    pub child_ranges: Map<Hash, (usize, usize)>,
    /// Original generator outputs, keyed by parent identity and bound input
    /// digest. An empty vector records a parent that yielded no children.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub base_children: Map<Hash, Vec<ChunkVersion>>,
    /// Once a generator range changes length, append replacements above
    /// every previously assigned position, including hidden base ranges.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_position: Option<u64>,
    pub chunks: Vec<ChunkVersion>,
    pub schema: Schema,
    pub blob_refs: Set<ArtifactId>,
}
impl ResolvedTable {
    /// Only visible chunks participate in scans. Retention and availability
    /// checks also include the original children under active replacements.
    pub fn retained_chunks(&self) -> impl Iterator<Item = &ChunkVersion> {
        self.chunks.iter().chain(self.base_children.values().flatten())
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ResolvedGraph {
    pub nodes: Map<NodeId, ResolvedNode>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ResolvedNode {
    pub canonical_op_hash: Hash,
    pub lineage_hash: Hash,
    pub snapshot_hash: Hash,
    #[serde(with = "pairs")]
    pub ready: ResolvedUnits,
    pub state: NodePlanState,
    pub tables: Map<PortId, ResolvedTable>,
    pub checkpoints: Map<BucketKey, CheckpointRef>,
    pub incomplete: Set<Hash>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodePlanState {
    Cached,
    #[default]
    New,
    Partial(Vec<Reason>),
    Stale(Vec<Reason>),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Reason {
    OpCodeChanged,
    ArgsOrSqlChanged,
    UpstreamChanged,
    NewInputChunks,
    RefreshSlice,
    PriorFailures,
    NonDeterministicActor,
    Evicted,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum CacheRule {
    Keep { node: NodeId, base: NodeId, wildcard: bool },
    Unkeep(Hash),
    Refresh(NodeId, Option<String>),
    Unrefresh(NodeId, Option<String>),
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RetrySpec {
    pub run_id: RunId,
    pub only_errors: bool,
    pub filter: Option<String>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct PlanRequest {
    pub graph: DesiredGraph,
    pub targets: Vec<TargetPort>,
    pub branch: Option<String>,
    pub from_ref: Option<String>,
    pub follow: bool,
    pub retry: Option<RetrySpec>,
    pub cache: Vec<CacheRule>,
    pub expected_plan_hash: Option<Hash>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum WorkKind {
    Chunked(Vec<ChunkVersion>),
    Dynamic,
    Source,
    Bucketed,
    Loop,
    Actor(ActorId),
    LiveStream,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum WorkVolume {
    Exact { chunks: u32, rows_upper_bound: u64 },
    Dynamic { blocked_by: Vec<NodeId> },
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub enum MaskSpec {
    #[default]
    None,
    Hash(Hash),
    /// Apply in statement order. The last matching action wins for each row.
    PushdownSql(Vec<SliceAction>),
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SliceAction {
    Refresh(String),
    Unrefresh(String),
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub enum RowFilter {
    #[default]
    All,
    OnlyFailedRows,
    RetrySql {
        predicate: String,
        only_errors: bool,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StageWork {
    pub node_id: NodeId,
    pub lineage_hash: Hash,
    pub canonical_op_hash: Hash,
    pub work: WorkKind,
    pub volume: WorkVolume,
    pub mask: MaskSpec,
    pub row_filter: RowFilter,
    pub checkpoints: Map<BucketKey, CheckpointRef>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TelemetrySnapshot {
    pub rows: u64,
    pub worker_s: f64,
    pub bytes: u64,
    pub usd: f64,
}
impl TelemetrySnapshot {
    pub fn break_even_days(&self, storage_usd_per_gb_day: f64) -> f64 {
        if self.bytes == 0 || storage_usd_per_gb_day <= 0.0 {
            return f64::INFINITY;
        }
        self.usd * 1e9 / self.bytes as f64 / storage_usd_per_gb_day
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct PlanReport {
    pub cached: usize,
    pub warnings: Vec<String>,
    pub est_worker_s: Option<f64>,
    pub est_usd: Option<f64>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ExecutionPlan {
    pub active: Set<NodeId>,
    pub cache: Vec<CacheRule>,
    pub plan_hash: Hash,
    pub resolved: ResolvedGraph,
    pub stages: Vec<StageWork>,
    pub report: PlanReport,
    pub keep_map: KeepMap,
    pub graph: DesiredGraph,
    pub targets: Vec<TargetPort>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct GitRun {
    pub run_id: RunId,
    pub git_sha: String,
    pub base_git_sha: Option<String>,
    pub dirty_worktree: bool,
    pub run_message: String,
    pub deps_overridden: bool,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CommitManifest {
    pub blob_overflow: Option<ArtifactId>,
    pub id: CommitId,
    pub parent: Option<CommitId>,
    pub branch: String,
    pub created_at: u64,
    #[serde(flatten)]
    pub git: GitRun,
    pub nodes: Map<NodeId, ResolvedNode>,
    pub targets: Vec<TargetPort>,
    pub keep_map: KeepMap,
    pub origin_stores: Map<Hash, CommitId>,
    pub blob_refs: Set<ArtifactId>,
    pub eviction_epoch: u64,
    pub ops: Map<NodeId, Hash>,
    pub metrics: Map<NodeId, TelemetrySnapshot>,
    pub segments: Vec<ArtifactId>,
    pub status: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RefEntry {
    pub commit: CommitId,
    pub updated_at: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PinEntry {
    pub id: String,
    pub path: String,
    pub commit: CommitId,
    pub lineage: Option<LineageId>,
    pub snapshot_hash: Option<Hash>,
    pub objects: Set<ArtifactId>,
    pub created_at: u64,
}
