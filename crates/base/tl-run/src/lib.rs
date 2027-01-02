//! Store, caller and run identities, Git provenance, inventory and retention data.
//! Values and validation only. No Git or store access.
#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Map, Result, Set, invalid};

pub type RunId = String;
pub type CommitId = Hash;

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StoreId(pub Hash);

impl std::fmt::Display for StoreId {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ArtifactId(pub Hash);

impl std::fmt::Display for ArtifactId {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// A checked, immutable revision. It identifies source, never cached computation.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct GitRevision(String);

/// Immutable source supplied to a preview. Neither form creates a run ref.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Preview {
    Commit(GitRevision),
    Tree(GitRevision),
}

impl GitRevision {
    pub fn parse(hex: &str) -> Result<Self> {
        if hex.len() != 40 || !hex.bytes().all(|c| c.is_ascii_hexdigit()) || hex.bytes().all(|c| c == b'0') {
            return Err(invalid("expected a nonzero full Git SHA"));
        }
        Ok(Self(hex.to_ascii_lowercase()))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for GitRevision {
    type Error = Error;
    fn try_from(s: String) -> Result<Self> {
        Self::parse(&s)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitRun {
    pub run_id: RunId,
    pub git_sha: String,
    pub base_git_sha: Option<String>,
    pub dirty_worktree: bool,
    pub run_message: String,
    pub deps_overridden: bool,
}

/// Constructed by the trusted host after authorization. Never decoded from
/// the client's request. The selected owner must match the store.
#[derive(Clone)]
pub struct Caller {
    pub principal: String,
    pub store: StoreId,
    pub scope: std::sync::Arc<Scope>,
    /// Set when the client may repeat this change.
    pub once: Option<Once>,
}

impl Caller {
    /// This account itself, or the holder of an unrestricted token.
    pub fn unlimited(principal: impl Into<String>, store: StoreId) -> Self {
        Caller { principal: principal.into(), store, scope: Scope::everything(), once: None }
    }

    /// The same one, who brings only what somebody committed to `branch`.
    pub fn committing(&self, branch: &str) -> Self {
        let mut scope = Scope::clone(&self.scope);
        scope.committed.insert(branch.to_owned());
        Caller { scope: scope.into(), ..self.clone() }
    }
}

/// Match both the data commit and the Git keep-ref before releasing a run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunRef {
    pub commit: CommitId,
    pub git_sha: GitRevision,
}

mod once;
pub use once::{Answer, Once};
mod limits;
pub use limits::Limits;
mod scope;
pub use scope::{Scope, covers};
mod retention;
pub use retention::{
    CostPricing, CostSample, Eviction, GcCandidate, GcPolicy, MIN_ORPHAN_GRACE_S, WorkerPricing,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GcPlan {
    pub expected_epoch: u64,
    pub remove: Set<ArtifactId>,
    pub release_runs: Map<RunId, RunRef>,
    pub bytes: u64,
}

pub struct Reclaimed {
    pub deleted_bytes: u64,
    pub release_runs: Map<RunId, RunRef>,
}

/// Immutable upstream identity. A tracking record never contains credentials or a payload grant.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Origin {
    pub store: StoreId,
    pub branch: String,
    pub generation: u64,
    pub commit: CommitId,
    pub git: GitRevision,
}

/// A configured alias and a project. No filesystem paths or arbitrary URLs.
pub fn remote_name(name: &str) -> bool {
    let valid = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b));
    name.split_once(':').is_some_and(|(alias, project)| valid(alias) && valid(project))
}

/// Private tracking identities cannot be expressed as a manifest store
/// alias. The manifest grammar disallows a leading dash.
pub fn override_store(name: &str) -> bool {
    name.strip_prefix("-override:").is_some_and(|s| s.len() == 64 && s.bytes().all(|c| c.is_ascii_hexdigit()))
}

/// Bounded physical inventory of one published branch. The receiving node must
/// verify the encoded bytes and logical IDs against the compiled schema.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourcePack {
    pub origin: Origin,
    pub parent: Option<CommitId>,
    pub expected: Option<Origin>,
    pub git: GitRun,
    pub tables: Map<Hash, Map<String, SourceTable>>,
    pub targets: Vec<(Hash, Option<String>)>,
    pub versions: Map<u64, HistoricalPort>,
    pub delivery: Map<Hash, DeliveryOrder>,
    pub blobs: Map<Hash, Map<Hash, u64>>,
    pub keep_map: Map<Hash, Hash>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryOrder {
    pub scopes: u64,
    pub moved: Vec<(u64, u64)>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalPort {
    pub node: Hash,
    pub port: Option<String>,
    pub commit: CommitId,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceTable {
    pub root: Hash,
    pub namespace: Hash,
    pub alignment: Option<Hash>,
    pub identities: Option<Vec<[u8; 16]>>,
    pub blocks: Vec<u64>,
    pub next_id: u64,
    pub positions: Option<Vec<u64>>,
    pub keys: Map<Hash, String>,
    pub columns: Vec<(ArtifactId, u64, Hash)>,
    pub inline_rows: Map<usize, u64>,
}

/// A process sample attached to run observations. Transfer totals count
/// completed payload bytes in this process, independently of subscriber count.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct NodeUsage {
    /// Internal worker sample. Project this onto just the requested run
    /// before returning an observation to a user.
    #[serde(skip)]
    pub input_rows: Map<RunId, u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build_cache: Option<BuildCache>,
    pub resident_bytes: u64,
    pub available_ram_bytes: u64,
    pub channel_read_bytes: u64,
    pub channel_written_bytes: u64,
    pub free_disk_bytes: u64,
    pub cpu_time_us: Option<u64>,
    pub throttled_us: Option<u64>,
    pub peer_cache_bytes: u64,
    pub cache_read_bytes: u64,
    pub payload_read_bytes: u64,
    pub payload_written_bytes: u64,
    pub pending_uploads: u64,
    pub queued_uploads: u64,
    pub upload_wait_ms: u64,
    pub upload_time_ms: u64,
}

/// Counts from one bounded, read-only scan of a worker's Rust build cache.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct BuildCache {
    pub binaries: u64,
    pub bytes: u64,
    pub invalid_references: u64,
    pub orphaned: u64,
    pub orphaned_bytes: u64,
    pub missing_binaries: u64,
    pub complete: bool,
}

/// Effective capacity at admission after affinity and cgroup restrictions,
/// in the scheduler's units (`tl_job::Capacity`), with the coordinator's view
/// of the node. Build it with `tl_job::Capacity::inventory`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeCapacity {
    pub usage: NodeUsage,
    pub cpu_millis: u32,
    pub ram_bytes: u64,
    pub disk_bytes: u64,
    /// GPU share in thousandths of a device. Zero: the node found no device.
    pub gpu_millis: u32,
    /// Whole devices, `gpu_millis / 1000`: the SQL `workers.gpus` column.
    pub gpus: u32,
    /// GPU memory over all devices. `None` when the node has no GPU or a
    /// device does not report its memory: unknown, never zero.
    pub vram_bytes: Option<u64>,
    pub slots: usize,
    pub available: usize,
    /// The coordinator's wall clock, in Unix milliseconds, when it accepted
    /// the node's latest heartbeat (joined node) or took its usage sample
    /// (embedded pool). Never the node's own clock.
    pub last_seen_ms: u64,
    pub health: NodeHealth,
}

/// Lease state of a live node. The coordinator lists only live nodes: a
/// joined node leaves placement and the inventory as soon as its heartbeat
/// misses the deadline or it drains, and an embedded pool runs inside the
/// owner. A lost or draining node is therefore absent, never listed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeHealth {
    /// At least one compute slot can take a lease.
    Ready,
    /// Every compute slot holds a lease.
    Busy,
    /// No compute slot: scaled to zero, or too small for one default lease.
    Closed,
}

impl NodeHealth {
    pub fn of(slots: usize, available: usize) -> Self {
        match (slots, available) {
            (0, _) => Self::Closed,
            (_, 0) => Self::Busy,
            _ => Self::Ready,
        }
    }
}
