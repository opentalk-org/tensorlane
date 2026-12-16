//! Pure retention decisions and exclusive application are distinct contracts.
#![forbid(unsafe_code)]
use tl_core::{Map, Result, Set};
use tl_run::{ArtifactId, CommitId, GitRevision, RunId};

/// Metadata-only inventory shared by store and GC. An artifact can retain
/// other artifacts even when it has no direct readers.
#[derive(Clone, Debug, Default)]
pub struct LiveObjectGraph {
    pub epoch: u64,
    pub protected: Set<ArtifactId>,
    pub objects: Map<ArtifactId, LiveArtifact>,
    pub git_runs: Map<RunId, RunRef>,
    pub live_commits: Set<CommitId>,
}

/// Match both the data commit and the Git keep-ref before releasing a run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunRef {
    pub commit: CommitId,
    pub git_sha: GitRevision,
}

#[derive(Clone, Debug)]
pub struct LiveArtifact {
    pub references: Set<ArtifactId>,
    pub bytes: u64,
    pub created_at_s: u64,
    pub last_access_s: u64,
    pub rebuild_usd: Option<f64>,
}

pub const MIN_ORPHAN_GRACE_S: u64 = 3600;

#[derive(Clone, Debug, Default)]
pub struct ActiveRuns {
    pub runs: Set<RunId>,
    pub reading: Set<ArtifactId>,
    pub pending_uploads: Set<ArtifactId>,
    pub skipped_units: Set<ArtifactId>,
}

#[derive(Clone, Debug)]
pub enum Eviction {
    Manual,
    Ttl { seconds: u64 },
    BreakEven { min_days: f64 },
    Budget { max_bytes: u64, min_break_even_days: f64 },
}

#[derive(Clone, Debug)]
pub struct Retention {
    pub eviction: Eviction,
    pub storage_usd_per_gb_day: f64,
    pub orphan_grace_s: u64,
    pub drop: Set<ArtifactId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GcPlan {
    pub expected_epoch: u64,
    pub remove: Set<ArtifactId>,
    pub release_runs: Map<RunId, RunRef>,
    pub bytes: u64,
}

impl Retention {
    pub fn effective_grace_s(&self) -> u64 {
        self.orphan_grace_s.max(MIN_ORPHAN_GRACE_S)
    }
}

impl ActiveRuns {
    /// An explicit drop request cannot override pins held by running jobs.
    pub fn protects(&self, id: &ArtifactId) -> bool {
        self.reading.contains(id) || self.pending_uploads.contains(id) || self.skipped_units.contains(id)
    }
}

pub trait RetentionPolicy {
    /// Pure. Walk protected roots and active readers transitively. Pending
    /// writes and skipped units stay protected. Fail closed on missing facts.
    /// The minimum orphan grace applies even with a shorter requested grace.
    fn plan_gc(
        graph: &LiveObjectGraph,
        active: &ActiveRuns,
        policy: &Retention,
        now_s: u64,
    ) -> Result<GcPlan>;
}

pub struct Reclaimed {
    pub deleted_bytes: u64,
    pub release_runs: Map<RunId, RunRef>,
}

/// Implemented by the store's exclusive maintenance adapter. It resolves
/// logical artifacts to physical keys and preserves co-packed live artifacts.
pub trait Reclaimer {
    type Tombstone;
    fn tombstone(
        &mut self,
        expected_epoch: u64,
        artifacts: &Set<ArtifactId>,
    ) -> impl Future<Output = Result<Self::Tombstone>> + Send;
    /// The durable tombstone authorizes exactly its recorded set.
    fn delete(&mut self, committed: Self::Tombstone) -> impl Future<Output = Result<u64>> + Send;
}

pub trait Collection {
    /// Dry runs stop before this call. Recheck the epoch and write the durable
    /// tombstone before deleting. Only the repository adapter releases Git refs.
    fn apply_gc(owner: &mut impl Reclaimer, plan: GcPlan) -> impl Future<Output = Result<Reclaimed>> + Send;
}
