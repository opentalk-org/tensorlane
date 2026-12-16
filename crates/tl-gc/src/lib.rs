//! Pure retention policy over logical inventory and active runs.
#![forbid(unsafe_code)]
use tl_core::{Map, Result, Set};
use tl_run::{ArtifactId, LiveObjectGraph, RunId, RunRef};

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
