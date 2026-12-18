//! Decide which logical objects to retain using inventory, active runs and supplied time.
//! Pure policy. The store performs deletion under exclusive access.
#![forbid(unsafe_code)]
use tl_core::{Result, Set};
use tl_run::{ArtifactId, GcPlan, LiveObjectGraph, Retention, RunId};

pub const MIN_ORPHAN_GRACE_S: u64 = 3600;

#[derive(Clone, Debug, Default)]
pub struct ActiveRuns {
    pub runs: Set<RunId>,
    pub reading: Set<ArtifactId>,
    pub pending_uploads: Set<ArtifactId>,
    pub skipped_units: Set<ArtifactId>,
}

pub fn effective_grace_s(policy: &Retention) -> u64 {
    policy.orphan_grace_s.max(MIN_ORPHAN_GRACE_S)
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
