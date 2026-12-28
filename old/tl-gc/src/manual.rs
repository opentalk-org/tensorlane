//! Explicit withdrawals: `tl gc --drop` and its protections.
use tl_core::{Result, Set};
use tl_run::{ArtifactId, GcPlan, RunId};

/// Bound of one explicit withdrawal page.
pub const MANUAL_PAGE: usize = 128;

#[derive(Clone, Debug, Default)]
pub struct ActiveRuns {
    pub runs: Set<RunId>,
    pub reading: Set<ArtifactId>,
    pub pending_uploads: Set<ArtifactId>,
    pub skipped_units: Set<ArtifactId>,
}

impl ActiveRuns {
    /// An explicit drop request cannot override pins held by running jobs.
    pub fn protects(&self, id: &ArtifactId) -> bool {
        self.reading.contains(id) || self.pending_uploads.contains(id) || self.skipped_units.contains(id)
    }
}

/// Explicit withdrawals have a closed protection proof from the inventory
/// snapshot. Physical reclamation uses only generations already retired.
pub fn plan_manual_page(
    epoch: u64,
    candidates: impl IntoIterator<Item = (ArtifactId, u64, bool)>,
) -> Result<GcPlan> {
    let mut plan =
        GcPlan { expected_epoch: epoch, remove: Set::new(), release_runs: Default::default(), bytes: 0 };
    let mut seen = Set::new();
    for (i, (id, bytes, protected)) in candidates.into_iter().enumerate() {
        if i >= MANUAL_PAGE || !seen.insert(id.clone()) {
            return Err(tl_core::invalid("oversized or duplicate collection page"));
        }
        if !protected && plan.remove.insert(id) {
            plan.bytes = plan.bytes.checked_add(bytes).ok_or(tl_core::Error::PlanStale)?;
        }
    }
    Ok(plan)
}

/// The bytes an explicit drop of `outputs` stored outputs reclaims. One
/// protected output keeps all of them: a projection is withdrawn whole.
pub fn dropped_bytes(plan: &GcPlan, outputs: usize) -> Option<u64> {
    (plan.remove.len() == outputs).then_some(plan.bytes)
}
