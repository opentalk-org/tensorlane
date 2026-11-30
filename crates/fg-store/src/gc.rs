//! The GC sweep. Owner: S-data.

use crate::catalog::Catalog;
use crate::objstore::Store;
use fg_model::Result;
use fg_model::rpc::GcReport;

/// What a sweep removes, decided by the coordinator.
pub struct GcPlan {
    pub target: Option<String>,
    pub before: u64,
}

pub async fn sweep(_store: &Store, _catalog: &Catalog, _plan: &GcPlan) -> Result<GcReport> {
    todo!("S-data")
}
