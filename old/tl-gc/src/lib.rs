//! Decide which logical objects to retain using inventory, active runs and supplied time.
//! Pure policy. The store performs deletion under exclusive access.
#![forbid(unsafe_code)]
mod automatic;
mod manual;

// Automatic collection under a retention policy, planned page by page.
pub use automatic::{PLAN_PAGE, eligible_at, eviction_reason, plan_automatic_page, select_candidate};
pub use tl_run::MIN_ORPHAN_GRACE_S;

// Withdrawals a user asked for.
pub use manual::{ActiveRuns, MANUAL_PAGE, dropped_bytes, plan_manual_page};
