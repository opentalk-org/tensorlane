//! Persistent online serving pools, non-blocking ring-buffer shadow-logging,
//! and batched in-flight loop/call metric summaries.
pub(super) mod metrics;
pub(super) mod pool;
pub(super) mod shadow;
