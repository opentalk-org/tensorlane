//! A budget shared by every scan of one inspection.
use super::{Deserialize, Error, Result, Serialize, invalid};
use std::{
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

#[derive(Clone, Serialize, Deserialize)]
/// Charges every decoded batch across all physical scans of one inspection.
pub struct InspectionBudget {
    blocks: Option<Range<u64>>,
    #[serde(skip, default = "limit")]
    remaining: Arc<AtomicU64>,
}

fn limit() -> Arc<AtomicU64> {
    Arc::new(AtomicU64::new(32 << 20))
}

impl InspectionBudget {
    pub fn new(blocks: Option<Range<u64>>) -> Self {
        Self { blocks, remaining: limit() }
    }

    /// The blocks to read of a root holding `root` blocks.
    /// A page names at most 4,096 blocks. A whole-input scan streams in
    /// order and is bounded only by the projected-data charge, so a LIMIT or
    /// an early match over any input size stops after the blocks it read.
    pub fn selected(&self, root: u64) -> Result<Range<u64>> {
        let blocks = self.blocks.clone().unwrap_or(0..root);
        if blocks.end > root {
            return Err(Error::PlanStale);
        }
        if blocks.end.saturating_sub(blocks.start) > 4096 {
            return Err(invalid("interactive pages are limited to 4,096 blocks, use tl sql"));
        }
        Ok(blocks)
    }

    pub fn charge(&self, bytes: u64) -> Result<()> {
        self.remaining
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| left.checked_sub(bytes))
            .map_err(|_| {
                invalid("inspection exceeds 32 MiB of scanned data, add LIMIT, select fewer columns or use tl sql")
            })?;
        Ok(())
    }
}
