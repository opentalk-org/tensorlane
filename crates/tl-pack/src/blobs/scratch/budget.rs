//! Node-wide scratch accounting for temporary values.
use super::Files;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use tl_core::{Result, invalid};

// Node-wide scratch across every live pool. Each pool returns its share
// when its last stream releases it, so concurrent streams cannot each
// claim the whole allowance.
static MEMORY_USED: AtomicUsize = AtomicUsize::new(0);
static DISK_USED: AtomicU64 = AtomicU64::new(0);
const MEMORY: usize = 64 << 20;
pub(super) const POOL_MEMORY: usize = 16 << 20;
const DISK: u64 = 64 << 30;

impl Drop for Files {
    fn drop(&mut self) {
        MEMORY_USED.fetch_sub(self.memory, Ordering::AcqRel);
        DISK_USED.fetch_sub(self.disk, Ordering::AcqRel);
    }
}

/// Disk reserved before any byte is written. Released unless installed.
pub(super) struct Claim(pub(super) u64);

impl Claim {
    pub(super) fn disk(len: u64) -> Result<Self> {
        DISK_USED
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(len).filter(|&n| n <= DISK)
            })
            .map_err(|_| invalid("temporary blob disk budget exceeded"))?;
        Ok(Self(len))
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        DISK_USED.fetch_sub(self.0, Ordering::AcqRel);
    }
}

pub(super) fn memory(len: usize) -> bool {
    let fits = |used: usize| used.checked_add(len).filter(|&n| n <= MEMORY);
    MEMORY_USED.try_update(Ordering::AcqRel, Ordering::Acquire, fits).is_ok()
}

#[cfg(test)]
#[test]
fn node_budget_rejects_oversized_claims_and_releases_on_drop() {
    assert!(Claim::disk(DISK + 1).is_err());
    assert!(!memory(MEMORY + 1));
    // A pool that owns a reservation returns it when dropped.
    let mut claim = Claim::disk(1).unwrap();
    let mut files = Files::default();
    files.disk = std::mem::take(&mut claim.0);
    drop(claim);
    drop(files);
    // A double release would wrap the counter far above the budget.
    assert!(DISK_USED.load(Ordering::Acquire) <= DISK);
}
