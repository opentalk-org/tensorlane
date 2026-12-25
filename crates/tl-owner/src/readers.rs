//! Shared and exclusive holds of a store's readers.
use crate::Owner;
use tl_core::{Error, Result, invalid};
use tokio::sync::{OwnedRwLockReadGuard, RwLockWriteGuard};

/// Try for up to a second. Both holds guard synchronous catalog calls, which
/// also wait for the catalog itself.
fn turn<T>(mut attempt: impl FnMut() -> Option<T>) -> Option<T> {
    for _ in 0..1000 {
        if let Some(held) = attempt() {
            return Some(held);
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    attempt()
}

impl<S> Owner<S> {
    /// Hold the store for one read. Withdrawing an output excludes readers
    /// for one catalog write, which a read waits for.
    pub fn reading(&self) -> Result<OwnedRwLockReadGuard<()>> {
        turn(|| self.readers.clone().try_read_owned().ok()).ok_or(Error::PlanStale)
    }
    /// Keep readers out for one catalog write, never across an await.
    pub fn exclusive(&self) -> Result<RwLockWriteGuard<'_, ()>> {
        turn(|| self.readers.try_write().ok()).ok_or_else(|| invalid("reader holds a generation"))
    }
}
