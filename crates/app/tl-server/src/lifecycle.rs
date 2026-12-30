//! Whether a project still takes work. A removal of its data closes it first, waits for what was let in
//! before, and keeps it closed until the data is gone.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::Duration;

use tl_core::{Error, Result, invalid};
use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};
use tokio::time::timeout;

/// The longest wait for work that was let in before. An app may take that long to start.
const DRAIN: Duration = Duration::from_secs(45);

/// Held for as long as a request may still change the project or start something in it.
pub(crate) struct Admitted {
    _work: OwnedRwLockReadGuard<()>,
}

#[derive(Default)]
pub(crate) struct Lifecycle {
    /// Each request reads it, and a removal writes it.
    work: Arc<RwLock<()>>,
    removed: AtomicBool,
}

impl Lifecycle {
    /// Whether the data was removed. Its store stays gone for as long as this process runs.
    pub fn removed(&self) -> bool {
        self.removed.load(SeqCst)
    }

    /// Let a request in, unless somebody removes the data or did so already.
    pub fn admit(&self, project: &str) -> Result<Admitted> {
        // A removal that waits for its turn already has it closed.
        let work = self.work.clone().try_read_owned();
        let work = work.map_err(|_| invalid(format!("the data of {project} is being removed")))?;
        if self.removed() { Err(gone(project)) } else { Ok(Admitted { _work: work }) }
    }

    /// Let nobody in any more, and wait for those who are.
    pub async fn close(self: Arc<Self>, project: &str) -> Result<Closed> {
        let waited = timeout(DRAIN, self.work.clone().write_owned()).await;
        let work = waited.map_err(|_| invalid(format!("{project} still works on something, try again")))?;
        if self.removed() { Err(gone(project)) } else { Ok(Closed { _work: work, of: self }) }
    }
}

/// A project that takes no work. It does again once this is dropped, unless its data is gone for good. One that is
/// only listed may get a new store at any time.
pub(crate) struct Closed {
    _work: OwnedRwLockWriteGuard<()>,
    of: Arc<Lifecycle>,
}

impl Closed {
    pub fn removed(self) {
        self.of.removed.store(true, SeqCst);
    }
}

/// The data of a project that was open here is gone.
pub(crate) fn gone(project: &str) -> Error {
    Error::NotFound(format!("the data of {project} was removed, restart tl ui to make a new store"))
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;

    use super::*;

    #[tokio::test]
    async fn a_removal_closes_the_project_before_it_waits_and_until_it_is_over() {
        let life = Arc::new(Lifecycle::default());
        let first = life.admit("p").unwrap();
        let mut closing = Box::pin(life.clone().close("p"));
        assert!(closing.as_mut().now_or_never().is_none(), "the first request still works");
        assert!(life.admit("p").is_err(), "nobody else comes in meanwhile");
        drop(first);
        let closed = closing.await.unwrap();
        assert!(life.admit("p").is_err());
        drop(closed);
        drop(life.admit("p").expect("the removal failed"));

        life.clone().close("p").await.unwrap().removed();
        assert!(matches!(life.admit("p"), Err(Error::NotFound(_))));
        assert!(matches!(life.clone().close("p").await, Err(Error::NotFound(_))));
    }
}
