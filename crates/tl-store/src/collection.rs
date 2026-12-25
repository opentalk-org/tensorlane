use crate::{Cleanup, Retired, Retirement, Store, Usage};
use tl_collect::Footprint;
use tl_core::Result;
use tl_storage::ObjectStore;

impl<S: ObjectStore> Retirement for Store<S> {
    fn retired_bytes(&self) -> Result<u64> {
        self.collector().retired_bytes()
    }
    async fn drain(&self, owner: &Cleanup) -> Result<u64> {
        self.collector().drain(owner).await
    }
}

impl<S: ObjectStore> Usage for Store<S> {
    fn footprint(&self) -> Result<Footprint> {
        self.collector().footprint()
    }
}

impl<S: ObjectStore> Store<S> {
    /// Retire this store, consuming this handle: only its purge remains
    /// callable, and every other handle, lease and grant is stale at once.
    pub fn retire(self, now: u64, drop_backups: bool) -> Result<Retired<S>> {
        Retired::begin(self.owner, now, drop_backups)
    }
}
