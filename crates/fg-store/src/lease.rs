//! The store lease `_coordinator.lock`. Owner: S-cat.

use crate::objstore::Store;
use fg_model::Result;

/// Who holds `_coordinator.lock`.
pub struct Holder {
    pub id: String,
    pub addr: String,
}

/// A held store lease (TTL 30 s), renewed until dropped.
pub struct StoreLease {}

pub async fn acquire(_store: &Store, _holder: Holder, _force: bool) -> Result<StoreLease> {
    todo!("S-cat")
}
