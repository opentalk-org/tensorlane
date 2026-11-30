//! Catalog snapshots, restore and reconcile with HEAD checks (O-D11). Owner: S-cat.

use crate::catalog::Catalog;
use crate::objstore::Store;
use fg_model::Result;
use std::path::{Path, PathBuf};

pub async fn snapshot(_cat: &Catalog, _store: &Store, _seq: u64) -> Result<()> {
    todo!("S-cat")
}

pub async fn restore(_store: &Store, _dir: &Path) -> Result<Option<PathBuf>> {
    todo!("S-cat")
}

/// Re-adopts rounds the snapshot missed, HEADing every file of each (O-D11); a missing file
/// stops adoption at that round. Returns the rounds re-adopted.
pub async fn reconcile(_store: &Store, _cat: &Catalog) -> Result<u64> {
    todo!("S-cat")
}
