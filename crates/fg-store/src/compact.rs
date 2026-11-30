//! Fragment compaction. Owner: S-data.

use crate::objstore::Store;
use fg_model::Result;
use fg_model::ids::{FileId, TableId};
use fg_model::record::File;
use std::ops::Range;

/// The fragments a compaction wrote and the ones it replaces.
pub struct Compacted {
    pub written: Vec<File>,
    pub replaced: Vec<FileId>,
}

pub async fn compact(
    _store: &Store,
    _t: TableId,
    _v: u64,
    _frags: &[File],
    _ids: Range<u64>,
) -> Result<Compacted> {
    todo!("S-data")
}
