//! Blob packs and 1-RTT range reads (O-D3). Owner: S-data.

use crate::keymap::Run;
use crate::objstore::Store;
use bytes::Bytes;
use fg_model::Result;
use fg_model::formats::Span;
use fg_model::ids::{FileId, Key};
use fg_model::wire::PackFile;
use std::ops::Range;

/// Packs blobs into `p<id>`; a blob over 4 MiB gets its own pack.
pub struct PackWriter {}

impl PackWriter {
    pub fn new(_id: FileId) -> Self {
        todo!("S-data")
    }
    /// The bytes of a blob too large to share a pack, to write as its own.
    pub fn push(&mut self, _hash: Key, _bytes: Bytes) -> Option<Bytes> {
        todo!("S-data")
    }
    pub async fn finish(self, _store: &Store) -> Result<PackFile> {
        todo!("S-data")
    }
}

pub async fn locate(_store: &Store, _runs: &[Run], _hashes: &[Key]) -> Result<Vec<Option<Span>>> {
    todo!("S-data")
}

/// A range of a blob, with 256 KiB read-ahead.
pub async fn read(_store: &Store, _span: Span, _range: Range<u64>) -> Result<Bytes> {
    todo!("S-data")
}
