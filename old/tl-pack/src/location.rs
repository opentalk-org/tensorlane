//! Immutable physical locations of payload extents and the key kinds packs
//! are written under.
use serde::{Deserialize, Serialize};
use tl_core::{Hash, digest};
use tl_run::{ArtifactId, StoreId};

pub const MIB: usize = 1024 * 1024;
// Coalesce reads of one physical generation across gaps up to 1 MiB,
// bounded by 16 MiB per request.
pub const DENSE_GAP: u64 = 1 << 20;
pub const DENSE_SPAN: u64 = 16 << 20;
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Location {
    pub key: String,
    pub etag: String,
    pub offset: u64,
    pub len: u64,
    pub checksum: Hash,
    pub generation: u64,
    pub hint: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub blob_binding: Option<Hash>,
}
impl Location {
    // A subrange cannot be checked against the whole blob checksum. Protect
    // the authoritative extent independently of the descriptor's pack hint.
    pub fn binding(&self, store: &StoreId, id: &ArtifactId) -> Hash {
        digest(
            "blob-location-v1",
            [
                store.0.as_bytes(),
                id.0.as_bytes(),
                self.key.as_bytes(),
                self.etag.as_bytes(),
                &self.offset.to_le_bytes(),
                &self.len.to_le_bytes(),
                self.checksum.as_bytes(),
                &self.generation.to_le_bytes(),
            ],
        )
    }
}

/// Every key segment a pack is written under. Accounting and compaction
/// classify packs by it, so a writer cannot use a kind missing here.
pub const PAYLOAD_KINDS: [&str; 7] =
    ["tables", "blobs/packs", "blobs/standalone", "actors/states", "actors/service", "data/chunks", "edits"];
