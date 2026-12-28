//! Keys and values of the manifest indexes.
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tl_core::{Result, invalid, runtime};
use tl_types::{
    BlobExtent, BlobKey, BlobLocation, Extent, OriginId, OverlaySlice, PackId, RawHash, VisibilityMask,
};

use crate::cbor::{decode_entry, encode_entry};
use crate::filter::stats::Stats;

/// Value of the row index at a block number.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RowBlock {
    pub start_row_id: u64,
    /// Rows stored in each chunk, visible or not.
    pub rows: u64,
    pub visibility: VisibilityMask,
    /// Later slices win.
    pub overlays: Vec<OverlaySlice>,
    pub writer_lineage: String,
}

/// Value of a column index at a block number.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct ColBlock {
    pub origin_idx: u16,
    pub pack_id: PackId,
    pub scope_id: String,
    pub offset: u64,
    pub len: u64,
    pub blake3: RawHash,
    /// `tl_columns::column_id` of the values, equal for equal values in any encoding.
    pub col_id: RawHash,
    /// Names the chunk in overlays. Projection and compaction keep it.
    pub tag: u64,
    pub stats: Stats,
}

/// Where the row index continues. Stored under the empty key, before all blocks.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Header {
    pub next_block: u64,
    pub next_row_id: u64,
    /// Access scope of the table, which new rows follow even when all others are gone.
    pub scope_id: String,
}

/// Position of a primary key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct Place {
    pub block: u64,
    pub row: u32,
}

pub(crate) fn block_key(block: u64) -> Vec<u8> {
    block.to_be_bytes().to_vec()
}

pub(crate) fn block_number(key: &[u8]) -> Result<u64> {
    key.try_into().map(u64::from_be_bytes).map_err(|_| runtime("malformed block key in a table manifest"))
}

pub(crate) fn blob_key(key: &BlobKey) -> Vec<u8> {
    [&key.blake3[..], &key.gen_or_0.to_be_bytes()].concat()
}

pub(crate) fn parse_blob_key(key: &[u8]) -> Result<BlobKey> {
    let malformed = || runtime("malformed blob key in a table manifest");
    let (hash, generation) = key.split_first_chunk().ok_or_else(malformed)?;
    let gen_or_0 = u64::from_be_bytes(generation.try_into().map_err(|_| malformed())?);
    Ok(BlobKey { blake3: *hash, gen_or_0 })
}

pub(crate) fn pack_key(scope: &str, pack_id: PackId) -> String {
    format!("packs/{scope}/{pack_id:032x}.pk")
}

pub(crate) fn hex(hash: &RawHash) -> String {
    blake3::Hash::from_bytes(*hash).to_hex().to_string()
}

pub(crate) fn origin(origins: &[OriginId], index: u16) -> Result<OriginId> {
    let origin = origins.get(usize::from(index)).copied();
    origin.ok_or_else(|| invalid(format!("origin {index} is not in the commit's origin table")))
}

impl ColBlock {
    pub fn extent(&self, origins: &[OriginId]) -> Result<Extent> {
        Ok(Extent {
            origin: origin(origins, self.origin_idx)?,
            key: pack_key(&self.scope_id, self.pack_id),
            offset: self.offset,
            len: self.len,
            hash: self.blake3,
        })
    }
}

/// Bytes of a blob whose hash is known from its key.
pub(crate) fn blob_extent(key: &BlobKey, blob: &BlobExtent, origins: &[OriginId]) -> Result<Extent> {
    let (object, offset, len) = match &blob.location {
        BlobLocation::Packed { pack_id, offset, len } => (pack_key(&blob.scope_id, *pack_id), *offset, *len),
        BlobLocation::Standalone { key, len } => (key.clone(), 0, *len),
    };
    Ok(Extent { origin: origin(origins, blob.origin_idx)?, key: object, offset, len, hash: key.blake3 })
}

pub(crate) fn encode(value: &impl Serialize) -> Result<Bytes> {
    Ok(encode_entry(value)?.into())
}

pub(crate) fn decode<T: serde::de::DeserializeOwned>(value: &[u8]) -> Result<T> {
    decode_entry(value)
}
