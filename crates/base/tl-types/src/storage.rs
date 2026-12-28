use serde::{Deserialize, Serialize, Serializer};

/// Store bytes as a byte string. An empty sequence would not show what its items are.
pub(crate) fn bytes<S: Serializer>(value: &[u8], to: S) -> Result<S::Ok, S::Error> {
    to.serialize_bytes(value)
}

pub(crate) fn optional_bytes<S: Serializer>(value: &Option<Vec<u8>>, to: S) -> Result<S::Ok, S::Error> {
    match value {
        Some(value) => bytes(value, to),
        None => to.serialize_none(),
    }
}

/// Unkeyed BLAKE3 digest matching 52-byte blob descriptor prefixes.
pub type RawHash = [u8; 32];

/// Content-addressed origin identifier (`u64` prefix of `BLAKE3(origin_url)`; `0` is local).
pub type OriginId = u64;

/// 128-bit UUIDv7 pack or manifest-pack identifier.
pub type PackId = u128;

/// 48-bit unique generation for standalone `> 4 MiB` blobs.
pub type BlobGen = u64;

/// Provider-agnostic conditional-write token (ETag for S3/R2/local, generation for GCS).
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CasToken {
    pub etag: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_gen: Option<String>,
}

/// Uniform CBOR envelope persisted in `refs/*`; `body: None` is a tombstone preserving `gen`.
/// Fields are in RFC 8949 canonical key order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RefEnvelope<T> {
    #[serde(rename = "gen")]
    pub generation: u64,
    pub body: Option<T>,
    pub updated_ms: u64,
}

/// Immutable byte range inside a local or remote object.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Extent {
    pub origin: OriginId,
    pub key: String,
    pub offset: u64,
    pub len: u64,
    pub hash: RawHash,
}

/// Pointer to one `<= 64 KiB` binary CoW B+Tree page in `manifests/<uuid>.mpk`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PagePtr {
    pub origin_idx: u16,
    pub mpk_id: PackId,
    pub offset: u32,
    pub len: u32,
    pub page_hash: u64,
}

/// Authoritative key in a column's `blob_refs` B+Tree (`gen_or_0 == 0` for packed blobs).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlobKey {
    pub blake3: RawHash,
    pub gen_or_0: BlobGen,
}

/// Authoritative physical location of a medium packed blob or standalone large blob.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum BlobLocation {
    Packed { pack_id: PackId, offset: u64, len: u64 },
    Standalone { key: String, len: u64 },
}

/// Authoritative `blob_refs` value resolving origin, access scope, and physical location.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlobExtent {
    pub origin_idx: u16,
    pub scope_id: String,
    pub location: BlobLocation,
}

/// Upstream store descriptor referenced by `Commit::origins`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OriginStore {
    pub id: OriginId,
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
}
