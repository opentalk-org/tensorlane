//! Segment layout. A segment is sorted rows split into chunks of `CHUNK`
//! rows, each its own immutable artifact. An L0 segment keeps its chunk
//! directory in the catalog record; a compacted shard keeps it in a footer
//! artifact read lazily on first probe. Tiny results live inline.
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tl_core::{Result, digest};
use tl_db::encode;
use tl_run::ArtifactId;

/// Rows per chunk: a probe reads one chunk per distinct key it looks up.
pub(super) const CHUNK: usize = 64;
/// Keys per segment record and inline entries per record. Together they keep
/// a record (filter, directory, inline results) far below the catalog's
/// 1 MiB record limit, however many rows one flush indexes.
const SEGMENT_ROWS: usize = 16_384;
const SEGMENT_INLINE: usize = 2_048;

/// `(argument digest, canonical key bytes, result as Arrow IPC)`.
pub(super) type Row = (String, Vec<u8>, Vec<u8>);
/// `(argument digest, canonical key bytes, inline result)`.
pub(super) type Inline = (String, Vec<u8>, Vec<u8>);
/// A segment record and the artifacts it needs uploaded.
pub(super) type Built = (ValueSegment, Vec<(ArtifactId, Bytes)>);
/// First digest of each chunk and the chunk's artifact.
pub(super) type Directory = Vec<(String, ArtifactId)>;

#[derive(Serialize, Deserialize, Clone, Default)]
pub struct ValueSegment {
    pub(super) low: String,
    pub(super) high: String,
    #[serde(with = "base64_bytes")]
    pub(super) filter: Vec<u8>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub directory: Directory,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) footer: Option<ArtifactId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty", with = "base64_inline")]
    pub(super) inline: Vec<Inline>,
    #[serde(default, skip_serializing_if = "Vec::is_empty", with = "base64_bytes")]
    pub(super) schema: Vec<u8>,
}

impl ValueSegment {
    /// Lay out sorted rows as one or more bounded segments, each with the
    /// artifacts to upload.
    pub(super) fn build_all(
        rows: &[Row],
        inline: Vec<Inline>,
        schema: Vec<u8>,
        footer: bool,
    ) -> Result<Vec<Built>> {
        let pieces = rows.len().div_ceil(SEGMENT_ROWS).max(inline.len().div_ceil(SEGMENT_INLINE)).max(1);
        let mut inline = inline.into_iter();
        (0..pieces)
            .map(|i| {
                let rows =
                    &rows[(i * SEGMENT_ROWS).min(rows.len())..((i + 1) * SEGMENT_ROWS).min(rows.len())];
                let inline: Vec<Inline> = inline.by_ref().take(SEGMENT_INLINE).collect();
                Self::build(rows, inline, schema.clone(), footer)
            })
            .collect()
    }

    /// Lay out sorted rows. Returns the record and the artifacts to upload.
    fn build(rows: &[Row], inline: Vec<Inline>, schema: Vec<u8>, footer: bool) -> Result<Built> {
        let mut items = Vec::new();
        let mut directory = Directory::new();
        for chunk in rows.chunks(CHUNK) {
            let body = Bytes::from(encode(&chunk)?);
            let id = ArtifactId(digest("value-chunk-v1", [&body[..]]));
            directory.push((chunk[0].0.clone(), id.clone()));
            items.push((id, body));
        }
        let digests = rows.iter().map(|r| &r.0).chain(inline.iter().map(|r| &r.0));
        let (low, high) = match (digests.clone().min(), digests.clone().max()) {
            (Some(low), Some(high)) => (low.clone(), high.clone()),
            _ => return Ok((Self::default(), items)),
        };
        let count = rows.len() + inline.len();
        let mut filter = vec![0u8; (count * 2).next_power_of_two().max(64)];
        for d in digests {
            for b in bits(d) {
                let at = (b as usize) % (filter.len() * 8);
                filter[at / 8] |= 1 << (at % 8);
            }
        }
        let mut segment = Self { low, high, filter, inline, schema, ..Self::default() };
        if footer && !directory.is_empty() {
            let body = Bytes::from(encode(&directory)?);
            let id = ArtifactId(digest("value-footer-v1", [&body[..]]));
            items.push((id.clone(), body));
            segment.footer = Some(id);
        } else {
            segment.directory = directory;
        }
        Ok((segment, items))
    }

    pub(super) fn may_contain(&self, digest: &str) -> bool {
        let bits = bits(digest);
        self.low.as_str() <= digest
            && digest <= self.high.as_str()
            && !self.filter.is_empty()
            && bits.iter().all(|b| {
                let at = (*b as usize) % (self.filter.len() * 8);
                self.filter[at / 8] & (1 << (at % 8)) != 0
            })
    }
}

/// The chunk that would hold `digest`, if any.
pub(super) fn chunk_for<'a>(directory: &'a Directory, digest: &str) -> Option<&'a ArtifactId> {
    let after = directory.partition_point(|(first, _)| first.as_str() <= digest);
    after.checked_sub(1).map(|i| &directory[i].1)
}

/// Four filter positions from independent bits of the argument digest.
fn bits(digest: &str) -> [u32; 4] {
    let bytes = blake3::Hash::from_hex(digest).map(|h| *h.as_bytes()).unwrap_or_default();
    std::array::from_fn(|i| u32::from_le_bytes(bytes[4 * i..4 * i + 4].try_into().unwrap_or_default()))
}

/// Binary fields as base64 strings: JSON number arrays would cost 3-4 bytes
/// per byte of filter or result in the catalog record.
mod base64_bytes {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub(crate) fn serialize<S: Serializer>(bytes: &[u8], out: S) -> Result<S::Ok, S::Error> {
        out.serialize_str(&STANDARD.encode(bytes))
    }
    pub(crate) fn deserialize<'d, D: Deserializer<'d>>(input: D) -> Result<Vec<u8>, D::Error> {
        STANDARD.decode(String::deserialize(input)?).map_err(D::Error::custom)
    }
}

/// Inline entries as one base64 string of length-prefixed fields.
mod base64_inline {
    use super::Inline;
    use base64::{Engine, engine::general_purpose::STANDARD};
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub(crate) fn serialize<S: Serializer>(entries: &[Inline], out: S) -> Result<S::Ok, S::Error> {
        let mut buf = Vec::new();
        for (digest, key, value) in entries {
            for field in [digest.as_bytes(), key, value] {
                buf.extend_from_slice(&(field.len() as u32).to_le_bytes());
                buf.extend_from_slice(field);
            }
        }
        out.serialize_str(&STANDARD.encode(buf))
    }
    pub(crate) fn deserialize<'d, D: Deserializer<'d>>(input: D) -> Result<Vec<Inline>, D::Error> {
        let buf = STANDARD.decode(String::deserialize(input)?).map_err(D::Error::custom)?;
        let mut at = 0;
        let mut field = || -> Option<Vec<u8>> {
            let len = u32::from_le_bytes(buf.get(at..at + 4)?.try_into().ok()?) as usize;
            let bytes = buf.get(at + 4..at + 4 + len)?.to_vec();
            at += 4 + len;
            Some(bytes)
        };
        let mut entries = Vec::new();
        while let Some(digest) = field() {
            let parsed = String::from_utf8(digest).ok().zip(field()).zip(field());
            let Some(((digest, key), value)) = parsed else {
                return Err(D::Error::custom("bad inline entry"));
            };
            entries.push((digest, key, value));
        }
        Ok(entries)
    }
}
