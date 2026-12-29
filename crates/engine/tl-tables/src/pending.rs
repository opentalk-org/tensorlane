//! Blobs that were uploaded ahead of the rows that will refer to them.
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tl_core::{Result, invalid, raw_hash, runtime};
use tl_refs::RefKeys;
use tl_types::{BlobExtent, BlobKey, RawHash, decode_cbor, encode_cbor};

use crate::blobs::{BlobValue, described};
use crate::manifest::entry::{blob_extent, hex};
use crate::store::TableStore;

const ATTEMPTS: usize = 16;

/// Body of `refs/pending-blob/<blake3>`. Collection keeps the blob for a grace period after this expires, so
/// that an edit which found it in time can still publish its rows.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingBlob {
    pub key: BlobKey,
    pub blob: BlobExtent,
    pub expires_ms: u64,
}

impl PendingBlob {
    /// Fail if this is not the record of the blob with `hash`.
    fn of(self, hash: &RawHash) -> Result<Self> {
        if self.key.blake3 == *hash {
            Ok(self)
        } else {
            Err(invalid("an upload is recorded under the hash of another one"))
        }
    }
}

impl TableStore {
    /// Store a value of any size, and keep it for `ttl_ms` without a row that refers to it. Returns its
    /// descriptor. A value that waits already is not stored again.
    pub async fn hold_blob(&self, scope: &str, data: Bytes, ttl_ms: u64) -> Result<[u8; 52]> {
        let (hash, len) = (raw_hash(&data), data.len() as u64);
        let name = RefKeys::pending_blob(&hex(&hash));
        let mut own = None;
        for _ in 0..ATTEMPTS {
            let state = self.refs.get(&name).await?;
            let now = self.local().server_time_ms().await?;
            let known = state.body.as_ref().map(|body| decode_cbor::<PendingBlob>(body)).transpose()?;
            let known = known.map(|known| known.of(&hash)).transpose()?;
            let known = match known.filter(|known| known.expires_ms > now) {
                Some(known) if self.is_stored(&known).await? => Some(known),
                _ => None,
            };
            let (key, blob, before) = match (known, &own) {
                (Some(known), _) => (known.key, known.blob, known.expires_ms),
                (None, Some((key, blob))) => (*key, BlobExtent::clone(blob), 0),
                (None, None) => {
                    let value = self.store_values(scope, vec![data.clone()], false).await?.pop();
                    let Some(BlobValue::Stored { key, extent, .. }) = value else {
                        return Err(runtime("a blob was not written"));
                    };
                    own = Some((key, extent.clone()));
                    (key, extent, 0)
                }
            };
            let descriptor = described(&key, len, &blob)?;
            let pending = PendingBlob { key, blob, expires_ms: before.max(now.saturating_add(ttl_ms)) };
            let body = encode_cbor(&pending)?;
            if self.refs.cas(&name, state.token.as_ref(), Some(body.into())).await? {
                return Ok(descriptor);
            }
        }
        Err(runtime("an upload keeps changing"))
    }

    /// An uploaded blob that did not expire and is there.
    pub async fn held_blob(&self, hash: &RawHash) -> Result<Option<(BlobKey, BlobExtent)>> {
        let Some(body) = self.refs.get(&RefKeys::pending_blob(&hex(hash))).await?.body else {
            return Ok(None);
        };
        let pending = decode_cbor::<PendingBlob>(&body)?.of(hash)?;
        let expired = pending.expires_ms <= self.local().server_time_ms().await?;
        let there = !expired && self.is_stored(&pending).await?;
        Ok(there.then_some((pending.key, pending.blob)))
    }

    async fn is_stored(&self, pending: &PendingBlob) -> Result<bool> {
        let extent = blob_extent(&pending.key, &pending.blob, &[0])?;
        let object = self.local().head(&extent.key).await?;
        Ok(object.is_some_and(|object| extent.offset.saturating_add(extent.len) <= object.len))
    }
}
