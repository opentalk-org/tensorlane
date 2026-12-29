//! Blobs by size: inline up to 64 KiB, in packs up to 4 MiB and as objects of their own above that.
use arrow_array::ArrayRef;
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use tl_columns::{BlobHint, read_blob_hint, visible_blobs, write_blob_hint};
use tl_core::{Error, Map, Result, Set, invalid, raw_hash, runtime};
use tl_objects::{Payload, check_key};
use tl_storage::{SlabTier, Storage};
use tl_types::{BlobExtent, BlobKey, BlobLocation, Extent, RawHash, TableRoot};
use uuid::Uuid;

use crate::blocks::{pack_bytes, threads};
use crate::manifest::entry::{blob_extent, blob_key, decode, hex, origin, parse_blob_key};
use crate::manifest::{Index, Manifest, put};
use crate::store::{TableStore, spawned};

const MAX_INLINE: usize = 64 << 10;
const MAX_PACKED: usize = 4 << 20;
const UPLOADS: usize = 8;
/// Names tried for one object.
const ATTEMPTS: usize = 8;

/// Locations of the blobs one column refers to.
pub type BlobRefs = Map<BlobKey, BlobExtent>;

/// A blob value ready to go into a column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BlobValue {
    /// Small enough to be a cell itself.
    Inline(Bytes),
    /// The cell holds `descriptor`, and the column's `BlobRefs` need the entry `(key, extent)`.
    Stored { descriptor: [u8; 52], key: BlobKey, extent: BlobExtent },
}

fn stored(hash: &RawHash, len: usize, hint: BlobHint, extent: BlobExtent) -> Result<BlobValue> {
    // The layout of `tl_columns::blob_descriptor`, which would hash the value again.
    let mut descriptor = [0; 52];
    descriptor[..32].copy_from_slice(hash);
    descriptor[44..].copy_from_slice(&(len as u64).to_le_bytes());
    write_blob_hint(&mut descriptor, hint)?;
    Ok(BlobValue::Stored { descriptor, key: descriptor_key(&descriptor)?, extent })
}

/// Index key a descriptor asks for. An unknown hint counts as packed and is resolved by hash.
fn descriptor_key(descriptor: &[u8]) -> Result<BlobKey> {
    let descriptor: &[u8; 52] =
        descriptor.try_into().map_err(|_| invalid("a blob descriptor has 52 bytes"))?;
    let blake3 = *descriptor.first_chunk().ok_or_else(|| invalid("a blob descriptor has 52 bytes"))?;
    let gen_or_0 = match read_blob_hint(descriptor) {
        Ok(BlobHint::Standalone { generation, .. }) => generation,
        _ => 0,
    };
    Ok(BlobKey { blake3, gen_or_0 })
}

fn same_blob(given: &BlobRefs, key: &BlobKey) -> Option<(BlobKey, BlobExtent)> {
    let exact = given.get_key_value(key);
    let any =
        || given.range(BlobKey { gen_or_0: 0, ..*key }..).next().filter(|(k, _)| k.blake3 == key.blake3);
    exact.or_else(any).map(|(key, extent)| (*key, extent.clone()))
}

impl TableStore {
    pub async fn write_blob_value(&self, scope: &str, data: Bytes) -> Result<BlobValue> {
        let value = self.write_blob_values(scope, vec![data]).await?.pop();
        value.ok_or_else(|| runtime("a blob was not written"))
    }

    /// Store values in order. Medium ones share packs, and equal ones are stored once.
    pub async fn write_blob_values(&self, scope: &str, values: Vec<Bytes>) -> Result<Vec<BlobValue>> {
        let hash = |data: Bytes| async {
            // An inline value needs no name.
            let hash = if data.len() > MAX_INLINE {
                let data = data.clone();
                Some(spawned(async move { Ok(raw_hash(&data)) }).await?)
            } else {
                None
            };
            Ok::<_, Error>((hash, data))
        };
        let values: Vec<_> = stream::iter(values).map(hash).buffered(threads()).try_collect().await?;
        let named: Map<RawHash, Bytes> =
            values.iter().filter_map(|(hash, data)| Some(((*hash)?, data.clone()))).collect();
        let (medium, large): (Vec<_>, Vec<_>) =
            named.into_iter().partition(|(_, data)| data.len() <= MAX_PACKED);
        let bodies = medium.iter().map(|(hash, data)| (data.clone(), *hash)).collect();
        let mut done = Map::new();
        for ((hash, data), (pack_id, place)) in medium.iter().zip(pack_bytes(self, scope, bodies).await?) {
            let location = BlobLocation::Packed { pack_id, offset: place.offset, len: place.len };
            let offset = u32::try_from(place.offset).map_err(runtime)?;
            let hint = BlobHint::Packed { origin_idx: 0, scope_idx: 0, offset, pack_tag: pack_id as u16 };
            let extent = BlobExtent { origin_idx: 0, scope_id: scope.to_owned(), location };
            done.insert(*hash, stored(hash, data.len(), hint, extent)?);
        }
        let uploads = large.into_iter().map(|(hash, data)| self.upload_blob(scope, hash, data));
        let uploads: Vec<_> = uploads.collect();
        done.extend(stream::iter(uploads).buffer_unordered(UPLOADS).try_collect::<Vec<_>>().await?);
        let value = |(hash, data): (Option<RawHash>, _)| {
            hash.and_then(|hash| done.get(&hash).cloned()).unwrap_or(BlobValue::Inline(data))
        };
        Ok(values.into_iter().map(value).collect())
    }

    /// Store a blob as an object of its own. A fresh generation in its name makes sure that a blob written
    /// again never takes the name of one that collection is deleting.
    async fn upload_blob(&self, scope: &str, hash: RawHash, data: Bytes) -> Result<(RawHash, BlobValue)> {
        if scope.contains('/') || check_key(scope).is_err() {
            return Err(invalid(format!("invalid blob scope {scope:?}")));
        }
        for _ in 0..ATTEMPTS {
            // UUIDv7 ends in 62 random bits.
            let generation = (Uuid::now_v7().as_u128() as u64 & ((1 << 48) - 1)).max(1);
            let key = format!("blobs/{scope}/{}-{generation}.blob", hex(&hash));
            if self.local().put_if_absent(&key, data.clone()).await?.is_none() {
                continue;
            }
            let location = BlobLocation::Standalone { key, len: data.len() as u64 };
            let extent = BlobExtent { origin_idx: 0, scope_id: scope.to_owned(), location };
            let hint = BlobHint::Standalone { origin_idx: 0, scope_idx: 0, generation };
            return Ok((hash, stored(&hash, data.len(), hint, extent)?));
        }
        Err(runtime(format!("no free name for blob {}", hex(&hash))))
    }

    /// Where the blob behind a descriptor of this column is stored, for `Storage::read` or `read_stream`.
    pub async fn resolve_blob(&self, table: &TableRoot, column: usize, descriptor: &[u8]) -> Result<Extent> {
        let found = self.find_blob(&Manifest::open(table)?, column, &descriptor_key(descriptor)?).await?;
        let (key, blob) = found.ok_or_else(|| invalid(format!("column {column} has no such blob")))?;
        blob_extent(&key, &blob, &self.origins)
    }

    /// The entry of `key`, or any other copy of the same content.
    async fn find_blob(
        &self,
        manifest: &Manifest,
        column: usize,
        key: &BlobKey,
    ) -> Result<Option<(BlobKey, BlobExtent)>> {
        let index = Index::Blobs(column);
        if let Some(value) = manifest.get(self, index, &blob_key(key)).await? {
            return Ok(Some((*key, decode(&value)?)));
        }
        let start = blob_key(&BlobKey { gen_or_0: 0, ..*key });
        let end = blob_key(&BlobKey { gen_or_0: u64::MAX, ..*key });
        let other = manifest.scan(self, index, start..end).try_next().await?;
        other.map(|(key, value)| Ok((parse_blob_key(&key)?, decode(&value)?))).transpose()
    }

    /// Entries for the descriptors in `array`, which came from `column` of a table in `source`. Pass them
    /// on when writing the untouched descriptors to another table. Reads no payload.
    pub async fn pass_through_blobs(
        &self,
        source: &TableStore,
        table: &TableRoot,
        column: usize,
        array: &ArrayRef,
    ) -> Result<BlobRefs> {
        let manifest = Manifest::open(table)?;
        let mut refs = source.lookup(&manifest, column, &BlobRefs::new(), array).await?;
        for blob in refs.values_mut() {
            let store = origin(&source.origins, blob.origin_idx)?;
            let here = self.origins.iter().position(|&known| known == store);
            let here =
                here.ok_or_else(|| invalid(format!("origin {store:x} is missing from the origin table")))?;
            blob.origin_idx = here as u16;
        }
        Ok(refs)
    }

    /// Entries for those descriptors in `array` that `column` refers to.
    pub async fn find_blobs(&self, table: &TableRoot, column: usize, array: &ArrayRef) -> Result<BlobRefs> {
        let manifest = &Manifest::open(table)?;
        let wanted = visible_blobs(array).map(descriptor_key).collect::<Result<Set<_>>>()?;
        let lookups =
            wanted.into_iter().map(|key| async move { self.find_blob(manifest, column, &key).await });
        let found = stream::iter(lookups.collect::<Vec<_>>()).buffer_unordered(64);
        found.try_filter_map(|found| std::future::ready(Ok(found))).try_collect().await
    }

    /// Copy blobs to another store, and return their entries there.
    pub async fn copy_blobs(&self, to: &TableStore, scope: &str, blobs: BlobRefs) -> Result<BlobRefs> {
        let stored = |location| BlobExtent { origin_idx: 0, scope_id: scope.to_owned(), location };
        let packed = |blob: &BlobExtent| matches!(blob.location, BlobLocation::Packed { .. });
        let (medium, large): (Vec<_>, Vec<_>) = blobs.into_iter().partition(|(_, blob)| packed(blob));
        let mut copied = BlobRefs::new();
        // Up to 4 MiB each, so a group stays below 64 MiB.
        for group in medium.chunks(16) {
            let extents = group.iter().map(|(key, blob)| blob_extent(key, blob, &self.origins));
            let extents: Vec<_> = extents.collect::<Result<_>>()?;
            let bodies = self.storage().read_with_tier(&extents, SlabTier::Bypass).await?;
            let bodies = bodies.into_iter().zip(group).map(|(data, (key, _))| (data, key.blake3)).collect();
            for ((key, _), (pack_id, place)) in group.iter().zip(pack_bytes(to, scope, bodies).await?) {
                let location = BlobLocation::Packed { pack_id, offset: place.offset, len: place.len };
                copied.insert(*key, stored(location));
            }
        }
        let uploads = large.into_iter().map(|(key, blob)| async move {
            let extent = blob_extent(&key, &blob, &self.origins)?;
            let object = format!("blobs/{scope}/{}-{}.blob", hex(&key.blake3), key.gen_or_0);
            // The stream checks the content, and its error discards the upload.
            let stream = self.storage().read_stream(&extent, None).await?;
            to.local().put(&object, Payload::Stream { len: extent.len, stream }).await?;
            Ok::<_, Error>((key, stored(BlobLocation::Standalone { key: object, len: extent.len })))
        });
        let uploads = stream::iter(uploads.collect::<Vec<_>>()).buffer_unordered(UPLOADS);
        copied.extend(uploads.try_collect::<Vec<_>>().await?);
        Ok(copied)
    }

    /// Resolve every descriptor in `array` from `given` or else from the table.
    pub(crate) async fn lookup(
        &self,
        manifest: &Manifest,
        column: usize,
        given: &BlobRefs,
        array: &ArrayRef,
    ) -> Result<BlobRefs> {
        let wanted = visible_blobs(array).map(descriptor_key).collect::<Result<Set<_>>>()?;
        let lookups = wanted.into_iter().map(|key| async move {
            let found = match same_blob(given, &key) {
                Some(found) => Some(found),
                None => self.find_blob(manifest, column, &key).await?,
            };
            found.ok_or_else(|| {
                let hash = hex(&key.blake3);
                invalid(format!("column {column} refers to blob {hash}, which has no known location"))
            })
        });
        let lookups = lookups.collect::<Vec<_>>();
        stream::iter(lookups).buffer_unordered(64).try_collect().await
    }

    /// Let `column` refer to more blobs, for overlays that bring new descriptors. Rows stay as they are, so
    /// a rollback still works.
    pub async fn register_blobs(
        &self,
        table: &TableRoot,
        column: usize,
        refs: &BlobRefs,
    ) -> Result<TableRoot> {
        let edits = refs.iter().map(|(key, extent)| put(blob_key(key), extent)).collect::<Result<_>>()?;
        let edited = Manifest::open(table)?.edit(self, [(Index::Blobs(column), edits)].into()).await?;
        let root = edited.seal(self, table.rows).await?;
        Ok(TableRoot { refresh_base_root: table.refresh_base_root, ..root })
    }
}
