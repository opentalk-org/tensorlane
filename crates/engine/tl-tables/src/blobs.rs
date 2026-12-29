//! Blobs by size: inline up to 64 KiB, in packs up to 4 MiB and as objects of their own above that.
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, cast::AsArray};
use arrow_schema::{DataType, Schema};
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use tl_columns::{BlobHint, describe_blobs, read_blob_hint, visible_blobs, write_blob_hint};
use tl_core::{Error, Map, Result, Set, invalid, raw_hash, runtime};
use tl_objects::{Payload, check_key};
use tl_storage::{SlabTier, Storage};
use tl_types::{BlobExtent, BlobKey, BlobLocation, Extent, RawHash, TableRoot};
use uuid::Uuid;

use crate::blocks::{pack_bytes, threads};
use crate::manifest::entry::{blob_extent, blob_key, decode, hex, origin, parse_blob_key};
use crate::manifest::{Index, Manifest, put};
use crate::scan::{Unit, grouped};
use crate::store::{TableStore, spawned};

const MAX_INLINE: usize = 64 << 10;
const MAX_PACKED: usize = 4 << 20;
const UPLOADS: usize = 8;
/// Read at once from a column whose blobs are looked for.
const SCAN_BYTES: u64 = 16 << 20;
const SCAN_BLOCKS: usize = 32;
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

fn stored(scope: &str, key: BlobKey, len: usize, location: BlobLocation) -> Result<BlobValue> {
    let extent = BlobExtent { origin_idx: 0, scope_id: scope.to_owned(), location };
    Ok(BlobValue::Stored { descriptor: described(&key, len as u64, &extent)?, key, extent })
}

/// The descriptor of a blob that this store keeps at `extent`.
pub(crate) fn described(key: &BlobKey, len: u64, extent: &BlobExtent) -> Result<[u8; 52]> {
    // The layout of `tl_columns::blob_descriptor`, which would hash the value again.
    let mut descriptor = [0; 52];
    descriptor[..32].copy_from_slice(&key.blake3);
    descriptor[44..].copy_from_slice(&len.to_le_bytes());
    let hint = match &extent.location {
        BlobLocation::Packed { pack_id, offset, .. } => {
            let offset = u32::try_from(*offset).map_err(runtime)?;
            BlobHint::Packed { origin_idx: 0, scope_idx: 0, offset, pack_tag: *pack_id as u16 }
        }
        BlobLocation::Standalone { .. } => {
            BlobHint::Standalone { origin_idx: 0, scope_idx: 0, generation: key.gen_or_0 }
        }
    };
    write_blob_hint(&mut descriptor, hint)?;
    Ok(descriptor)
}

/// Bytes behind a descriptor, by what it says itself.
pub fn blob_len(descriptor: &[u8; 52]) -> u64 {
    descriptor.last_chunk().map_or(0, |len| u64::from_le_bytes(*len))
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

/// Hashes of the stored blobs in a column.
pub(crate) fn hashes(array: &ArrayRef) -> impl Iterator<Item = RawHash> {
    visible_blobs(array).filter_map(|descriptor| descriptor.first_chunk().copied())
}

/// Whether an array has inline blobs, or bytes, which look the same.
fn has_inline(array: &ArrayRef) -> bool {
    match array.data_type() {
        DataType::Binary => array.null_count() < array.len(),
        DataType::List(_) => has_inline(array.as_list::<i32>().values()),
        DataType::Struct(_) => array.as_struct().columns().iter().any(has_inline),
        _ => false,
    }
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
        self.store_values(scope, values, true).await
    }

    /// Without `inline`, small values are stored as well, for columns that hold others by their descriptors.
    pub(crate) async fn store_values(
        &self,
        scope: &str,
        values: Vec<Bytes>,
        inline: bool,
    ) -> Result<Vec<BlobValue>> {
        let hash = |data: Bytes| async move {
            // An inline value needs no name.
            let hash = if !inline || data.len() > MAX_INLINE {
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
            done.insert(*hash, stored(scope, BlobKey { blake3: *hash, gen_or_0: 0 }, data.len(), location)?);
        }
        let uploads = large.into_iter().map(|(hash, data)| self.upload_blob(scope, hash, data));
        let uploads = stream::iter(uploads.collect::<Vec<_>>()).buffer_unordered(UPLOADS);
        done.extend(uploads.try_collect::<Vec<_>>().await?);
        let find = |hash: RawHash| done.get(&hash).cloned();
        let value = |(hash, data): (Option<_>, _)| hash.and_then(find).unwrap_or(BlobValue::Inline(data));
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
            let key = BlobKey { blake3: hash, gen_or_0: generation };
            return Ok((hash, stored(scope, key, data.len(), location)?));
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
        let finds = wanted.into_iter().map(|key| async move { self.find_blob(manifest, column, &key).await });
        let found = stream::iter(finds.collect::<Vec<_>>()).buffer_unordered(64);
        found.try_filter_map(|found| std::future::ready(Ok(found))).try_collect().await
    }

    /// `find_blobs` without those that no row shows anymore. Edits take these out of the index, but tables from
    /// before they did still name them. Once a table has hidden rows, this reads the descriptors of the column until
    /// all were found.
    pub async fn shown_blobs(&self, table: &TableRoot, column: usize, array: &ArrayRef) -> Result<BlobRefs> {
        let mut found = self.find_blobs(table, column, array).await?;
        // Every row of a table without hidden ones has an ID below this.
        if found.is_empty() || Manifest::open(table)?.header(self).await?.next_row_id == table.rows {
            return Ok(found);
        }
        let mut hidden = found.keys().map(|key| key.blake3).collect();
        self.discard_shown(table, column, &mut hidden).await?;
        found.retain(|key, _| !hidden.contains(&key.blake3));
        Ok(found)
    }

    /// Take out of `blobs` what some visible row of a column has.
    pub(crate) async fn discard_shown(
        &self,
        table: &TableRoot,
        column: usize,
        blobs: &mut Set<RawHash>,
    ) -> Result<()> {
        let units = self.units(table, &[column], 0..u64::MAX, SlabTier::Demand).await?;
        let mut groups = std::pin::pin!(grouped(units, SCAN_BYTES, SCAN_BLOCKS));
        while !blobs.is_empty()
            && let Some(units) = groups.try_next().await?
        {
            let loaded = self.load(units, SlabTier::Demand).await?;
            for hash in loaded.iter().flat_map(|(_, columns)| columns).flat_map(hashes) {
                blobs.remove(&hash);
            }
        }
        Ok(())
    }

    /// How many rows of a blob column are in blocks that hold their values inline: all of them, none, or a number
    /// between if other blocks hold descriptors. Blocks of nulls count as the others do. Blobs inside of lists and
    /// records have no statistics, so this reads some blocks of them and takes a longer column to have both.
    pub async fn inline_rows(&self, table: &TableRoot, column: usize) -> Result<u64> {
        if !Manifest::open(table)?.contains(Index::Blobs(column)) {
            return Ok(table.rows);
        }
        let units = self.units(table, &[column], 0..u64::MAX, SlabTier::Demand).await?;
        let mut groups = std::pin::pin!(grouped(units, SCAN_BYTES, SCAN_BLOCKS));
        let (mut inline, mut stored, mut sample, mut longer) = (0, false, Vec::new(), false);
        while let Some(units) = groups.try_next().await? {
            for Unit { columns, keep, row, .. } in &units {
                // Only inline values have bounds.
                match columns[0].stats.min {
                    Some(_) => inline += keep.end - keep.start,
                    None => stored |= columns[0].stats.nulls < row.rows,
                }
                if inline > 0 && stored {
                    return Ok(inline);
                }
            }
            longer |= !sample.is_empty();
            sample.extend(units.into_iter().filter(|_| !longer));
        }
        if !stored {
            return Ok(inline.min(1) * table.rows);
        }
        // The first block tells whether the blobs are inside of other values at all.
        let (rest, mut stored) = (sample.split_off(1), longer);
        for units in [sample, rest] {
            for (rows, columns) in self.load(units, SlabTier::Demand).await? {
                if !columns[0].data_type().is_nested() {
                    return Ok(0);
                }
                inline += u64::from(longer || has_inline(&columns[0])) * rows;
                stored |= hashes(&columns[0]).next().is_some();
            }
        }
        // Fields of one record can differ in a single row.
        Ok(if stored { inline.min((table.rows - 1).max(1)) } else { inline.min(1) * table.rows })
    }

    /// Store the values of these columns that are still inline, for columns that hold other blobs by their
    /// descriptors: a chunk has all of its blobs in one layout. Adds their places to `refs`.
    pub async fn outline(
        &self,
        scope: &str,
        batch: &RecordBatch,
        refs: &mut Map<usize, BlobRefs>,
    ) -> Result<RecordBatch> {
        let (mut fields, mut columns) = (batch.schema().fields().to_vec(), batch.columns().to_vec());
        for (&column, refs) in refs.iter_mut() {
            let array = batch.columns().get(column).ok_or_else(|| invalid("no such blob column"))?;
            if array.data_type() != &DataType::Binary {
                continue;
            }
            let mut values = Vec::new();
            let mut hold = |_, value: &[u8]| {
                values.push(Bytes::copy_from_slice(value));
                Ok(())
            };
            let layout = DataType::FixedSizeBinary(52);
            columns[column] = describe_blobs(array, &layout, &mut hold)?;
            fields[column] = Arc::new(fields[column].as_ref().clone().with_data_type(layout));
            for value in self.store_values(scope, values, false).await? {
                if let BlobValue::Stored { key, extent, .. } = value {
                    refs.insert(key, extent);
                }
            }
        }
        let schema = Schema::new_with_metadata(fields, batch.schema().metadata().clone());
        RecordBatch::try_new(Arc::new(schema), columns).map_err(runtime)
    }

    /// Copy blobs to another store, and return their entries there.
    pub async fn copy_blobs(&self, to: &TableStore, scope: &str, blobs: BlobRefs) -> Result<BlobRefs> {
        let stored = |location| BlobExtent { origin_idx: 0, scope_id: scope.to_owned(), location };
        let packed = |(_, blob): &(_, BlobExtent)| matches!(blob.location, BlobLocation::Packed { .. });
        let (medium, large): (Vec<_>, Vec<_>) = blobs.into_iter().partition(packed);
        let mut copied = BlobRefs::new();
        // Up to 4 MiB each, so a group stays below 64 MiB.
        for group in medium.chunks(16) {
            let extents = group.iter().map(|(key, blob)| blob_extent(key, blob, &self.origins));
            let extents = extents.collect::<Result<Vec<_>>>()?;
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
        stream::iter(lookups.collect::<Vec<_>>()).buffer_unordered(64).try_collect().await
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
