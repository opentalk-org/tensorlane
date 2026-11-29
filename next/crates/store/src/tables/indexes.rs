//! A table's scalar indexes (spec 5.28, 5.29): `__fg_id_idx` over `_id` with an `IdFilter`
//! per segment, a BTREE on each `index=` column, a zone map on every other scalar column.
//! Every change is a `Maintenance::CreateIndex` / `DropIndex` batch the coordinator commits
//! through the table's queue; index files are written here, outside the commit slot.

use std::collections::{BTreeSet, HashMap};

use arrow::array::{Array, AsArray, RecordBatch, StringArray};
use arrow::compute::concat;
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use fg_core::{Error, Result};
use futures::TryStreamExt;
use lance::Dataset;
use lance::index::{CreateIndexBuilder, DatasetIndexExt};
use lance_index::IndexType;
use lance_index::scalar::{BuiltinIndexType, ScalarIndexParams};
use lance_table::format::{Fragment, IndexMetadata};
use object_store::PutMode;

use crate::commit::{CommitBatch, IndexDelta, Maintenance};
use crate::disk::IdPages;
use crate::lance_err;
use crate::tables::columns::is_internal;
use crate::tables::compact::FRAGMENT_ROWS;
use crate::tables::{Head, TableKind, Tables};

pub const ID_INDEX: &str = "__fg_id_idx";
pub const BLOB_HASH_INDEX: &str = "hash_idx";
pub const ID_INDEX_MIN_ROWS: u64 = 50_000;
pub const ZONE_ROWS: u64 = FRAGMENT_ROWS;
/// Delta threshold (spec 5.28, 5.31).
pub const DELTA_ROWS: u64 = 65_536;
/// Safety bound on unindexed fragment count so probes never scan hundreds of tiny fragments.
pub const MAX_UNINDEXED_FRAGS: usize = 64;
/// `merge(k)` tiers keep at most this many sub-top-tier live segments (risks-lance R14).
pub const MAX_SEGMENTS: usize = 8;
/// Row cap for a single `merge_tier` build so DataFusion's non-spillable `ExternalSorterMerge`
/// stays well within `LANCE_MEM_POOL_SIZE` (512 MiB) even on multi-million-row tables.
/// Segments at or above `MAX_MERGE_ROWS / 2` are top-tier and left untouched by tier merges.
pub const MAX_MERGE_ROWS: u64 = 2_000_000;
const FROZEN_SEGMENT_ROWS: u64 = MAX_MERGE_ROWS / 2;
const BTREE_PREFIX: &str = "__fg_btree_";
const ZONE_PREFIX: &str = "__fg_zone_";
/// Bits per id and hashes per id of an `IdFilter` (≈ 1% false positives).
const BITS_PER_ID: usize = 10;
const HASHES: usize = 7;
/// Bits per blob hash and probe count of a `HashFilter` (≈ 0.045% false positives, 2 B/blob).
const BITS_PER_HASH: usize = 16;
const HASH_PROBES: usize = 11;
/// Bytes of one filter block (512 bits).
const BLOCK_BYTES: usize = 64;

pub use fg_protocol::{IndexKind, IndexSpec};

/// `__fg_id_idx`: created once the table has 50k rows; then a delta for the unindexed
/// fragments: on a table that takes ids by value whenever one exists, on others once
/// ≥ 65,536 rows are unindexed; a tier merge past `MAX_SEGMENTS`. A segment's `IdFilter` is
/// PUT to `_fg/idbloom/<segment>.bin` beside the index files.
/// plan gap: "takes ids by value" is known to the caller, not here; Editable tables are
/// treated as such, and the coordinator calls this after every cycle that added such rows.
pub async fn index_ids(tables: &Tables, table: &str) -> Result<Option<CommitBatch>> {
    let head = tables.head(table).await?;
    let ds = &head.dataset;
    if ds.schema().field(crate::tables::columns::ID).is_none() {
        return Ok(None);
    }
    let segs = ds.load_indices_by_name(ID_INDEX).await.map_err(lance_err)?;
    let delta = if segs.is_empty() {
        if head.rows < ID_INDEX_MIN_ROWS {
            return Ok(None);
        }
        Some(build(ds, ID_INDEX, "_id", None).await?)
    } else {
        let unindexed = unindexed(ds, &segs);
        let rows: u64 = unindexed
            .iter()
            .map(|f| f.physical_rows.unwrap_or(0) as u64)
            .sum();
        let by_value = tables.kind(table) == Some(TableKind::Editable);
        if !unindexed.is_empty() && (by_value || rows >= DELTA_ROWS) {
            Some(delta(ds, ID_INDEX, "_id").await?)
        } else {
            merge_tier(ds, ID_INDEX).await?
        }
    };
    let Some(delta) = delta else { return Ok(None) };
    let store = tables.store_for(table)?;
    let filter = IdFilter::build(&delta.segment, &read_ids(ds, &delta.fragments).await?);
    let path = store.path(&format!(
        "{}/_fg/idbloom/{}.bin",
        tables.rel(table),
        delta.segment
    ));
    store
        .put(&path, filter.to_bytes(), PutMode::Overwrite)
        .await?;
    Ok(Some(CommitBatch::maintenance(
        table,
        Maintenance::CreateIndex(delta),
    )))
}

/// `hash_idx` on `blobs.lance`: created once `blobs.lance` reaches `DELTA_ROWS` (or on initial
/// call), then a delta once unindexed rows reach `DELTA_ROWS` (or `MAX_UNINDEXED_FRAGS`
/// fragments), and a size-tiered merge past `MAX_SEGMENTS`.
pub async fn index_blobs(tables: &Tables) -> Result<Option<CommitBatch>> {
    let head = match tables.head("blobs.lance").await {
        Ok(h) => h,
        Err(Error::NotFound(_)) => return Ok(None),
        Err(e) => return Err(e),
    };
    let ds = &head.dataset;
    if head.rows == 0 || ds.schema().field("hash").is_none() {
        return Ok(None);
    }
    let segs = ds
        .load_indices_by_name(BLOB_HASH_INDEX)
        .await
        .map_err(lance_err)?;
    let d = if segs.is_empty() {
        let frags = ds.manifest().fragments.as_slice();
        let batch = select_unindexed_batch(frags, MAX_MERGE_ROWS);
        if batch.len() == frags.len() {
            Some(build(ds, BLOB_HASH_INDEX, "hash", None).await?)
        } else {
            Some(build(ds, BLOB_HASH_INDEX, "hash", Some(batch)).await?)
        }
    } else {
        let un = unindexed(ds, &segs);
        let un_rows: u64 = un.iter().map(|f| f.physical_rows.unwrap_or(0) as u64).sum();
        if !un.is_empty() && (un_rows >= DELTA_ROWS || un.len() >= MAX_UNINDEXED_FRAGS) {
            Some(delta(ds, BLOB_HASH_INDEX, "hash").await?)
        } else {
            merge_tier(ds, BLOB_HASH_INDEX).await?
        }
    };
    let Some(delta) = d else { return Ok(None) };
    let store = tables.store_for("blobs.lance")?;
    let hashes = read_hashes(ds, &delta.fragments).await?;
    let filter = HashFilter::build(&delta.segment, &hashes);
    let path = store.path(&format!("blobs.lance/_fg/hashbloom/{}.bin", delta.segment));
    if let Err(e) = store.put(&path, filter.to_bytes(), PutMode::Overwrite).await {
        tracing::warn!(segment = %delta.segment, "writing blobs hashbloom: {e}");
    }
    Ok(Some(CommitBatch::maintenance(
        "blobs.lance",
        Maintenance::CreateIndex(delta),
    )))
}

/// `__fg_key_idx` on `cache:<op>`: created once the cache reaches `DELTA_ROWS` in bounded
/// `<= MAX_MERGE_ROWS` segments so multi-million-row caches never OOM during initial catchup,
/// then a delta once unindexed rows reach `DELTA_ROWS` (or `MAX_UNINDEXED_FRAGS` fragments),
/// and a size-tiered merge past `MAX_SEGMENTS`.
pub async fn index_cache(tables: &Tables, table: &str) -> Result<Option<CommitBatch>> {
    let head = match tables.head(table).await {
        Ok(h) => h,
        Err(Error::NotFound(_)) => return Ok(None),
        Err(e) => return Err(e),
    };
    let ds = &head.dataset;
    let col = crate::cache::store::CACHE_KEY;
    let idx = crate::cache::store::CACHE_INDEX;
    if head.rows < DELTA_ROWS || ds.schema().field(col).is_none() {
        return Ok(None);
    }
    let segs = ds.load_indices_by_name(idx).await.map_err(lance_err)?;
    let d = if segs.is_empty() {
        let frags = ds.manifest().fragments.as_slice();
        let batch = select_unindexed_batch(frags, MAX_MERGE_ROWS);
        if batch.is_empty() {
            None
        } else if batch.len() == frags.len() {
            Some(build(ds, idx, col, None).await?)
        } else {
            Some(build(ds, idx, col, Some(batch)).await?)
        }
    } else {
        let un = unindexed(ds, &segs);
        let un_rows: u64 = un.iter().map(|f| f.physical_rows.unwrap_or(0) as u64).sum();
        if !un.is_empty() && (un_rows >= DELTA_ROWS || un.len() >= MAX_UNINDEXED_FRAGS) {
            Some(delta(ds, idx, col).await?)
        } else {
            merge_tier(ds, idx).await?
        }
    };
    Ok(d.map(|d| CommitBatch::maintenance(table, Maintenance::CreateIndex(d))))
}

/// A blocked Bloom filter over one `__fg_id_idx` segment's ids: 10 bits per id, 7 hashes in
/// one 512-bit block chosen by the id's xxh3.
pub struct IdFilter {
    segment: String,
    blocks: Bytes,
}

impl IdFilter {
    pub fn build(segment: &str, ids: &StringArray) -> IdFilter {
        let n = ids.len() - ids.null_count();
        let nblocks = (n * BITS_PER_ID).div_ceil(BLOCK_BYTES * 8).max(1);
        let mut blocks = vec![0u8; nblocks * BLOCK_BYTES];
        for id in ids.iter().flatten() {
            let (b, bits) = hashes(id);
            let base = (b % nblocks) * BLOCK_BYTES;
            for bit in bits {
                blocks[base + bit as usize / 8] |= 1 << (bit % 8);
            }
        }
        IdFilter {
            segment: segment.to_string(),
            blocks: Bytes::from(blocks),
        }
    }

    pub fn may_contain(&self, id: &str) -> bool {
        let nblocks = self.blocks.len() / BLOCK_BYTES;
        if nblocks == 0 {
            return true;
        }
        let (b, bits) = hashes(id);
        let base = (b % nblocks) * BLOCK_BYTES;
        bits.iter()
            .all(|bit| self.blocks[base + *bit as usize / 8] & (1 << (bit % 8)) != 0)
    }

    pub fn segment(&self) -> &str {
        &self.segment
    }

    /// The `.bin` object: the blocks as they are.
    pub fn to_bytes(&self) -> Bytes {
        self.blocks.clone()
    }

    pub fn from_bytes(segment: &str, bytes: Bytes) -> Result<IdFilter> {
        if bytes.is_empty() || !bytes.len().is_multiple_of(BLOCK_BYTES) {
            return Err(Error::Storage(format!(
                "id filter of segment {segment}: {} bytes, not a whole number of {BLOCK_BYTES}-byte blocks",
                bytes.len()
            )));
        }
        Ok(IdFilter {
            segment: segment.to_string(),
            blocks: bytes,
        })
    }
}

/// A blocked Bloom filter over one `blobs.lance` `hash_idx` segment's 32-byte BLAKE3 hashes:
/// 16 bits/hash, 11 probes in one 512-bit cache line (≈ 0.045% false positives, zero hashing
/// overhead since the keys are already cryptographic BLAKE3 digests).
pub struct HashFilter {
    segment: String,
    blocks: Bytes,
}

impl HashFilter {
    pub fn build(segment: &str, keys: &[[u8; 32]]) -> HashFilter {
        let nblocks = (keys.len() * BITS_PER_HASH)
            .div_ceil(BLOCK_BYTES * 8)
            .max(1);
        let mut blocks = vec![0u8; nblocks * BLOCK_BYTES];
        for h in keys {
            let (b, bits) = hash_block_bits(h);
            let base = (b % nblocks) * BLOCK_BYTES;
            for bit in bits {
                blocks[base + bit as usize / 8] |= 1 << (bit % 8);
            }
        }
        HashFilter {
            segment: segment.to_string(),
            blocks: Bytes::from(blocks),
        }
    }

    pub fn may_contain(&self, hash: &[u8; 32]) -> bool {
        let nblocks = self.blocks.len() / BLOCK_BYTES;
        if nblocks == 0 {
            return true;
        }
        let (b, bits) = hash_block_bits(hash);
        let base = (b % nblocks) * BLOCK_BYTES;
        bits.iter()
            .all(|bit| self.blocks[base + *bit as usize / 8] & (1 << (bit % 8)) != 0)
    }

    pub fn segment(&self) -> &str {
        &self.segment
    }

    pub fn byte_len(&self) -> usize {
        self.blocks.len()
    }

    pub fn to_bytes(&self) -> Bytes {
        self.blocks.clone()
    }

    pub fn from_bytes(segment: &str, bytes: Bytes) -> Result<HashFilter> {
        if bytes.is_empty() || !bytes.len().is_multiple_of(BLOCK_BYTES) {
            return Err(Error::Storage(format!(
                "hash filter of segment {segment}: {} bytes, not a whole number of {BLOCK_BYTES}-byte blocks",
                bytes.len()
            )));
        }
        Ok(HashFilter {
            segment: segment.to_string(),
            blocks: bytes,
        })
    }
}

/// A full `__fg_btree_<c>` or `__fg_zone_<c>` build (also the rebuild after `Widen`).
pub async fn index_column(
    tables: &Tables,
    table: &str,
    column: &str,
    kind: IndexKind,
) -> Result<CommitBatch> {
    let head = tables.head(table).await?;
    check_index_columns(
        table,
        &Schema::from(head.dataset.schema()),
        &[column.to_string()],
    )?;
    let name = match kind {
        IndexKind::BTree => format!("{BTREE_PREFIX}{column}"),
        IndexKind::Zone => format!("{ZONE_PREFIX}{column}"),
    };
    let delta = build(&head.dataset, &name, column, None).await?;
    Ok(CommitBatch::maintenance(
        table,
        Maintenance::CreateIndex(delta),
    ))
}

/// `index=` without the column (UA049): its BTREE goes.
pub async fn drop_index(tables: &Tables, table: &str, column: &str) -> Result<CommitBatch> {
    let head = tables.head(table).await?;
    let name = format!("{BTREE_PREFIX}{column}");
    if head
        .dataset
        .load_indices_by_name(&name)
        .await
        .map_err(lance_err)?
        .is_empty()
    {
        return Err(Error::NotFound(format!("{table} has no index on {column}")));
    }
    Ok(CommitBatch::maintenance(
        table,
        Maintenance::DropIndex(name),
    ))
}

/// Whether `field` takes a scalar index: numbers, strings, booleans, dates and timestamps,
/// but not file columns (blob hashes) and not nested or binary columns.
pub fn is_scalar(field: &Field) -> bool {
    use DataType::*;
    !field.metadata().contains_key("fg.blob")
        && matches!(
            field.data_type(),
            Boolean
                | Int8
                | Int16
                | Int32
                | Int64
                | UInt8
                | UInt16
                | UInt32
                | UInt64
                | Float32
                | Float64
                | Utf8
                | LargeUtf8
                | Date32
                | Date64
                | Timestamp(..)
        )
}

/// Check `index=` columns against a table's schema: each one exists and is scalar.
pub fn check_index_columns(table: &str, schema: &Schema, columns: &[String]) -> Result<()> {
    for c in columns {
        match schema.field_with_name(c) {
            Err(_) => {
                return Err(Error::Definition(format!(
                    "{table}: index= names {c:?}, which is not a column of the table"
                )));
            }
            Ok(f) if is_internal(c) || !is_scalar(f) => {
                return Err(Error::Definition(format!(
                    "{table}: index= names {c:?}, of type {}: only numbers, strings, booleans, dates and timestamps are indexed",
                    f.data_type()
                )));
            }
            Ok(_) => {}
        }
    }
    Ok(())
}

pub(crate) fn ours(name: &str) -> bool {
    name == ID_INDEX || name.starts_with(BTREE_PREFIX) || name.starts_with(ZONE_PREFIX)
}

/// Zone-map and BTREE upkeep (R8-N9): a full build of an index the table should have and
/// lacks (a zone map from `ZONE_ROWS` rows), a delta per index whose unindexed rows reached
/// its threshold, a tier merge past `MAX_SEGMENTS`, and a `DropIndex` of an index no column
/// wants any more (a BTREE left out of `index=`, a zone map of a column that has a BTREE).
/// `__fg_id_idx` is `index_ids`'.
pub async fn upkeep(tables: &Tables, table: &str, specs: &[IndexSpec]) -> Result<Vec<CommitBatch>> {
    // An op cache is probed by key; a view kept as references holds runs, not rows.
    if table.starts_with("cache:") || table == "blobs.lance" {
        return Ok(Vec::new());
    }
    let head = tables.head(table).await?;
    let ds = &head.dataset;
    if crate::tables::refs::RefTarget::of(ds).is_some() {
        return Ok(Vec::new());
    }
    let schema = Schema::from(ds.schema());
    let btrees: BTreeSet<&str> = specs
        .iter()
        .filter(|s| s.kind == IndexKind::BTree)
        .map(|s| s.column.as_str())
        .collect();
    let wanted: Vec<(String, String, bool)> = schema
        .fields()
        .iter()
        .filter(|f| !is_internal(f.name()) && f.name() != "_id" && is_scalar(f))
        .map(|f| (f.name().clone(), btrees.contains(f.name().as_str())))
        .map(|(c, b)| {
            (
                format!("{}{c}", if b { BTREE_PREFIX } else { ZONE_PREFIX }),
                c,
                b,
            )
        })
        .collect();
    let indices = ds.load_indices().await.map_err(lance_err)?;
    let mut segments: HashMap<&str, Vec<IndexMetadata>> = HashMap::new();
    for i in indices
        .iter()
        .filter(|i| ours(&i.name) && i.name != ID_INDEX)
    {
        segments.entry(i.name.as_str()).or_default().push(i.clone());
    }
    let mut out = Vec::new();
    for (name, column, btree) in &wanted {
        let threshold = if *btree { DELTA_ROWS } else { ZONE_ROWS };
        let min_rows = if *btree { 1 } else { ZONE_ROWS };
        let col_fid = ds.schema().field(column).map(|f| f.id);
        let delta = match segments.get(name.as_str()) {
            None if head.rows < min_rows => continue,
            None => Some(build(ds, name, column, None).await?),
            Some(segs)
                if col_fid.is_some_and(|fid| segs.iter().any(|s| s.fields.as_slice() != [fid]))
                    || (head.rows >= min_rows
                        && !ds.fragments().is_empty()
                        && unindexed(ds, segs).len() == ds.fragments().len()) =>
            {
                Some(build(ds, name, column, None).await?)
            }
            Some(segs)
                if unindexed(ds, segs)
                    .iter()
                    .map(|f| f.physical_rows.unwrap_or(0) as u64)
                    .sum::<u64>()
                    >= threshold =>
            {
                Some(delta(ds, name, column).await?)
            }
            Some(_) => merge_tier(ds, name).await?,
        };
        if let Some(d) = delta {
            out.push(CommitBatch::maintenance(table, Maintenance::CreateIndex(d)));
        }
    }
    let names: BTreeSet<&str> = wanted.iter().map(|w| w.0.as_str()).collect();
    for name in segments.keys().filter(|n| !names.contains(**n)) {
        out.push(CommitBatch::maintenance(
            table,
            Maintenance::DropIndex(name.to_string()),
        ));
    }
    Ok(out)
}

/// Spec 6.7: per id, the row address of its live hit (fragment in the head), or None. Ids
/// every segment's `IdFilter` refuses are dropped when no head fragment is unindexed (an
/// unindexed fragment may hold any id); the rest go to `probe_index` in one probe.
pub async fn probe_ids(pages: &IdPages, head: &Head, ids: &[&str]) -> Result<Vec<Option<u64>>> {
    let ds = &head.dataset;
    let segs = ds.load_indices_by_name(ID_INDEX).await.map_err(lance_err)?;
    let unindexed: Vec<u64> = unindexed(ds, &segs).iter().map(|f| f.id).collect();
    let filters = pages.segments(&ds_table(head));
    let mut out = vec![None; ids.len()];
    let filter_names: BTreeSet<&str> = filters.iter().map(|(s, _)| s.as_str()).collect();
    let all_covered = !segs.is_empty()
        && segs
            .iter()
            .all(|s| filter_names.contains(s.uuid.to_string().as_str()));
    let filtered = unindexed.is_empty() && all_covered;
    let asked: Vec<usize> = (0..ids.len())
        .filter(|i| !filtered || filters.iter().any(|(_, f)| f.may_contain(ids[*i])))
        .collect();
    if asked.is_empty() {
        return Ok(out);
    }
    let keys: Vec<&[u8]> = asked.iter().map(|i| ids[*i].as_bytes()).collect();
    let hits =
        crate::cache::store::probe_index(ds, ID_INDEX, "_id", &keys, &unindexed, Some(pages))
            .await?;
    for (i, hit) in asked.into_iter().zip(hits) {
        out[i] = hit;
    }
    Ok(out)
}

/// The table name `IdPages` keys segments by.
/// plan gap: `probe_ids` gets no table name; it is taken from the dataset URI's last
/// component without `.lance` (`tables/<t>.lance`).
fn ds_table(head: &Head) -> String {
    let uri = head.dataset.uri().trim_end_matches('/');
    let last = uri.rsplit('/').next().unwrap_or(uri);
    last.strip_suffix(".lance").unwrap_or(last).to_string()
}

/// Head fragments no segment of the index covers.
fn unindexed(ds: &Dataset, segs: &[IndexMetadata]) -> Vec<Fragment> {
    ds.fragments()
        .iter()
        .filter(|f| {
            !segs.iter().any(|s| {
                s.fragment_bitmap
                    .as_ref()
                    .is_some_and(|b| b.contains(f.id as u32))
            })
        })
        .cloned()
        .collect()
}

/// One segment over `fragments` (None: the whole table), written now, committed later.
/// plan gap: `IndexDelta` names the segment, its files and fragments, not the
/// `IndexMetadata` the Committer's `CreateIndex` needs (index details, field ids, version)
/// nor the segments a full build or tier merge replaces (the Committer removes the
/// segments of the same index whose fragments the new one covers).
async fn build(
    ds: &Dataset,
    index: &str,
    column: &str,
    fragments: Option<Vec<u32>>,
) -> Result<IndexDelta> {
    let mut ds = ds.clone();
    let zone = ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap)
        .with_params(&serde_json::json!({"use_seeds": false}));
    let btree = ScalarIndexParams::default();
    let (kind, params) = if index.starts_with(ZONE_PREFIX) {
        (IndexType::ZoneMap, &zone)
    } else {
        (IndexType::BTree, &btree)
    };
    let mut b = CreateIndexBuilder::new(&mut ds, &[column], kind, params)
        .name(index.to_string())
        .replace(true);
    let full = fragments.is_none();
    if let Some(f) = fragments {
        b = b.fragments(f);
    }
    let meta = b.execute_uncommitted().await.map_err(lance_err)?;
    let segment = meta.uuid.to_string();
    // A full build (`replace(true)`, no fragments) replaces every segment of the index.
    let removed = if full {
        ds.load_indices()
            .await
            .map_err(lance_err)?
            .iter()
            .filter(|m| m.name == index)
            .map(|m| m.uuid.to_string())
            .collect()
    } else {
        Vec::new()
    };
    let files = meta
        .files
        .as_ref()
        .map(|fs| fs.iter().map(|f| format!("{segment}/{}", f.path)).collect())
        .unwrap_or_default();
    let fragments = meta
        .fragment_bitmap
        .as_ref()
        .map(|b| b.iter().map(u64::from).collect())
        .unwrap_or_default();
    Ok(IndexDelta {
        index: index.to_string(),
        segment,
        files,
        fragments,
        meta,
        removed,
    })
}

/// Selects a bounded prefix of unindexed fragments whose total rows stay `<= max_rows`
/// (always taking at least one fragment) so a single B-tree index build never OOMs.
fn select_unindexed_batch(unindexed: &[Fragment], max_rows: u64) -> Vec<u32> {
    let mut ids = Vec::new();
    let mut sum = 0u64;
    for f in unindexed {
        let rows = f.physical_rows.unwrap_or(0) as u64;
        if !ids.is_empty() && sum.saturating_add(rows) > max_rows {
            break;
        }
        ids.push(f.id as u32);
        sum = sum.saturating_add(rows);
    }
    ids
}

/// A delta segment over the index's unindexed fragments (`OptimizeOptions::append()`'s
/// shape: no existing segment is merged), capped at `MAX_MERGE_ROWS` per build.
async fn delta(ds: &Dataset, index: &str, column: &str) -> Result<IndexDelta> {
    let segs = ds.load_indices_by_name(index).await.map_err(lance_err)?;
    let un = unindexed(ds, &segs);
    let ids = select_unindexed_batch(&un, MAX_MERGE_ROWS);
    build(ds, index, column, Some(ids)).await
}

/// Picks how many of the smallest sorted sub-top-tier segments (`rows_asc`, each
/// `< max_merge_rows / 2`) to merge so the resulting segment stays `<= max_merge_rows` without
/// re-scanning a much larger tier (LSM size-tiered compaction).
fn select_merge_tier(rows_asc: &[u64], max_segments: usize, max_merge_rows: u64) -> usize {
    if rows_asc.len() <= max_segments {
        return 0;
    }
    let min_pick = (rows_asc.len() - max_segments + 1)
        .max(2)
        .min(rows_asc.len());
    let mut pick = 2.min(rows_asc.len());
    let mut sum: u64 = rows_asc[..pick].iter().copied().sum();
    while pick < rows_asc.len() {
        let next = rows_asc[pick];
        if sum.saturating_add(next) > max_merge_rows {
            break;
        }
        if pick < min_pick || sum == 0 || next <= sum.saturating_mul(4) {
            sum = sum.saturating_add(next);
            pick += 1;
        } else {
            break;
        }
    }
    pick
}

/// Past `MAX_SEGMENTS` sub-top-tier segments: size-tiered merge of the smallest segments capped
/// at `MAX_MERGE_ROWS` so top-tier segments (`>= FROZEN_SEGMENT_ROWS`) are never rebuilt and
/// BTree sort memory stays bounded at any table size.
async fn merge_tier(ds: &Dataset, index: &str) -> Result<Option<IndexDelta>> {
    let segs = ds.load_indices_by_name(index).await.map_err(lance_err)?;
    if segs.len() <= MAX_SEGMENTS {
        return Ok(None);
    }
    let frag_rows: HashMap<u32, u64> = ds
        .fragments()
        .iter()
        .map(|f| (f.id as u32, f.physical_rows.unwrap_or(0) as u64))
        .collect();
    let mut ranked: Vec<(&IndexMetadata, Vec<u32>, u64)> = segs
        .iter()
        .map(|s| {
            let frags: Vec<u32> = s
                .fragment_bitmap
                .as_ref()
                .into_iter()
                .flat_map(|b| b.iter())
                .filter(|id| frag_rows.contains_key(id))
                .collect();
            let rows: u64 = frags.iter().map(|id| frag_rows[id]).sum();
            (s, frags, rows)
        })
        .filter(|(_, _, rows)| *rows < FROZEN_SEGMENT_ROWS)
        .collect();
    if ranked.len() <= MAX_SEGMENTS {
        return Ok(None);
    }
    ranked.sort_by_key(|(s, _, rows)| (*rows, s.uuid));
    let rows_asc: Vec<u64> = ranked.iter().map(|(_, _, r)| *r).collect();
    let pick = select_merge_tier(&rows_asc, MAX_SEGMENTS, MAX_MERGE_ROWS);
    if pick == 0 {
        return Ok(None);
    }
    let chosen = &ranked[..pick];
    let covered: BTreeSet<u32> = chosen
        .iter()
        .flat_map(|(_, frags, _)| frags.iter().copied())
        .collect();
    if covered.is_empty() {
        return Ok(None);
    }
    let mut merged = build(
        ds,
        index,
        &column_of(index),
        Some(covered.into_iter().collect()),
    )
    .await?;
    merged.removed = chosen.iter().map(|(s, _, _)| s.uuid.to_string()).collect();
    Ok(Some(merged))
}

/// The column an index of ours is on.
fn column_of(index: &str) -> String {
    if index == ID_INDEX {
        return "_id".to_string();
    }
    if index == BLOB_HASH_INDEX {
        return "hash".to_string();
    }
    if index == crate::cache::store::CACHE_INDEX {
        return crate::cache::store::CACHE_KEY.to_string();
    }
    index
        .strip_prefix(BTREE_PREFIX)
        .or_else(|| index.strip_prefix(ZONE_PREFIX))
        .unwrap_or(index)
        .to_string()
}

/// The `_id` column of `fragments`, for a segment's filter.
async fn read_ids(ds: &Dataset, fragments: &[u64]) -> Result<StringArray> {
    let frags: Vec<Fragment> = ds
        .fragments()
        .iter()
        .filter(|f| fragments.contains(&f.id))
        .cloned()
        .collect();
    let mut scan = ds.scan();
    scan.with_fragments(frags);
    scan.project(&["_id"]).map_err(lance_err)?;
    let batches: Vec<RecordBatch> = scan
        .try_into_stream()
        .await
        .map_err(lance_err)?
        .try_collect()
        .await
        .map_err(lance_err)?;
    let cols: Vec<&dyn Array> = batches.iter().map(|b| b.column(0).as_ref()).collect();
    if cols.is_empty() {
        return Ok(StringArray::from(Vec::<String>::new()));
    }
    Ok(concat(&cols)
        .map_err(Error::storage)?
        .as_string::<i32>()
        .clone())
}

/// The `hash` column of `fragments`, for a `blobs.lance` `hash_idx` segment's filter.
pub(crate) async fn read_hashes(ds: &Dataset, fragments: &[u64]) -> Result<Vec<[u8; 32]>> {
    let want: std::collections::HashSet<u64> = fragments.iter().copied().collect();
    let frags: Vec<Fragment> = ds
        .fragments()
        .iter()
        .filter(|f| want.contains(&f.id))
        .cloned()
        .collect();
    if frags.is_empty() {
        return Ok(Vec::new());
    }
    let est: usize = frags.iter().map(|f| f.physical_rows.unwrap_or(0)).sum();
    let mut scan = ds.scan();
    scan.with_fragments(frags);
    scan.project(&["hash"]).map_err(lance_err)?;
    let mut stream = scan.try_into_stream().await.map_err(lance_err)?;
    let mut out = Vec::with_capacity(est);
    while let Some(b) = stream.try_next().await.map_err(lance_err)? {
        let col = b.column(0).as_fixed_size_binary();
        for i in 0..b.num_rows() {
            if !col.is_null(i)
                && let Ok(k) = <[u8; 32]>::try_from(col.value(i))
            {
                out.push(k);
            }
        }
    }
    Ok(out)
}

/// Block and 11 nine-bit positions derived directly from a 32-byte BLAKE3 hash.
fn hash_block_bits(h: &[u8; 32]) -> (usize, [u16; HASH_PROBES]) {
    let block = u64::from_le_bytes(h[0..8].try_into().expect("8 bytes")) as usize;
    let w0 = u64::from_le_bytes(h[8..16].try_into().expect("8 bytes"));
    let w1 = u64::from_le_bytes(h[16..24].try_into().expect("8 bytes"));
    let mut bits = [0u16; HASH_PROBES];
    for (i, b) in bits[..7].iter_mut().enumerate() {
        *b = ((w0 >> (9 * i)) & 0x1ff) as u16;
    }
    for (i, b) in bits[7..].iter_mut().enumerate() {
        *b = ((w1 >> (9 * i)) & 0x1ff) as u16;
    }
    (block, bits)
}

/// Block and bit positions of an id: the block from one xxh3, 7 nine-bit positions from
/// another.
fn hashes(id: &str) -> (usize, [u16; 7]) {
    let block = xxhash_rust::xxh3::xxh3_64_with_seed(id.as_bytes(), 0) as usize;
    let h = xxhash_rust::xxh3::xxh3_64_with_seed(id.as_bytes(), 1);
    let mut bits = [0u16; HASHES];
    for (i, b) in bits.iter_mut().enumerate() {
        *b = ((h >> (9 * i)) & 0x1ff) as u16;
    }
    (block, bits)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn id_filter_holds_its_ids_and_round_trips() {
        let ids = StringArray::from_iter_values((0..1000).map(|i| format!("r{i}")));
        let f = IdFilter::build("seg", &ids);
        assert!((0..1000).all(|i| f.may_contain(&format!("r{i}"))));
        let misses = (0..10_000)
            .filter(|i| f.may_contain(&format!("x{i}")))
            .count();
        assert!(misses < 500, "{misses} false positives");
        let g = IdFilter::from_bytes("seg", f.to_bytes()).unwrap();
        assert!(g.may_contain("r7"));
        assert!(IdFilter::from_bytes("seg", Bytes::from_static(b"abc")).is_err());
    }

    #[test]
    fn hash_filter_holds_its_hashes_and_round_trips() {
        let keys: Vec<[u8; 32]> = (0u32..2_000)
            .map(|i| fg_core::Key::of(&i.to_le_bytes()).0)
            .collect();
        let f = HashFilter::build("seg-h", &keys);
        assert!(keys.iter().all(|k| f.may_contain(k)));
        let false_pos = (2_000u32..22_000)
            .filter(|i| f.may_contain(&fg_core::Key::of(&i.to_le_bytes()).0))
            .count();
        // At 16 bits/hash, expected FP rate is ~0.045% (~9 out of 20,000).
        assert!(false_pos < 60, "{false_pos} false positives out of 20,000");
        let g = HashFilter::from_bytes("seg-h", f.to_bytes()).unwrap();
        assert!(g.may_contain(&keys[42]));
        assert!(HashFilter::from_bytes("seg-h", Bytes::from_static(b"abc")).is_err());
    }

    #[test]
    fn select_merge_tier_caps_merged_rows_and_skips_frozen_tiers() {
        // 9 × 65k delta segments (585k total <= MAX_MERGE_ROWS): merge all 9 into one mid-tier.
        let deltas = vec![DELTA_ROWS; MAX_SEGMENTS + 1];
        assert_eq!(
            select_merge_tier(&deltas, MAX_SEGMENTS, MAX_MERGE_ROWS),
            MAX_SEGMENTS + 1
        );

        // Mixed deltas + 524k mid-tier segments (total 2.42M > MAX_MERGE_ROWS): cap the merge
        // at <= MAX_MERGE_ROWS (5 × 65k + 3 × 524k = 1.90M) instead of overflowing the sorter.
        let mut mixed = vec![DELTA_ROWS; 5];
        mixed.extend(std::iter::repeat_n(524_288, 4));
        let pick = select_merge_tier(&mixed, MAX_SEGMENTS, MAX_MERGE_ROWS);
        assert_eq!(pick, 8);
        assert!(mixed[..pick].iter().sum::<u64>() <= MAX_MERGE_ROWS);

        // Burst of 12 × 600k segments: merges 3 (1.8M <= 2M) per pass without exceeding cap.
        let burst = vec![600_000; 12];
        assert_eq!(select_merge_tier(&burst, MAX_SEGMENTS, MAX_MERGE_ROWS), 3);

        // At or below MAX_SEGMENTS sub-top-tier segments: nothing to merge.
        assert_eq!(
            select_merge_tier(
                &vec![DELTA_ROWS; MAX_SEGMENTS],
                MAX_SEGMENTS,
                MAX_MERGE_ROWS
            ),
            0
        );
    }

    #[tokio::test]
    async fn index_blobs_skips_small_deltas_and_decodes_manifest_indices() {
        use crate::blobs::blobs_schema;
        use crate::commit::{CommitBatch, Committer};
        use crate::layout::Store;
        use crate::tables::write::write_fragment;
        use arrow::array::{FixedSizeBinaryArray, Int64Array, StringArray, UInt64Array};
        use fg_core::Key;
        use fg_protocol::FragmentRef;
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let cache = crate::disk::BlockCache::open(&dir.path().join("cache"), 64 << 20).unwrap();
        let store = Arc::new(
            Store::open(dir.path().join("store").to_str().unwrap(), None, cache)
                .await
                .unwrap(),
        );
        let tables = Arc::new(Tables::new(store.clone()));
        let committer = Committer::new(tables.clone());
        let schema = blobs_schema();
        tables
            .declare(
                "blobs.lance",
                schema.clone(),
                crate::tables::TableKind::Blobs,
            )
            .await
            .unwrap();

        let make_batch = |start: u32, count: u32| -> RecordBatch {
            let hashes: Vec<[u8; 32]> = (start..start + count)
                .map(|i| Key::of(&i.to_le_bytes()).0)
                .collect();
            let packs: Vec<String> = (0..count).map(|_| "blobs/0/p.pack".to_string()).collect();
            let offs: Vec<u64> = (0..count).map(|i| u64::from(i) * 16).collect();
            let lens: Vec<u64> = vec![16; count as usize];
            let writtens: Vec<i64> = vec![1; count as usize];
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(FixedSizeBinaryArray::try_from_iter(hashes.iter()).unwrap()),
                    Arc::new(StringArray::from(packs)),
                    Arc::new(UInt64Array::from(offs)),
                    Arc::new(UInt64Array::from(lens)),
                    Arc::new(Int64Array::from(writtens)),
                ],
            )
            .unwrap()
        };

        // 1. Append first small batch and build initial hash_idx.
        let (f1, _) = write_fragment(
            &store,
            "blobs.lance",
            &schema,
            FragmentRef::Id(0),
            make_batch(0, 10),
        )
        .await
        .unwrap();
        let mut cb = CommitBatch::new("blobs.lance", crate::catalog::db::VersionKind::Job, vec![]);
        cb.appends.push(f1);
        committer.commit(cb, vec![]).await.unwrap();

        let idx_batch = index_blobs(&tables)
            .await
            .unwrap()
            .expect("initial hash_idx");
        committer.commit(idx_batch, vec![]).await.unwrap();

        // Verify decode_manifest_indices extracts the live segment UUID directly from manifest bytes.
        let head = tables.head("blobs.lance").await.unwrap();
        let (m, _) = crate::tables::open::decode_manifest_file(&head.manifest).unwrap();
        let decoded = crate::tables::open::decode_manifest_indices(&head.manifest, &m);
        let expected: Vec<String> = head
            .dataset
            .load_indices()
            .await
            .unwrap()
            .iter()
            .map(|i| i.uuid.to_string())
            .collect();
        assert_eq!(decoded, expected);
        assert_eq!(decoded.len(), 1);
        // Verify index_blobs wrote `_fg/hashbloom/<segment>.bin` alongside the segment.
        let bloom_path = store.path(&format!("blobs.lance/_fg/hashbloom/{}.bin", decoded[0]));
        let bloom_bytes = store
            .object_store
            .get_opts(&bloom_path, object_store::GetOptions::default())
            .await
            .expect("hashbloom sidecar exists")
            .bytes()
            .await
            .unwrap();
        let hf = HashFilter::from_bytes(&decoded[0], bloom_bytes).unwrap();
        assert!(hf.may_contain(&Key::of(&0u32.to_le_bytes()).0));
        assert!(hf.may_contain(&Key::of(&9u32.to_le_bytes()).0));

        // 2. Append another small batch (< DELTA_ROWS): index_blobs must NOT create a delta commit.
        let (f2, _) = write_fragment(
            &store,
            "blobs.lance",
            &schema,
            FragmentRef::Id(0),
            make_batch(10, 20),
        )
        .await
        .unwrap();
        let mut cb2 = CommitBatch::new("blobs.lance", crate::catalog::db::VersionKind::Job, vec![]);
        cb2.appends.push(f2);
        committer.commit(cb2, vec![]).await.unwrap();

        assert!(
            index_blobs(&tables).await.unwrap().is_none(),
            "small blobs.lance append below DELTA_ROWS must not trigger an index commit"
        );
    }

    #[test]
    fn select_unindexed_batch_caps_at_max_merge_rows() {
        let mk = |id: u64, rows: usize| {
            let mut f = Fragment::new(id);
            f.physical_rows = Some(rows);
            f
        };
        let frags = [
            mk(0, 800_000),
            mk(1, 900_000),
            mk(2, 700_000),
            mk(3, 500_000),
        ];
        // 800k + 900k = 1.7M <= 2M, adding 700k would exceed 2M -> stops at [0, 1].
        assert_eq!(select_unindexed_batch(&frags, MAX_MERGE_ROWS), vec![0, 1]);
        // Single fragment larger than cap still makes forward progress (takes at least 1).
        let huge = [mk(9, 3_500_000), mk(10, 100)];
        assert_eq!(select_unindexed_batch(&huge, MAX_MERGE_ROWS), vec![9]);
    }

    #[tokio::test]
    async fn index_cache_skips_small_and_indexes_at_delta_threshold() {
        use crate::cache::store::{CACHE_INDEX, CACHE_KEY};
        use crate::commit::Committer;
        use crate::disk::BlockCache;
        use crate::layout::Store;
        use crate::tables::columns::key_array_values;
        use crate::tables::write::write_fragment;
        use arrow::array::Int64Array;
        use fg_core::StoredKey;
        use fg_protocol::FragmentRef;
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let cache = BlockCache::open(&dir.path().join("disk"), 64 << 20).unwrap();
        let store = Arc::new(
            Store::open(&dir.path().join("store").to_string_lossy(), None, cache)
                .await
                .unwrap(),
        );
        let tables = Arc::new(Tables::new(store.clone()));
        let committer = Committer::new(tables.clone());
        let schema = Arc::new(Schema::new(vec![
            Field::new(CACHE_KEY, crate::tables::columns::key_type(), false),
            Field::new("value", DataType::Int64, true),
        ]));
        tables
            .declare("cache:demo", schema.clone(), TableKind::Cache)
            .await
            .unwrap();
        let mk_batch = |lo: usize, hi: usize| {
            let keys: Vec<StoredKey> = (lo..hi)
                .map(|i| {
                    let mut b = [0u8; 16];
                    b[..8].copy_from_slice(&(i as u64).to_le_bytes());
                    StoredKey(b)
                })
                .collect();
            let vals: Vec<i64> = (lo..hi).map(|i| i as i64).collect();
            RecordBatch::try_new(
                schema.clone(),
                vec![key_array_values(&keys), Arc::new(Int64Array::from(vals))],
            )
            .unwrap()
        };

        // Below DELTA_ROWS: index_cache returns None.
        let (f1, _) = write_fragment(
            &store,
            "cache:demo",
            &schema,
            FragmentRef::Id(0),
            mk_batch(0, 100),
        )
        .await
        .unwrap();
        let mut cb = CommitBatch::new("cache:demo", crate::catalog::db::VersionKind::Job, vec![]);
        cb.appends.push(f1);
        committer.commit(cb, vec![]).await.unwrap();
        assert!(index_cache(&tables, "cache:demo").await.unwrap().is_none());

        // Cross DELTA_ROWS: index_cache builds `__fg_key_idx` and subsequent call is a no-op.
        let (f2, _) = write_fragment(
            &store,
            "cache:demo",
            &schema,
            FragmentRef::Id(0),
            mk_batch(100, DELTA_ROWS as usize + 100),
        )
        .await
        .unwrap();
        let mut cb2 = CommitBatch::new("cache:demo", crate::catalog::db::VersionKind::Job, vec![]);
        cb2.appends.push(f2);
        committer.commit(cb2, vec![]).await.unwrap();
        let idx_cb = index_cache(&tables, "cache:demo")
            .await
            .unwrap()
            .expect("cache past DELTA_ROWS must build __fg_key_idx");
        committer.commit(idx_cb, vec![]).await.unwrap();

        let head = tables.head("cache:demo").await.unwrap();
        let segs = head
            .dataset
            .load_indices_by_name(CACHE_INDEX)
            .await
            .unwrap();
        assert_eq!(segs.len(), 1);
        assert!(index_cache(&tables, "cache:demo").await.unwrap().is_none());
    }

    #[test]
    fn column_of_maps_cache_index_to_cache_key() {
        assert_eq!(column_of(ID_INDEX), "_id");
        assert_eq!(column_of(BLOB_HASH_INDEX), "hash");
        assert_eq!(
            column_of(crate::cache::store::CACHE_INDEX),
            crate::cache::store::CACHE_KEY
        );
        assert_eq!(column_of("__fg_btree_score"), "score");
        assert_eq!(column_of("__fg_zone_ts"), "ts");
    }
}
