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
/// `merge(k)` tiers keep at most this many live segments (risks-lance R14).
pub const MAX_SEGMENTS: usize = 8;
const BTREE_PREFIX: &str = "__fg_btree_";
const ZONE_PREFIX: &str = "__fg_zone_";
/// Bits per id and hashes per id of an `IdFilter` (≈ 1% false positives).
const BITS_PER_ID: usize = 10;
const HASHES: usize = 7;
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

/// `hash_idx` on `blobs.lance`: created on the first pack, then a delta per unindexed
/// fragment, and a tier merge past `MAX_SEGMENTS`.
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
        Some(build(ds, BLOB_HASH_INDEX, "hash", None).await?)
    } else if !unindexed(ds, &segs).is_empty() {
        Some(delta(ds, BLOB_HASH_INDEX, "hash").await?)
    } else {
        merge_tier(ds, BLOB_HASH_INDEX).await?
    };
    Ok(d.map(|d| CommitBatch::maintenance("blobs.lance", Maintenance::CreateIndex(d))))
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

/// A delta segment over the index's unindexed fragments (`OptimizeOptions::append()`'s
/// shape: no existing segment is merged).
async fn delta(ds: &Dataset, index: &str, column: &str) -> Result<IndexDelta> {
    let segs = ds.load_indices_by_name(index).await.map_err(lance_err)?;
    let ids: Vec<u32> = unindexed(ds, &segs).iter().map(|f| f.id as u32).collect();
    build(ds, index, column, Some(ids)).await
}

/// Past `MAX_SEGMENTS` segments: one segment over every fragment the index covers.
async fn merge_tier(ds: &Dataset, index: &str) -> Result<Option<IndexDelta>> {
    let segs = ds.load_indices_by_name(index).await.map_err(lance_err)?;
    if segs.len() <= MAX_SEGMENTS {
        return Ok(None);
    }
    let live: BTreeSet<u32> = ds.fragments().iter().map(|f| f.id as u32).collect();
    let covered: BTreeSet<u32> = segs
        .iter()
        .filter_map(|s| s.fragment_bitmap.as_ref())
        .flat_map(|b| b.iter())
        .filter(|id| live.contains(id))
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
    merged.removed = segs.iter().map(|s| s.uuid.to_string()).collect();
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
}
