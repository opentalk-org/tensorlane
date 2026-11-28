//! Reads of committed tables: scans in any or `_pos` order, rows by `_id`, the changed
//! `_id`s between two versions, the restart id tail, fragment `_pos` bounds, and the rows of
//! one committed fragment (committed yields, spec 7.17).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, LazyLock};
use parking_lot::Mutex;

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, ListArray, RecordBatch, StringArray, UInt32Array,
};
use arrow::datatypes::Int64Type;
use arrow_schema::{Schema as ArrowSchema, SchemaRef};
use datafusion::error::DataFusionError;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use fg_core::{Error, Key, Result};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use lance::Dataset;
use lance::dataset::scanner::Scanner;
use lance::index::DatasetIndexExt;
use lance_table::format::Fragment;

use crate::cache::keys::hash_row_values;
use crate::cache::store::probe_index;
use crate::lance_err;
use crate::tables::Tables;
use crate::tables::indexes::ID_INDEX;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Order {
    Any,
    Pos,
}

/// Committed rows with these `_id`s, as `existing_rows` returns them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Origin {
    pub pos: Vec<i64>,
    pub job: Option<String>,
    pub parent: Option<String>,
}

/// `changed_ids`' result. `_pos` is part of the row hash, so a moved row is changed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Changes {
    Rows {
        changed: Vec<String>,
        deleted: Vec<String>,
    },
    TooMany,
}

pub const DIFF_ROWS: usize = 1 << 18;
/// Passes of `DIFF_ROWS` pairs per version before `TooMany` (spec 5.64).
const DIFF_PASSES: usize = 4;
const BATCH: u32 = 8192;
/// Max rows per Lance `take_rows` / `take` call so Arrow 32-bit offsets stay well below `i32::MAX`.
pub const TAKE_ROWS_CHUNK: usize = 8_192;

fn is_offset_overflow(err: &lance::Error) -> bool {
    matches!(err, lance::Error::Arrow { message, .. } if message.contains("Offset overflow"))
        || err.to_string().contains("Offset overflow")
}

/// Max concurrent chunked Lance takes in `take_rows_batches` / `take_batches`.
const TAKE_CONCURRENCY: usize = 8;

async fn take_ranges_adaptive<F, Fut>(
    len: usize,
    chunk_rows: usize,
    fetch: F,
) -> Result<Vec<RecordBatch>>
where
    F: Fn(std::ops::Range<usize>) -> Fut,
    Fut: std::future::Future<Output = std::result::Result<RecordBatch, lance::Error>>,
{
    if len == 0 {
        return Ok(Vec::new());
    }
    let step = chunk_rows.max(1);
    let mut initial: Vec<std::ops::Range<usize>> = Vec::with_capacity(len.div_ceil(step));
    let mut start = 0;
    while start < len {
        let end = (start + step).min(len);
        initial.push(start..end);
        start = end;
    }
    // Fetch independent chunks concurrently in exact input order, then adaptively bisect any
    // chunk that still hits Arrow's 2 GiB 32-bit offset limit.
    let results: Vec<(std::ops::Range<usize>, std::result::Result<RecordBatch, lance::Error>)> =
        futures::stream::iter(initial)
            .map(|r| {
                let fut = fetch(r.clone());
                async move { (r, fut.await) }
            })
            .buffered(TAKE_CONCURRENCY)
            .collect()
            .await;
    let mut out = Vec::with_capacity(results.len());
    for (range, res) in results {
        match res {
            Ok(batch) => {
                if batch.num_rows() > 0 {
                    out.push(batch);
                }
            }
            Err(err) if is_offset_overflow(&err) && (range.end - range.start) > 1 => {
                let mid = range.start + (range.end - range.start) / 2;
                let mut stack = vec![mid..range.end, range.start..mid];
                while let Some(sub) = stack.pop() {
                    let n = sub.end - sub.start;
                    match fetch(sub.clone()).await {
                        Ok(batch) => {
                            if batch.num_rows() > 0 {
                                out.push(batch);
                            }
                        }
                        Err(e) if is_offset_overflow(&e) && n > 1 => {
                            let m = sub.start + n / 2;
                            stack.push(m..sub.end);
                            stack.push(sub.start..m);
                        }
                        Err(e) => return Err(lance_err(e)),
                    }
                }
            }
            Err(err) => return Err(lance_err(err)),
        }
    }
    Ok(out)
}

/// Like `Dataset::take_rows`, chunked to `TAKE_ROWS_CHUNK` rows and adaptively bisected if a
/// slice still overflows Arrow's 2 GiB 32-bit offset limit. Preserves exact `addrs` order.
pub async fn take_rows_batches(
    ds: &Dataset,
    addrs: &[u64],
    proj: &lance::datatypes::Schema,
) -> Result<Vec<RecordBatch>> {
    take_rows_batches_with_chunk(ds, addrs, proj, TAKE_ROWS_CHUNK).await
}

async fn take_rows_batches_with_chunk(
    ds: &Dataset,
    addrs: &[u64],
    proj: &lance::datatypes::Schema,
    chunk_rows: usize,
) -> Result<Vec<RecordBatch>> {
    take_ranges_adaptive(addrs.len(), chunk_rows, |r| {
        let proj = proj.clone();
        async move { ds.take_rows(&addrs[r], proj).await }
    })
    .await
}

/// Like `Dataset::take`, chunked to `TAKE_ROWS_CHUNK` rows and adaptively bisected on Arrow
/// 32-bit offset overflow. Preserves exact `indices` order.
pub async fn take_batches(
    ds: &Dataset,
    indices: &[u64],
    proj: &lance::datatypes::Schema,
) -> Result<Vec<RecordBatch>> {
    take_ranges_adaptive(indices.len(), TAKE_ROWS_CHUNK, |r| {
        let proj = proj.clone();
        async move { ds.take(&indices[r], proj).await }
    })
    .await
}

/// Columns (all when empty), an SQL filter and an order → a stream. `Order::Pos` merges the
/// table's fragment chains by `_pos` (fragments of a chain follow each other without
/// overlap).
pub fn scan(
    ds: &Dataset,
    columns: &[String],
    filter: Option<&str>,
    order: Order,
) -> Result<SendableRecordBatchStream> {
    let cols: Vec<String> = if columns.is_empty() {
        ds.schema().fields.iter().map(|f| f.name.clone()).collect()
    } else {
        columns.to_vec()
    };
    let out: SchemaRef = Arc::new(ArrowSchema::from(
        &ds.schema().project(&cols).map_err(lance_err)?,
    ));
    if order == Order::Any {
        return Ok(Box::pin(RecordBatchStreamAdapter::new(
            out,
            lance_stream(scanner(ds, &cols, filter, None)?),
        )));
    }
    let added = !cols.iter().any(|c| c == "_pos");
    let read: Vec<String> = cols
        .iter()
        .cloned()
        .chain(added.then(|| "_pos".to_string()))
        .collect();
    let read_schema: SchemaRef = Arc::new(ArrowSchema::from(
        &ds.schema().project(&read).map_err(lance_err)?,
    ));
    // The filter is checked now, so a bad one fails here and not inside the stream.
    scanner(ds, &read, filter, None)?;
    let (ds, filter, keep) = (ds.clone(), filter.map(str::to_string), cols.len());
    let merged = futures::stream::once(async move {
        let ids: Vec<u64> = ds.manifest().fragments.iter().map(|f| f.id).collect();
        let mut streams = Vec::new();
        for chain in chains(pos_bounds(&ds, &ids).await?) {
            let frags: Vec<Fragment> = chain
                .iter()
                .filter_map(|id| ds.get_fragment(*id as usize).map(|f| f.metadata().clone()))
                .collect();
            let s = scanner(&ds, &read, filter.as_deref(), Some(frags))?;
            streams.push(Box::pin(RecordBatchStreamAdapter::new(
                read_schema.clone(),
                lance_stream(s),
            )) as SendableRecordBatchStream);
        }
        Ok::<_, Error>(pos_merge(read_schema, streams))
    })
    .map_err(|e| DataFusionError::External(Box::new(e)))
    .try_flatten()
    .map(move |b| match b {
        Ok(b) if added => b
            .project(&(0..keep).collect::<Vec<_>>())
            .map_err(DataFusionError::from),
        b => b,
    });
    Ok(Box::pin(RecordBatchStreamAdapter::new(out, merged)))
}

/// `cache::store::probe_index` on `__fg_id_idx`, then chunked takes of `columns` at the hits.
pub async fn by_ids(ds: &Dataset, ids: &StringArray, columns: &[String]) -> Result<RecordBatch> {
    let (batch, _) = by_ids_with_addrs(ds, ids, columns).await?;
    Ok(batch)
}

/// Like [`by_ids_with_addrs`], returning bounded batches without concatenating them into one
/// `RecordBatch`.
pub async fn by_ids_batches(
    ds: &Dataset,
    ids: &StringArray,
    columns: &[String],
) -> Result<Vec<(RecordBatch, Vec<u64>)>> {
    let keys: Vec<&[u8]> = (0..ids.len())
        .filter(|i| ids.is_valid(*i))
        .map(|i| ids.value(i).as_bytes())
        .collect();
    let addrs: Vec<u64> = probe_ids_of(ds, &keys)
        .await?
        .into_iter()
        .flatten()
        .collect();
    if addrs.is_empty() {
        return Ok(Vec::new());
    }
    let proj = ds.schema().project(columns).map_err(lance_err)?;
    let batches = take_rows_batches(ds, &addrs, &proj).await?;
    let mut out = Vec::with_capacity(batches.len());
    let mut off = 0usize;
    for batch in batches {
        let len = batch.num_rows();
        let end = (off + len).min(addrs.len());
        out.push((batch, addrs[off..end].to_vec()));
        off = end;
    }
    Ok(out)
}

/// Like [`by_ids`], also returning each matched row's Lance `_rowaddr` (`frag_id = addr >> 32`).
pub async fn by_ids_with_addrs(
    ds: &Dataset,
    ids: &StringArray,
    columns: &[String],
) -> Result<(RecordBatch, Vec<u64>)> {
    let keys: Vec<&[u8]> = (0..ids.len())
        .filter(|i| ids.is_valid(*i))
        .map(|i| ids.value(i).as_bytes())
        .collect();
    let addrs: Vec<u64> = probe_ids_of(ds, &keys)
        .await?
        .into_iter()
        .flatten()
        .collect();
    let proj = ds.schema().project(columns).map_err(lance_err)?;
    let mut parts = take_rows_batches(ds, &addrs, &proj).await?;
    let batch = match parts.len() {
        0 => RecordBatch::new_empty(Arc::new(ArrowSchema::from(&proj))),
        1 => parts.pop().expect("one"),
        _ => arrow::compute::concat_batches(&Arc::new(ArrowSchema::from(&proj)), &parts)
            .map_err(Error::storage)?,
    };
    Ok((batch, addrs))
}

/// Committed rows with these `_id`s: (row address, `_pos`, `_job`, `_parent`). Hits are only
/// fragments in the head (spec 5.26, `probe_index`). The id tail is the caller's (spec 6.7).
pub async fn existing_rows(ds: &Dataset, ids: &[&str]) -> Result<HashMap<String, (u64, Origin)>> {
    let keys: Vec<&[u8]> = ids.iter().map(|s| s.as_bytes()).collect();
    let addrs: Vec<u64> = probe_ids_of(ds, &keys)
        .await?
        .into_iter()
        .flatten()
        .collect();
    let mut out = HashMap::new();
    if addrs.is_empty() {
        return Ok(out);
    }
    let cols: Vec<&str> = ["_id", "_pos", "_job", "_parent"]
        .into_iter()
        .filter(|c| ds.schema().field(c).is_some())
        .collect();
    let proj = ds.schema().project(&cols).map_err(lance_err)?;
    let batches = take_rows_batches(ds, &addrs, &proj).await?;
    let mut off = 0usize;
    for b in batches {
        let id = string_col(&b, "_id")?;
        let pos = b.column_by_name("_pos").map(|c| c.as_list::<i32>().clone());
        let job = b
            .column_by_name("_job")
            .and_then(|c| c.as_string_opt::<i32>().cloned());
        let parent = b
            .column_by_name("_parent")
            .and_then(|c| c.as_string_opt::<i32>().cloned());
        let opt = |c: &Option<StringArray>, i: usize| {
            c.as_ref()
                .filter(|c| c.is_valid(i))
                .map(|c| c.value(i).to_string())
        };
        let n = b.num_rows();
        let slice = &addrs[off..(off + n).min(addrs.len())];
        for (i, addr) in slice.iter().enumerate() {
            let origin = Origin {
                pos: pos.as_ref().map(|p| pos_at(p, i)).unwrap_or_default(),
                job: opt(&job, i),
                parent: opt(&parent, i),
            };
            out.insert(id.value(i).to_string(), (*addr, origin));
        }
        off += slice.len();
    }
    Ok(out)
}

/// `_id` + row hash per version over the fragments whose manifest entry differs; `TooMany`
/// past `DIFF_ROWS` pairs in `DIFF_PASSES` passes per version (spec 5.64).
/// plan gap (simplified): the row budget is checked from the differing fragments' row
/// counts before reading, and each version's pairs are read in one go.
pub async fn changed_ids(old: &Dataset, new: &Dataset) -> Result<Changes> {
    let olds: HashMap<u64, &Fragment> =
        old.manifest().fragments.iter().map(|f| (f.id, f)).collect();
    let news: HashMap<u64, &Fragment> =
        new.manifest().fragments.iter().map(|f| (f.id, f)).collect();
    let old_diff: Vec<Fragment> = olds
        .values()
        .filter(|f| news.get(&f.id) != Some(*f))
        .map(|f| (*f).clone())
        .collect();
    let new_diff: Vec<Fragment> = news
        .values()
        .filter(|f| olds.get(&f.id) != Some(*f))
        .map(|f| (*f).clone())
        .collect();
    let rows = |fs: &[Fragment]| {
        fs.iter()
            .map(|f| f.physical_rows.unwrap_or(0))
            .sum::<usize>()
    };
    if rows(&old_diff) > DIFF_ROWS * DIFF_PASSES || rows(&new_diff) > DIFF_ROWS * DIFF_PASSES {
        return Ok(Changes::TooMany);
    }
    let mut user: BTreeSet<String> = new
        .schema()
        .fields
        .iter()
        .chain(old.schema().fields.iter())
        .map(|f| f.name.clone())
        .filter(|n| !n.starts_with('_'))
        .collect();
    let mut cols: Vec<String> = vec!["_id".into(), "_pos".into()];
    cols.extend(std::mem::take(&mut user));
    let before = pairs(old, old_diff, &cols).await?;
    let after = pairs(new, new_diff, &cols).await?;
    let mut changed: Vec<String> = after
        .iter()
        .filter(|(id, h)| before.get(*id) != Some(*h))
        .map(|(id, _)| id.clone())
        .collect();
    let mut deleted: Vec<String> = before
        .keys()
        .filter(|id| !after.contains_key(*id))
        .cloned()
        .collect();
    changed.sort();
    deleted.sort();
    Ok(Changes::Rows { changed, deleted })
}

/// Restart id tail (spec 6.33): `_id`, `_pos`, `_job`, `_parent` and the row address of the
/// given fragments.
pub async fn id_rows(ds: &Dataset, fragments: &[u64]) -> Result<RecordBatch> {
    let cols: Vec<String> = ["_id", "_pos", "_job", "_parent"]
        .into_iter()
        .filter(|c| ds.schema().field(c).is_some())
        .map(str::to_string)
        .collect();
    let frags: Vec<Fragment> = ds
        .manifest()
        .fragments
        .iter()
        .filter(|f| fragments.contains(&f.id))
        .cloned()
        .collect();
    let mut s = scanner(ds, &cols, None, Some(frags))?;
    s.with_row_address();
    s.try_into_batch().await.map_err(lance_err)
}

/// Process-wide cache of exact `(min, max)` `_pos` bounds per `(dataset_uri, first_file, deletion_file_id)`.
/// Because base files are immutable and any delete creates a new deletion file id, a cached
/// entry is exact for the lifetime of that `(file, del_id)` pair and avoids rescanning `_pos`.
type PosBoundsKey = (String, String, Option<u64>);
type PosBoundsVal = Option<(Vec<i64>, Vec<i64>)>;

static POS_BOUNDS_CACHE: LazyLock<Mutex<HashMap<PosBoundsKey, PosBoundsVal>>> =
    LazyLock::new(Default::default);
const POS_BOUNDS_CAP: usize = 1 << 18;

fn bounds_cache_key(ds: &Dataset, f: &Fragment) -> (String, String, Option<u64>) {
    (
        ds.uri().to_string(),
        f.files.first().map(|d| d.path.clone()).unwrap_or_default(),
        f.deletion_file.as_ref().map(|d| d.id),
    )
}

/// Exact `(min, max)` live `_pos` of each fragment that has rows (spec 6.1 refill): scans
/// only the `_pos` column once per `(first_file, deletion_file_id)` in parallel and caches
/// the result, so unsorted fragments (`Edit::Update`, out-of-order yields) always get exact
/// bounds without repeated scans on the read path.
pub async fn pos_bounds(ds: &Dataset, fragments: &[u64]) -> Result<Vec<(u64, Vec<i64>, Vec<i64>)>> {
    if ds.schema().field("_pos").is_none() {
        return Ok(Vec::new());
    }
    let mut out = Vec::with_capacity(fragments.len());
    let mut missing = Vec::new();
    {
        let cache = POS_BOUNDS_CACHE.lock();
        for &id in fragments {
            let Some(f) = ds.get_fragment(id as usize) else {
                continue;
            };
            let meta = f.metadata();
            if f.fast_logical_rows().map_err(lance_err)? == 0 {
                continue;
            }
            let key = bounds_cache_key(ds, meta);
            if let Some(hit) = cache.get(&key) {
                if let Some((lo, hi)) = hit {
                    out.push((id, lo.clone(), hi.clone()));
                }
            } else {
                missing.push((id, meta.clone(), key));
            }
        }
    }
    if missing.is_empty() {
        return Ok(out);
    }
    let reads = missing.into_iter().map(|(id, frag, key)| async move {
        let mut s = ds.scan();
        s.with_fragments(vec![frag]);
        s.project(&["_pos"]).map_err(lance_err)?;
        let mut stream = s.try_into_stream().await.map_err(lance_err)?;
        let mut min_pos: Option<Vec<i64>> = None;
        let mut max_pos: Option<Vec<i64>> = None;
        while let Some(b) = stream.try_next().await.map_err(lance_err)? {
            let l = b.column(0).as_list::<i32>();
            for i in 0..l.len() {
                if l.is_null(i) {
                    continue;
                }
                let p = pos_at(l, i);
                if min_pos.as_ref().is_none_or(|m| p < *m) {
                    min_pos = Some(p.clone());
                }
                if max_pos.as_ref().is_none_or(|m| p > *m) {
                    max_pos = Some(p);
                }
            }
        }
        Ok::<_, Error>((id, key, min_pos.zip(max_pos)))
    });
    let computed = futures::future::try_join_all(reads).await?;
    let mut cache = POS_BOUNDS_CACHE.lock();
    if cache.len() > POS_BOUNDS_CAP {
        cache.clear();
    }
    for (id, key, bounds) in computed {
        cache.insert(key, bounds.clone());
        if let Some((lo, hi)) = bounds {
            out.push((id, lo, hi));
        }
    }
    Ok(out)
}

/// Last committed yield of `resume_type` (optionally filtered to `call`):
/// `(fragment_id, call_id, job_id, pos)` of the row with the largest `_pos[0]`.
pub async fn last_yield_of_type(
    ds: &Dataset,
    resume_type: &str,
    call: Option<&str>,
) -> Result<Option<(u64, String, String, u64)>> {
    for col in ["_pos", "_call", "_job", "type"] {
        if ds.schema().field(col).is_none() {
            return Ok(None);
        }
    }
    let mut best: Option<(u64, String, String, u64)> = None;
    for frag in ds.manifest().fragments.iter() {
        let mut s = ds.scan();
        s.with_fragments(vec![frag.clone()]);
        s.project(&["_pos", "_call", "_job", "type"])
            .map_err(lance_err)?;
        let mut stream = s.try_into_stream().await.map_err(lance_err)?;
        while let Some(b) = stream.try_next().await.map_err(lance_err)? {
            let pos_col = b.column(0).as_list::<i32>();
            let Some(call_col) = b.column(1).as_string_opt::<i32>() else {
                continue;
            };
            let Some(job_col) = b.column(2).as_string_opt::<i32>() else {
                continue;
            };
            let Some(type_col) = b.column(3).as_string_opt::<i32>() else {
                continue;
            };
            for i in 0..b.num_rows() {
                if pos_col.is_null(i)
                    || call_col.is_null(i)
                    || job_col.is_null(i)
                    || type_col.is_null(i)
                {
                    continue;
                }
                if type_col.value(i) != resume_type {
                    continue;
                }
                let cid = call_col.value(i);
                if call.is_some_and(|want| want != cid) {
                    continue;
                }
                let p = pos_at(pos_col, i);
                let Some(&first) = p.first() else { continue };
                if first < 0 {
                    continue;
                }
                let pos = first as u64;
                if best.as_ref().is_none_or(|b| pos >= b.3) {
                    best = Some((frag.id, cid.to_string(), job_col.value(i).to_string(), pos));
                }
            }
        }
    }
    Ok(best)
}

/// Whether the rows of `b` are in `_pos` order (true without `_pos`).
pub fn sorted_by_pos(b: &RecordBatch) -> bool {
    b.column_by_name("_pos")
        .map(|c| c.as_list::<i32>())
        .is_none_or(|l| (1..l.len()).all(|i| pos_at(l, i - 1) <= pos_at(l, i)))
}

/// The rows of `b` in `_pos` order.
pub fn sort_by_pos(b: RecordBatch) -> Result<RecordBatch> {
    if sorted_by_pos(&b) {
        return Ok(b);
    }
    let l = b
        .column_by_name("_pos")
        .expect("sorted_by_pos is true without _pos")
        .as_list::<i32>();
    let keys: Vec<Vec<i64>> = (0..l.len()).map(|i| pos_at(l, i)).collect();
    let mut idx: Vec<u32> = (0..l.len() as u32).collect();
    idx.sort_by(|x, y| keys[*x as usize].cmp(&keys[*y as usize]));
    arrow::compute::take_record_batch(&b, &UInt32Array::from(idx)).map_err(Error::storage)
}

impl Tables {
    /// The rows of one committed fragment whose `_pos` (first element) is in `positions`,
    /// from its manifest entry row (a serialized `DataFragment`), no manifest read (spec
    /// 7.17 committed yields).
    /// plan gap: the entry needs a dataset of the table for its schema and object store:
    /// the held head, else `head` (one read on a cold coordinator).
    pub async fn read_fragment(
        &self,
        table: &str,
        entry: &[u8],
        positions: &[u64],
    ) -> Result<RecordBatch> {
        let pb = <lance_table::format::pb::DataFragment as prost::Message>::decode(entry)
            .map_err(Error::storage)?;
        let frag = Fragment::try_from(pb).map_err(lance_err)?;
        let ds = match self.held(table) {
            Some(h) => h,
            None => self.head(table).await?,
        }
        .dataset;
        let schema = ds.schema().clone();
        let ff = lance::dataset::fragment::FileFragment::new(Arc::new(ds), frag);
        let gone = |e: lance::Error| match e {
            lance::Error::NotFound { .. } => {
                Error::NotFound(format!("{table}: files of a committed fragment: {e}"))
            }
            e => lance_err(e),
        };
        let reader = ff
            .open(&schema, lance::dataset::fragment::FragReadConfig::default())
            .await
            .map_err(gone)?;
        let parts: Vec<RecordBatch> = reader
            .read_all(BATCH)
            .await
            .map_err(gone)?
            .buffered(1)
            .try_collect()
            .await
            .map_err(gone)?;
        let b = arrow::compute::concat_batches(&Arc::new(ArrowSchema::from(&schema)), &parts)
            .map_err(Error::storage)?;
        let want: HashSet<i64> = positions.iter().map(|p| *p as i64).collect();
        let l = b
            .column_by_name("_pos")
            .ok_or_else(|| Error::Storage(format!("{table} has no _pos")))?
            .as_list::<i32>();
        let mask = BooleanArray::from(
            (0..l.len())
                .map(|i| pos_at(l, i).first().is_some_and(|p| want.contains(p)))
                .collect::<Vec<_>>(),
        );
        arrow::compute::filter_record_batch(&b, &mask).map_err(Error::storage)
    }
}

// ---- private and crate helpers

/// `_pos` of row `i` of a list<int64> column.
pub(crate) fn pos_at(l: &ListArray, i: usize) -> Vec<i64> {
    l.value(i).as_primitive::<Int64Type>().values().to_vec()
}

/// `cache::keys::hash_row_values` over the user columns + `_pos` (dedup D15); also used by
/// `write::sync_literal`.
pub(crate) fn row_hashes(b: &RecordBatch) -> Vec<Key> {
    let cols: Vec<ArrayRef> = b
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| f.name() == "_pos" || !f.name().starts_with('_'))
        .map(|(i, _)| b.column(i).clone())
        .collect();
    hash_row_values(&cols, b.num_rows())
}

/// The physical rows (deleted rows included) of `columns` of one fragment.
pub(crate) async fn read_physical(
    ds: &Dataset,
    fragment: u64,
    columns: &[&str],
) -> Result<RecordBatch> {
    let f = ds
        .get_fragment(fragment as usize)
        .ok_or_else(|| Error::Storage(format!("no fragment {fragment}")))?;
    let rows = match f.metadata().physical_rows {
        Some(n) => n as u64,
        None => f.physical_rows().await.map_err(lance_err)? as u64,
    };
    let proj = ds.schema().project(columns).map_err(lance_err)?;
    let parts: Vec<RecordBatch> = f
        .read_physical_slice(0..rows, &proj, BATCH)
        .await
        .map_err(lance_err)?
        .buffered(1)
        .try_collect()
        .await
        .map_err(lance_err)?;
    arrow::compute::concat_batches(&Arc::new(ArrowSchema::from(&proj)), &parts)
        .map_err(Error::storage)
}

/// The fragments of `ds` no segment of `index` covers.
pub(crate) async fn unindexed_fragments(ds: &Dataset, index: &str) -> Result<Vec<u64>> {
    let indices = ds.load_indices().await.map_err(lance_err)?;
    let covered = indices
        .iter()
        .filter(|m| m.name == index)
        .filter_map(|m| m.fragment_bitmap.as_ref())
        .fold(roaring::RoaringBitmap::new(), |a, b| a | b);
    Ok(ds
        .manifest()
        .fragments
        .iter()
        .map(|f| f.id)
        .filter(|id| !covered.contains(*id as u32))
        .collect())
}

async fn probe_ids_of(ds: &Dataset, keys: &[&[u8]]) -> Result<Vec<Option<u64>>> {
    if ds.schema().field("_id").is_none() || keys.is_empty() {
        return Ok(vec![None; keys.len()]);
    }
    let unindexed = unindexed_fragments(ds, ID_INDEX).await?;
    probe_index(ds, ID_INDEX, "_id", keys, &unindexed, None).await
}

fn string_col(b: &RecordBatch, name: &str) -> Result<StringArray> {
    b.column_by_name(name)
        .and_then(|c| c.as_string_opt::<i32>().cloned())
        .ok_or_else(|| Error::Storage(format!("no string column {name}")))
}

fn scanner(
    ds: &Dataset,
    columns: &[String],
    filter: Option<&str>,
    fragments: Option<Vec<Fragment>>,
) -> Result<Scanner> {
    let mut s = ds.scan();
    s.project(columns).map_err(lance_err)?;
    if let Some(f) = filter {
        s.filter(f).map_err(|e| Error::Sql(e.to_string()))?;
    }
    if let Some(frags) = fragments {
        s.with_fragments(frags);
        s.scan_in_order(true);
    }
    Ok(s)
}

fn lance_stream(s: Scanner) -> BoxStream<'static, datafusion::error::Result<RecordBatch>> {
    let df = |e: lance::Error| DataFusionError::External(Box::new(e));
    futures::stream::once(async move { s.try_into_stream().await })
        .map_ok(move |st| st.map_err(df))
        .map_err(df)
        .try_flatten()
        .boxed()
}

/// `(_id, row hash)` of the rows of `fragments` (of `ds`), over the columns of `cols` `ds` has.
async fn pairs(
    ds: &Dataset,
    fragments: Vec<Fragment>,
    cols: &[String],
) -> Result<HashMap<String, Key>> {
    let mut out = HashMap::new();
    if fragments.is_empty() {
        return Ok(out);
    }
    let cols: Vec<String> = cols
        .iter()
        .filter(|c| ds.schema().field(c).is_some())
        .cloned()
        .collect();
    let mut s = lance_stream(scanner(ds, &cols, None, Some(fragments))?);
    while let Some(b) = s.next().await {
        let b = b.map_err(Error::storage)?;
        let id = string_col(&b, "_id")?;
        for (i, h) in row_hashes(&b).into_iter().enumerate() {
            out.insert(id.value(i).to_string(), h);
        }
    }
    Ok(out)
}

/// Fragment ids split into chains: each a run of fragments in `_pos` order without overlap.
fn chains(mut bounds: Vec<(u64, Vec<i64>, Vec<i64>)>) -> Vec<Vec<u64>> {
    bounds.sort_by(|a, b| a.1.cmp(&b.1));
    let mut chains: Vec<(Vec<i64>, Vec<u64>)> = Vec::new();
    for (id, first, last) in bounds {
        match chains.iter_mut().find(|(end, _)| *end < first) {
            Some((end, ids)) => {
                *end = last;
                ids.push(id);
            }
            None => chains.push((last, vec![id])),
        }
    }
    chains.into_iter().map(|(_, ids)| ids).collect()
}

/// One input of `pos_merge`: its stream and the batch it is at.
struct Src {
    s: SendableRecordBatchStream,
    b: Option<(RecordBatch, ListArray)>,
    at: usize,
}

/// `Order::Pos` over fragment chains: a k-way merge by `_pos`; each output batch is a run of
/// one chain's rows up to the next chain's head.
fn pos_merge(
    schema: SchemaRef,
    streams: Vec<SendableRecordBatchStream>,
) -> SendableRecordBatchStream {
    let srcs: Vec<Src> = streams
        .into_iter()
        .map(|s| Src { s, b: None, at: 0 })
        .collect();
    let merged = futures::stream::unfold(srcs, |mut srcs| async move {
        // Every source at a row, or gone.
        let mut i = 0;
        while i < srcs.len() {
            if srcs[i]
                .b
                .as_ref()
                .is_some_and(|(b, _)| srcs[i].at < b.num_rows())
            {
                i += 1;
                continue;
            }
            match srcs[i].s.next().await {
                Some(Ok(b)) => {
                    let Some(l) = b.column_by_name("_pos").map(|c| c.as_list::<i32>().clone())
                    else {
                        return Some((
                            Err(DataFusionError::Execution("no _pos".into())),
                            Vec::new(),
                        ));
                    };
                    (srcs[i].b, srcs[i].at) = (Some((b, l)), 0);
                }
                Some(Err(e)) => return Some((Err(e), Vec::new())),
                None => _ = srcs.remove(i),
            }
        }
        if srcs.is_empty() {
            return None;
        }
        let heads: Vec<Vec<i64>> = srcs
            .iter()
            .map(|s| {
                s.b.as_ref()
                    .map(|(_, l)| pos_at(l, s.at))
                    .expect("filled above")
            })
            .collect();
        let k = (0..heads.len())
            .min_by(|a, b| heads[*a].cmp(&heads[*b]))
            .expect("not empty");
        let next = (0..heads.len())
            .filter(|j| *j != k)
            .map(|j| &heads[j])
            .min()
            .cloned();
        let src = &mut srcs[k];
        let (b, l) = src.b.as_ref().expect("filled above");
        let start = src.at;
        let mut end = start + 1;
        while end < b.num_rows() && next.as_ref().is_none_or(|n| pos_at(l, end) <= *n) {
            end += 1;
        }
        let out = b.slice(start, end - start);
        src.at = end;
        Some((Ok(out), srcs))
    });
    Box::pin(RecordBatchStreamAdapter::new(schema, merged))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use arrow_schema::{DataType, Field};
    use lance::dataset::WriteParams;

    #[tokio::test]
    async fn take_ranges_adaptive_bisects_offset_overflow_and_preserves_order() {
        let vals: Vec<i64> = (0..10).collect();
        let schema = Arc::new(ArrowSchema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batches = take_ranges_adaptive(vals.len(), 6, |r| {
            let schema = schema.clone();
            let slice = vals[r].to_vec();
            async move {
                // Simulate Arrow 32-bit offset overflow whenever a slice exceeds 2 rows.
                if slice.len() > 2 {
                    return Err(lance::Error::from(
                        arrow::error::ArrowError::OffsetOverflowError(2_147_523_330),
                    ));
                }
                Ok(RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(slice))]).unwrap())
            }
        })
        .await
        .unwrap();
        let got: Vec<i64> = batches
            .iter()
            .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().iter().copied())
            .collect();
        assert_eq!(got, vals);
        assert!(batches.iter().all(|b| b.num_rows() <= 2));
    }

    #[tokio::test]
    async fn take_rows_batches_chunks_multi_fragment_dataset_in_exact_order() {
        let tmp = tempfile::tempdir().unwrap();
        let uri = tmp.path().join("t.lance").to_string_lossy().to_string();
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("_id", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let mk = |lo: i64, hi: i64| {
            let ids = StringArray::from((lo..hi).map(|i| format!("r{i}")).collect::<Vec<_>>());
            let vs = Int64Array::from((lo..hi).collect::<Vec<_>>());
            RecordBatch::try_new(schema.clone(), vec![Arc::new(ids), Arc::new(vs)]).unwrap()
        };
        let reader = arrow::record_batch::RecordBatchIterator::new(vec![Ok(mk(0, 7))], schema.clone());
        let _ds = Dataset::write(reader, &uri, Some(WriteParams::default()))
            .await
            .unwrap();
        let reader2 = arrow::record_batch::RecordBatchIterator::new(vec![Ok(mk(7, 15))], schema.clone());
        let ds = Dataset::write(
            reader2,
            &uri,
            Some(WriteParams {
                mode: lance::dataset::WriteMode::Append,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        drop(ds);
        let ds = Dataset::open(&uri).await.unwrap();
        let mut addrs = Vec::new();
        for f in ds.manifest().fragments.iter() {
            for off in 0..f.physical_rows.unwrap_or(0) as u64 {
                addrs.push((f.id << 32) | off);
            }
        }
        addrs.reverse();
        let proj = ds.schema().project(&["_id", "v"]).unwrap();
        let batches = take_rows_batches_with_chunk(&ds, &addrs, &proj, 4)
            .await
            .unwrap();
        assert_eq!(batches.len(), 4);
        assert!(batches.iter().all(|b| b.num_rows() <= 4));
        let got: Vec<i64> = batches
            .iter()
            .flat_map(|b| b.column(1).as_primitive::<Int64Type>().values().iter().copied())
            .collect();
        let expected: Vec<i64> = (0..15).rev().collect();
        assert_eq!(got, expected);
    }
}
