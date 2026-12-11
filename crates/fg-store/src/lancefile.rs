//! Reads of single Lance v2.2 files.

use crate::Ctx;
use crate::lance_write::VERSION;
use crate::objstore::{Store, store_error};
use arrow_array::RecordBatch;
use arrow_schema::Schema;
use fg_model::Result;
use futures::{StreamExt, TryStreamExt};
use lance::deps::datafusion::arrow::compute::concat_batches;
use lance::io::ObjectStore as LanceStore;
use lance_core::cache::LanceCache;
use lance_encoding::decoder::FilterExpression;
use lance_file::reader::{FileReader, FileReaderOptions};
use lance_io::ReadBatchParams;
use lance_io::scheduler::{ScanScheduler, SchedulerConfig};
use lance_io::utils::CachedFileSize;
use object_store::{ObjectStoreExt, memory::InMemory, path::Path};
use std::sync::Arc;

const WHOLE: u64 = 64 << 10;

pub(crate) async fn open(store: &Store, path: &Path, size: u64) -> Result<FileReader> {
    let (lance, sz) = match size {
        0 => {
            let bytes = store.get_whole(path).await?;
            let sz = bytes.len() as u64;
            let (mem, lance) = memory();
            mem.put(path, bytes.into()).await.map_err(store_error)?;
            (Arc::new(lance), sz)
        }
        1..=WHOLE => {
            let (mem, lance) = memory();
            mem.put(path, store.get(path, 0..size).await?.into()).await.map_err(store_error)?;
            (Arc::new(lance), size)
        }
        _ => (store.lance().clone(), size),
    };
    let cfg = SchedulerConfig::max_bandwidth(&lance);
    let file = ScanScheduler::new(lance, cfg).open_file(path, &CachedFileSize::new(sz)).await.ctx("read")?;
    let opts = FileReaderOptions::default();
    FileReader::try_open(file, None, Arc::default(), &LanceCache::no_cache(), opts).await.ctx("read")
}

fn memory() -> (Arc<InMemory>, LanceStore) {
    let (m, url) = (Arc::new(InMemory::new()), url::Url::parse("memory:///").expect("a url"));
    let lance = LanceStore::new(m.clone(), url, None, None, false, true, 64, 3, None);
    (m, lance)
}

pub(crate) async fn open_lazy(store: &Store, path: &Path) -> Result<FileReader> {
    let sz = store.head(path).await?.ok_or_else(|| fg_model::Error::NotFound(path.to_string()))?;
    open(store, path, sz).await
}

pub(crate) async fn read(reader: &FileReader, params: ReadBatchParams) -> Result<RecordBatch> {
    let stream = reader.read_stream(params, 64 * 1024, 4, FilterExpression::no_filter()).await.ctx("read")?;
    let batches: Vec<RecordBatch> = stream.try_collect().await.ctx("read")?;
    Ok(concat_batches(&Arc::new(Schema::from(reader.schema().as_ref())), &batches)?)
}

pub(crate) async fn read_indices(reader: &FileReader, indices: &[u32], cols: &[&str]) -> Result<RecordBatch> {
    if !indices.windows(2).all(|w| w[0] < w[1]) {
        let mut uniq = indices.to_vec();
        uniq.sort_unstable();
        uniq.dedup();
        let batch = Box::pin(read_indices(reader, &uniq, cols)).await?;
        let map: Vec<u32> = indices.iter().map(|i| uniq.binary_search(i).unwrap() as u32).collect();
        return Ok(lance::deps::datafusion::arrow::compute::take_record_batch(
            &batch,
            &arrow_array::UInt32Array::from(map),
        )?);
    }
    let params = ReadBatchParams::Indices(arrow_array::UInt32Array::from(indices.to_vec()));
    if cols.is_empty() {
        return read(reader, params).await;
    }
    let p = lance_file::versions::reader_projection_from_column_names(VERSION, reader.schema(), cols)
        .ctx("projection")?;
    let schema = Arc::new(Schema::from(p.schema.as_ref()));
    let batches: Vec<RecordBatch> = reader
        .read_stream_projected(params, 64 * 1024, 4, p, FilterExpression::no_filter())
        .await
        .ctx("read")?
        .try_collect()
        .await
        .ctx("read")?;
    Ok(concat_batches(&schema, &batches)?)
}

pub(crate) async fn read_columns(reader: &FileReader, names: &[&str]) -> Result<RecordBatch> {
    let p = lance_file::versions::reader_projection_from_column_names(VERSION, reader.schema(), names)
        .ctx("projection")?;
    let schema = Arc::new(Schema::from(p.schema.as_ref()));
    let (all, f) = (ReadBatchParams::RangeFull, FilterExpression::no_filter());
    let batches: Vec<RecordBatch> = reader
        .read_stream_projected(all, 64 * 1024, 4, p, f)
        .await
        .ctx("read")?
        .try_collect()
        .await
        .ctx("read")?;
    Ok(concat_batches(&schema, &batches)?)
}

type FtVal = (u64, u64, Arc<crate::index::LsmFooter>, Option<bytes::Bytes>);
type FtCache = std::collections::HashMap<String, std::collections::HashMap<String, FtVal>>;
static FT_CACHE: std::sync::OnceLock<std::sync::Mutex<FtCache>> = std::sync::OnceLock::new();

fn ft_decode_cached(
    ft: &crate::index::LsmFooter,
    whole: &bytes::Bytes,
    keys: &[fg_model::ids::Key],
) -> Result<std::collections::BTreeMap<fg_model::ids::Key, fg_model::edge::IndexValue>> {
    let mut by_blk: std::collections::BTreeMap<usize, Vec<fg_model::ids::Key>> = Default::default();
    for &k in keys.iter().filter(|&&k| !ft.block_fences.is_empty() && ft.may_contain(k)) {
        let bi = ft.block_fences.partition_point(|(fk, _, _)| *fk <= k).saturating_sub(1);
        by_blk.entry(bi).or_default().push(k);
    }
    let mut found = std::collections::BTreeMap::new();
    for (bi, bkeys) in by_blk {
        let (_, off, len) = ft.block_fences[bi];
        let es = crate::index::decode_lsm_block(&whole.slice(off as usize..(off + len) as usize))?;
        for k in bkeys {
            if let Ok(i) = es.binary_search_by_key(&k, |(ek, _)| *ek) {
                found.insert(k, es[i].1.clone());
            }
        }
    }
    Ok(found)
}

pub async fn probe_lsm_slice(
    store: &Store,
    path: &Path,
    slice: std::ops::Range<u64>,
    keys: &[fg_model::ids::Key],
) -> Result<std::collections::BTreeMap<fg_model::ids::Key, fg_model::edge::IndexValue>> {
    use crate::index::{LSM_MAGIC, decode_lsm_block, parse_lsm_footer};
    if keys.is_empty() || slice.end.saturating_sub(slice.start) < 16 {
        return Ok(Default::default());
    }
    let (url, pstr) = (store.url().as_str(), path.as_ref());
    let hit = FT_CACHE
        .get_or_init(Default::default)
        .lock()
        .unwrap()
        .get(url)
        .and_then(|m| m.get(pstr))
        .filter(|(s, e, _, _)| *s == slice.start && *e == slice.end)
        .map(|(_, _, ft, w)| (ft.clone(), w.clone()));
    let (ft, whole) = match hit {
        Some(hit) => hit,
        None => {
            let t0 = slice.end.saturating_sub(262144).max(slice.start);
            let tail = store.get(path, t0..slice.end).await?;
            if tail.len() < 8 || &tail[tail.len() - 4..] != LSM_MAGIC {
                return Err(fg_model::Error::Corrupt("invalid FGLM magic".into()));
            }
            let flen = u32::from_le_bytes(tail[tail.len() - 8..tail.len() - 4].try_into().unwrap()) as u64;
            let fstart =
                slice.end.checked_sub(8 + flen).ok_or_else(|| fg_model::Error::Corrupt("bad FGLM".into()))?;
            let fb = if fstart >= t0 {
                tail.slice((fstart - t0) as usize..tail.len() - 8)
            } else {
                store.get(path, fstart..slice.end - 8).await?
            };
            let entry = (Arc::new(parse_lsm_footer(&fb)?), (t0 == slice.start).then_some(tail));
            let mut g = FT_CACHE.get_or_init(Default::default).lock().unwrap();
            let by_p = g.entry(url.to_owned()).or_default();
            if by_p.len() >= 16384 {
                by_p.clear();
            }
            by_p.insert(pstr.to_owned(), (slice.start, slice.end, entry.0.clone(), entry.1.clone()));
            entry
        }
    };
    if let Some(w) = &whole {
        return ft_decode_cached(&ft, w, keys);
    }
    let mut by_blk: std::collections::BTreeMap<usize, Vec<fg_model::ids::Key>> = Default::default();
    for &k in keys.iter().filter(|&&k| !ft.block_fences.is_empty() && ft.may_contain(k)) {
        let bi = ft.block_fences.partition_point(|(fk, _, _)| *fk <= k).saturating_sub(1);
        by_blk.entry(bi).or_default().push(k);
    }
    let mut found = std::collections::BTreeMap::new();
    let futs = by_blk.into_iter().map(|(bi, bkeys)| {
        let (_, off, len) = ft.block_fences[bi];
        let range = slice.start + off as u64..slice.start + (off + len) as u64;
        async move {
            let blk = store.get(path, range).await?;
            let es = decode_lsm_block(&blk)?;
            let mut hits = Vec::new();
            for k in bkeys {
                if let Ok(i) = es.binary_search_by_key(&k, |(ek, _)| *ek) {
                    hits.push((k, es[i].1.clone()));
                }
            }
            Ok::<_, fg_model::Error>(hits)
        }
    });
    use futures::{StreamExt, TryStreamExt};
    let all: Vec<_> = futures::stream::iter(futs).buffer_unordered(16).try_collect().await?;
    for hits in all {
        found.extend(hits);
    }
    Ok(found)
}

/// Returns `Some(Some(k))` if the cached FGLM footer has `entry_count == 1`, `Some(None)` if
/// cached with `entry_count != 1`, or `None` if not yet in `FT_CACHE`.
pub fn cached_footer_single(
    store: &Store,
    path: &Path,
    slice: std::ops::Range<u64>,
) -> Option<Option<fg_model::ids::Key>> {
    let cache = FT_CACHE.get_or_init(Default::default).lock().unwrap();
    let (s, e, ft, _) = cache.get(store.url().as_str())?.get(path.as_ref())?;
    if *s != slice.start || *e != slice.end {
        return None;
    }
    Some((ft.entry_count == 1).then_some(ft.min_key))
}

/// Probes many FGLM slices (newest-first) with a single lock over the footer cache.
pub async fn probe_lsm_slices(
    store: &Store,
    runs: &[(&Path, std::ops::Range<u64>)],
    keys: &[fg_model::ids::Key],
) -> Result<Vec<Option<fg_model::edge::IndexValue>>> {
    Ok(probe_lsm_slices_indexed(store, runs, keys).await?.into_iter().map(|o| o.map(|(_, v)| v)).collect())
}

pub async fn probe_lsm_slices_indexed(
    store: &Store,
    runs: &[(&Path, std::ops::Range<u64>)],
    keys: &[fg_model::ids::Key],
) -> Result<Vec<Option<(usize, fg_model::edge::IndexValue)>>> {
    let mut out: Vec<Option<(usize, fg_model::edge::IndexValue)>> = vec![None; keys.len()];
    if keys.is_empty() || runs.is_empty() {
        return Ok(out);
    }
    let url = store.url().as_str();
    let prepped: Vec<(u64, u64)> = keys.iter().map(|&k| crate::index::bloom_prep(k)).collect();
    let mut remaining = keys.len();
    type HitKeys = Vec<(usize, fg_model::ids::Key)>;
    let mut pending: Vec<(usize, Option<HitKeys>)> = Vec::new();
    {
        let cache = FT_CACHE.get_or_init(Default::default).lock().unwrap();
        let by_path = cache.get(url);
        for (ri, (path, slice)) in runs.iter().enumerate().rev() {
            if remaining == 0 && pending.is_empty() {
                break;
            }
            if slice.end.saturating_sub(slice.start) < 16 {
                continue;
            }
            let pstr: &str = path.as_ref();
            let Some((_, _, ft, whole)) =
                by_path.and_then(|m| m.get(pstr)).filter(|(s, e, _, _)| *s == slice.start && *e == slice.end)
            else {
                pending.push((ri, None));
                continue;
            };
            if ft.block_fences.is_empty() || ft.entry_count == 0 {
                continue;
            }
            let (min_k, max_k, bits) = (ft.min_key, ft.max_key, ft.bloom_bits.as_slice());
            let mut hit_keys: Vec<(usize, fg_model::ids::Key)> = Vec::new();
            for (ki, (&k, &(h1, m))) in keys.iter().zip(&prepped).enumerate() {
                if out[ki].is_none()
                    && k >= min_k
                    && k <= max_k
                    && crate::index::bloom_hit_prepped(bits, h1, m)
                {
                    hit_keys.push((ki, k));
                }
            }
            if hit_keys.is_empty() {
                continue;
            }
            if let Some(w) = whole {
                let need: Vec<_> = hit_keys.iter().map(|&(_, k)| k).collect();
                if let Ok(found) = ft_decode_cached(ft, w, &need) {
                    for (ki, k) in hit_keys {
                        if let Some(v) = found.get(&k) {
                            out[ki] = Some((ri, v.clone()));
                            remaining -= 1;
                        }
                    }
                }
            } else {
                pending.push((ri, Some(hit_keys)));
            }
        }
    }
    if !pending.is_empty() {
        let futs = pending.into_iter().map(|(ri, only)| async move {
            let (path, slice) = &runs[ri];
            match only {
                Some(hks) => {
                    let ks: Vec<_> = hks.iter().map(|&(_, k)| k).collect();
                    let found = probe_lsm_slice(store, path, slice.clone(), &ks).await.ok()?;
                    Some((ri, Some(hks), found))
                }
                None => Some((ri, None, probe_lsm_slice(store, path, slice.clone(), keys).await.ok()?)),
            }
        });
        for (ri, only, hits) in
            futures::stream::iter(futs).buffered(32).collect::<Vec<_>>().await.into_iter().flatten()
        {
            if let Some(hks) = only {
                for (ki, k) in hks {
                    if out[ki].as_ref().is_none_or(|(p, _)| ri > *p)
                        && let Some(v) = hits.get(&k)
                    {
                        out[ki] = Some((ri, v.clone()));
                    }
                }
            } else {
                for (ki, k) in keys.iter().enumerate() {
                    if out[ki].as_ref().is_none_or(|(p, _)| ri > *p)
                        && let Some(v) = hits.get(k)
                    {
                        out[ki] = Some((ri, v.clone()));
                    }
                }
            }
        }
    }
    Ok(out)
}

/// Applies `Writer` virtual-forwarding steps (`[rank] ++ _pos`, `"{source}/{_id}"`, `_parent`, `_source`)
/// lazily to a physical source batch without duplicating its Lance group file.
pub fn apply_virtual_steps(
    mut batch: RecordBatch,
    steps: &[fg_model::part::VirtualStep],
) -> Result<RecordBatch> {
    use arrow_array::{ArrayRef, ListArray, StringArray, cast::AsArray};
    use arrow_schema::{DataType, Field, Schema};
    use fg_model::ids::Pos;
    for step in steps {
        let schema = batch.schema();
        let skip = |n: &str| {
            n == "_rowaddr" || (n.starts_with("__fg_") && n != "__fg_h") || n == "_source" || n == "_parent"
        };
        let (mut fields, mut cols): (Vec<Arc<Field>>, Vec<ArrayRef>) = (vec![], vec![]);
        for (f, c) in schema.fields().iter().zip(batch.columns()).filter(|(f, _)| !skip(f.name())) {
            let c = match f.name().as_str() {
                "_pos" => {
                    let list = c
                        .as_any()
                        .downcast_ref::<ListArray>()
                        .ok_or_else(|| fg_model::Error::Invalid("_pos is not a position list".into()))?;
                    let pos: Vec<Pos> = Pos::from_arrow(list)?
                        .into_iter()
                        .map(|p| Pos([&[step.rank][..], &p.0].concat()))
                        .collect();
                    Arc::new(Pos::to_arrow(&pos)) as ArrayRef
                }
                "_id" => {
                    fields.push(Arc::new(Field::new("_parent", DataType::Utf8, true)));
                    cols.push(c.clone());
                    let ids = c
                        .as_string::<i32>()
                        .iter()
                        .map(|id| id.map(|id| format!("{}/{id}", step.source_name)));
                    Arc::new(StringArray::from_iter(ids)) as ArrayRef
                }
                _ => c.clone(),
            };
            fields.push(f.clone());
            cols.push(c);
        }
        let n = batch.num_rows();
        fields.push(Arc::new(Field::new("_source", DataType::Utf8, true)));
        cols.push(Arc::new(StringArray::from_iter_values(std::iter::repeat_n(&step.source_name, n))));
        let opts = arrow_array::RecordBatchOptions::new().with_row_count(Some(n));
        batch = RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), cols, &opts)?;
    }
    Ok(batch)
}

/// Reads a zero-copy virtual `Writer` fragment (Lance group or `ext_parquet`) and applies its
/// `VirtualStep` transforms lazily. Returns `Ok(None)` if an `ext_parquet` shard has 0 rows.
pub async fn read_virtual_batch(
    store: &Store,
    fid: fg_model::ids::FileId,
    sr: &fg_model::part::SourceRef,
    offsets: Option<&[u32]>,
) -> Result<Option<RecordBatch>> {
    use arrow_array::{ArrayRef, ListArray};
    use fg_model::ids::Pos;
    use futures::{StreamExt, TryStreamExt};
    use lance::deps::datafusion::arrow::compute::{concat_batches, take_record_batch};
    let mapped_offs: Option<Vec<u32>> = match (&sr.keep_offsets, offsets) {
        (Some(keep), Some(req)) => Some(req.iter().filter_map(|&i| keep.get(i as usize).copied()).collect()),
        (Some(keep), None) => Some(keep.clone()),
        (None, Some(req)) => Some(req.to_vec()),
        (None, None) => None,
    };
    if mapped_offs.as_ref().is_some_and(Vec::is_empty) {
        return Ok(None);
    }
    let eff_offs = mapped_offs.as_deref();
    let mut raw = if let Some(ext_json) = sr.ext_parquet_json.as_deref() {
        let meta: crate::ext_parquet::ExtMeta =
            serde_json::from_str(ext_json).map_err(|e| fg_model::Error::Corrupt(e.to_string()))?;
        let sc = crate::ext_parquet::table_schema(&meta)?;
        let proj: Vec<String> = sc.fields().iter().map(|f| f.name().clone()).collect();
        let ext_fid = sr.ext_parquet_fid.unwrap_or(fid);
        let bs: Vec<RecordBatch> = crate::ext_parquet::stream_shard(meta, ext_fid, proj, None)
            .await?
            .map(|r| r.map_err(|e| fg_model::Error::Failed(e.to_string())))
            .try_collect()
            .await?;
        if bs.is_empty() {
            return Ok(None);
        }
        let b = if bs.len() == 1 {
            bs.into_iter().next().unwrap()
        } else {
            concat_batches(&bs[0].schema(), &bs)?
        };
        match eff_offs {
            Some(offs) => {
                take_record_batch(&b, &arrow_array::UInt32Array::from_iter_values(offs.iter().copied()))?
            }
            None => b,
        }
    } else if let Some(offs) = eff_offs {
        crate::store::take_group_rows(store, sr.source_group, offs, &[]).await?
    } else {
        let bs = crate::store::read_group(store, sr.source_group).await?;
        if bs.is_empty() {
            return Ok(None);
        }
        if bs.len() == 1 { bs.into_iter().next().unwrap() } else { concat_batches(&bs[0].schema(), &bs)? }
    };
    if !sr.proj_cols.is_empty() {
        let mut idx: Vec<usize> = sr.proj_cols.iter().filter_map(|c| raw.schema().index_of(c).ok()).collect();
        if let Ok(pi) = raw.schema().index_of("_pos")
            && !idx.contains(&pi)
        {
            idx.push(pi);
        }
        if !idx.is_empty() {
            raw = raw.project(&idx)?;
        }
    }
    if let Some(pfx) = sr.view_pos_prefix
        && let Ok(pi) = raw.schema().index_of("_pos")
    {
        let list = raw
            .column(pi)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| fg_model::Error::Invalid("_pos is not a position list".into()))?;
        let pos: Vec<Pos> =
            Pos::from_arrow(list)?.into_iter().map(|p| Pos([&[pfx][..], &p.0].concat())).collect();
        let mut cols = raw.columns().to_vec();
        cols[pi] = Arc::new(Pos::to_arrow(&pos)) as ArrayRef;
        raw = RecordBatch::try_new(raw.schema(), cols)?;
    }
    Ok(Some(apply_virtual_steps(raw, &sr.steps)?))
}
