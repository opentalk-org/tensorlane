//! Value-Edge commit-log replay cache, `DelBitmap` merging/filtering, `take`, `version_diff`, and streaming `scan_after`.
use crate::scan::{attach_addr, read_fragment_file};
use crate::storage::{FileRef, group_key, one_batch, write_indexed};
use arrow_array::{Array, BooleanArray, ListArray, RecordBatch, UInt64Array, cast::AsArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use df::arrow::compute::{concat_batches, filter_record_batch};
use fg_model::{
    Error, Result,
    edge::{CommitOp, DelBitmap, commit_path},
    ids::{FileId, Key, Pos, RowAddr, TableId},
    record::File,
};
use fg_store::{commit, objstore::Store, store};
use futures::{StreamExt, stream::BoxStream};
use lance::deps::datafusion as df;
use object_store::path::Path;
use std::{
    collections::{BTreeMap, HashMap},
    ops::Range,
    sync::{Arc, Mutex, OnceLock},
};
#[derive(Clone, Debug, Default)]
pub(crate) struct VersionDiff {
    pub(crate) added: Vec<FileId>,
    pub(crate) deleted: Vec<(RowAddr, Pos)>,
    pub(crate) moved: Vec<(FileId, String)>,
}
type GroupMap = BTreeMap<u64, (Key, DelBitmap)>;
#[derive(Default)]
struct CommitCache {
    last_seq: u64,
    ops: BTreeMap<u64, Vec<CommitOp>>,
    tables: HashMap<String, GroupMap>,
}
static COMMIT_CACHE: OnceLock<Mutex<HashMap<String, CommitCache>>> = OnceLock::new();
static SOURCE_NAMES: OnceLock<Mutex<HashMap<(String, TableId), String>>> = OnceLock::new();

pub(crate) fn register_lease_sources(store: &Store, lease: &fg_model::wire::Lease) {
    let sk = format!("{store:?}");
    let mut map = SOURCE_NAMES.get_or_init(Default::default).lock().unwrap();
    for (name, tid, _) in &lease.heads {
        map.insert((sk.clone(), *tid), name.clone());
    }
}

fn merge_del(d: &mut DelBitmap, added: &[u32], spilled: Option<Key>) {
    if let Some(hash) = spilled {
        *d = DelBitmap::Spilled { hash, count: 0 };
        return;
    }
    match d {
        DelBitmap::Empty => *d = DelBitmap::from_offsets(added.to_vec()),
        DelBitmap::Inline(v) => {
            v.extend_from_slice(added);
            v.sort_unstable();
            v.dedup();
        }
        DelBitmap::Spilled { .. } => {}
    }
}

fn apply_commit_op(tables: &mut HashMap<String, GroupMap>, op: &CommitOp) {
    match op {
        CommitOp::AppendSource { source_id, seq, group } => {
            tables.entry(source_id.clone()).or_default().insert(*seq, (*group, DelBitmap::Empty));
        }
        CommitOp::DeleteRows { source_id, seq, added_offsets, spilled_hash, .. } => {
            if let Some((_, d)) = tables.get_mut(source_id).and_then(|m| m.get_mut(seq)) {
                merge_del(d, added_offsets, *spilled_hash);
            }
        }
        CommitOp::CompactSource { source_id, old_seqs, new_seq, new_group } => {
            let m = tables.entry(source_id.clone()).or_default();
            old_seqs.iter().for_each(|(s, _)| drop(m.remove(s)));
            m.insert(*new_seq, (*new_group, DelBitmap::Empty));
        }
        _ => {}
    }
}

async fn fetch_commits_after(store: &Store, after: u64) -> Result<Vec<(u64, Vec<CommitOp>)>> {
    let (mut out, mut seq) = (Vec::new(), after + 1);
    while let Some(bytes) = store.get_opt(&Path::from(commit_path(seq))).await? {
        out.push((seq, commit::decode_commit(&bytes)?.ops));
        seq += 1;
    }
    Ok(out)
}

async fn sync_cache(store: &Store, store_key: &str, min_seq: Option<u64>) -> Result<()> {
    let cache = COMMIT_CACHE.get_or_init(Default::default);
    let have = cache.lock().unwrap().get(store_key).map_or(0, |c| c.last_seq);
    if min_seq.is_some_and(|v| v <= have) {
        return Ok(());
    }
    let fetched = fetch_commits_after(store, have).await?;
    let mut all = cache.lock().unwrap();
    let entry = all.entry(store_key.to_owned()).or_default();
    for (seq, ops) in fetched {
        if seq > entry.last_seq {
            ops.iter().for_each(|op| apply_commit_op(&mut entry.tables, op));
            entry.ops.insert(seq, ops);
            entry.last_seq = seq;
        }
    }
    Ok(())
}

fn source_name(store_key: &str, table: TableId) -> String {
    SOURCE_NAMES
        .get()
        .and_then(|m| m.lock().unwrap().get(&(store_key.to_owned(), table)).cloned())
        .unwrap_or_else(|| format!("t{}", table.0))
}

pub(super) async fn table_groups(
    store: &Store,
    table: TableId,
    v: u64,
) -> Result<Vec<(FileId, Key, DelBitmap)>> {
    if v == 0 {
        return Ok(vec![]);
    }
    let (store_key, src) = (format!("{store:?}"), source_name(&format!("{store:?}"), table));
    let map = if store_key.contains("memory://") {
        let mut tables = HashMap::new();
        for (cseq, ops) in fetch_commits_after(store, 0).await? {
            if cseq <= v {
                ops.iter().for_each(|op| apply_commit_op(&mut tables, op));
            }
        }
        tables.remove(&src).unwrap_or_default()
    } else {
        sync_cache(store, &store_key, Some(v)).await?;
        let all = COMMIT_CACHE.get_or_init(Default::default).lock().unwrap();
        let Some(entry) = all.get(&store_key) else { return Ok(vec![]) };
        if v >= entry.last_seq {
            entry.tables.get(&src).cloned().unwrap_or_default()
        } else {
            let mut tmp = HashMap::new();
            for (_, ops) in entry.ops.range(..=v) {
                ops.iter().for_each(|op| apply_commit_op(&mut tmp, op));
            }
            tmp.remove(&src).unwrap_or_default()
        }
    };
    Ok(map.into_iter().map(|(s, (g, d))| (FileId(s), g, d)).collect())
}

async fn deleted_offsets(store: &Store, d: &DelBitmap) -> Result<Vec<u32>> {
    match d {
        DelBitmap::Empty => Ok(vec![]),
        DelBitmap::Inline(v) => Ok(v.clone()),
        DelBitmap::Spilled { hash, .. } => {
            let mut v = store::read_spilled_deletion(store, *hash).await?;
            v.sort_unstable();
            v.dedup();
            Ok(v)
        }
    }
}

pub(crate) async fn fragment_deletes(store: &Store, table: TableId, v: u64, fid: FileId) -> Result<Vec<u32>> {
    if v == 0 {
        return Ok(vec![]);
    }
    let store_key = format!("{store:?}");
    let src = source_name(&store_key, table);
    let mut del = DelBitmap::Empty;
    let fallback = format!("t{}", table.0);
    let mut apply = |cseq: u64, ops: &[CommitOp]| {
        for op in ops {
            if let CommitOp::DeleteRows { source_id, seq, del_seq, added_offsets, spilled_hash } = op
                && (*source_id == src || src == fallback)
                && *seq == fid.0
                && (if *del_seq > 0 { *del_seq <= v } else { cseq <= v })
            {
                merge_del(&mut del, added_offsets, *spilled_hash);
            }
        }
    };
    if store_key.contains("memory://") {
        for (cseq, ops) in fetch_commits_after(store, 0).await? {
            apply(cseq, &ops);
        }
    } else {
        sync_cache(store, &store_key, None).await?;
        let all = COMMIT_CACHE.get_or_init(Default::default).lock().unwrap();
        if let Some(entry) = all.get(&store_key) {
            entry.ops.iter().for_each(|(&cseq, ops)| apply(cseq, ops));
        }
    }
    deleted_offsets(store, &del).await
}

pub(crate) async fn table_schema(store: &Store, table: TableId, v: u64) -> Result<SchemaRef> {
    if let Some((_, g, _)) = table_groups(store, table, v).await?.first() {
        return store::read_group_schema(store, *g).await;
    }
    Ok(Arc::new(Schema::empty()))
}

pub(crate) async fn lease_types(
    store: &Store,
    lease: &fg_model::wire::Lease,
) -> Result<BTreeMap<String, DataType>> {
    let mut out = BTreeMap::new();
    let add = |m: &mut BTreeMap<String, DataType>, s: &Schema| {
        m.extend(s.fields().iter().map(|f| (f.name().clone(), f.data_type().clone())));
    };
    let active = || {
        lease
            .state
            .files
            .iter()
            .filter(|f| f.table_id == lease.table && f.id == f.fragment && f.retired.is_none())
    };
    if let Some(ext) = active().find_map(fg_store::ext_parquet::parse_ext) {
        add(&mut out, fg_store::ext_parquet::table_schema(&ext)?.as_ref());
    } else {
        let mut seen = std::collections::HashSet::new();
        for s in active()
            .filter_map(|f| f.value_type.as_deref())
            .filter(|vt| seen.insert(*vt))
            .filter_map(|vt| serde_json::from_str::<Schema>(vt).ok())
        {
            add(&mut out, &s);
        }
        if out.is_empty()
            && let Some(&(t, v)) = lease.lance.iter().find(|l| l.0 == lease.table)
        {
            add(&mut out, table_schema(store, t, v).await?.as_ref());
        }
    }
    Ok(out)
}

fn attach_addrs(b: RecordBatch, fid: FileId, rows: &[u32]) -> Result<RecordBatch> {
    if b.schema().index_of("_rowaddr").is_ok() {
        return Ok(b);
    }
    let addrs: Vec<u64> = rows.iter().map(|&r| u64::from(RowAddr::new(fid, r))).collect();
    let (mut fields, mut cols) = (b.schema().fields().to_vec(), b.columns().to_vec());
    fields.push(Arc::new(Field::new("_rowaddr", DataType::UInt64, false)));
    cols.push(Arc::new(UInt64Array::from(addrs)));
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}

fn project_cols(b: &RecordBatch, cols: &[&str]) -> Result<RecordBatch> {
    if cols.is_empty() {
        return Ok(b.clone());
    }
    Ok(b.project(&cols.iter().filter_map(|c| b.schema().index_of(c).ok()).collect::<Vec<_>>())?)
}

pub(crate) async fn take(
    store: &Store,
    table: TableId,
    v: u64,
    addrs: &[RowAddr],
    cols: &[&str],
) -> Result<RecordBatch> {
    if addrs.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::new(Schema::empty())));
    }
    let groups: BTreeMap<FileId, (Key, DelBitmap)> =
        table_groups(store, table, v).await?.into_iter().map(|(f, g, d)| (f, (g, d))).collect();
    let mut by_file: BTreeMap<FileId, Vec<(usize, u32)>> = BTreeMap::new();
    for (pos, a) in addrs.iter().enumerate() {
        by_file.entry(a.file()).or_default().push((pos, u64::from(*a) as u32));
    }
    let lance_cols: Vec<&str> = cols.iter().copied().filter(|&c| c != "_rowaddr").collect();
    let mut taken: Vec<(usize, RecordBatch)> = Vec::new();
    let mut fallback_schema = None;
    for (fid, items) in by_file {
        let (g, del) = groups.get(&fid).cloned().unwrap_or_else(|| (group_key(table, fid), DelBitmap::Empty));
        let dels = deleted_offsets(store, &del).await?;
        let live: Vec<(usize, u32)> =
            items.into_iter().filter(|(_, r)| dels.binary_search(r).is_err()).collect();
        if live.is_empty() {
            if fallback_schema.is_none() {
                fallback_schema = store::read_group_schema(store, g).await.ok();
            }
            continue;
        }
        let rows: Vec<u32> = live.iter().map(|&(_, r)| r).collect();
        let b = store::take_group_rows(store, g, &rows, &lance_cols).await?;
        let b = project_cols(&attach_addrs(b, fid, &rows)?, cols)?;
        for (idx, (pos, _)) in live.into_iter().enumerate() {
            taken.push((pos, b.slice(idx, 1)));
        }
    }
    if taken.is_empty() {
        return Ok(RecordBatch::new_empty(fallback_schema.unwrap_or_else(|| Arc::new(Schema::empty()))));
    }
    taken.sort_by_key(|(pos, _)| *pos);
    let parts: Vec<RecordBatch> = taken.into_iter().map(|(_, b)| b).collect();
    Ok(concat_batches(&parts[0].schema(), &parts)?)
}

pub(crate) async fn version_diff(store: &Store, t: TableId, old: u64, now: u64) -> Result<VersionDiff> {
    let before: BTreeMap<FileId, (Key, DelBitmap)> =
        table_groups(store, t, old).await?.into_iter().map(|(f, g, d)| (f, (g, d))).collect();
    let after = table_groups(store, t, now).await?;
    let (mut added, mut deleted) = (Vec::new(), Vec::new());
    for (fid, g, new_del) in after {
        let old_del = match before.get(&fid) {
            Some((_, d)) => d.clone(),
            None => {
                added.push(fid);
                DelBitmap::Empty
            }
        };
        if new_del == old_del {
            continue;
        }
        let old_offs = deleted_offsets(store, &old_del).await?;
        let newly: Vec<u32> = deleted_offsets(store, &new_del)
            .await?
            .into_iter()
            .filter(|o| old_offs.binary_search(o).is_err())
            .collect();
        if newly.is_empty() {
            continue;
        }
        let b = match store::read_group_projected(store, g, &["_pos"]).await {
            Ok(bs) => one_batch(bs)?,
            Err(_) => one_batch(store::read_group(store, g).await?)?,
        };
        if let Some(list) = b.column_by_name("_pos").and_then(|c| c.as_any().downcast_ref::<ListArray>()) {
            let (vals, offs) = (
                list.values().as_primitive::<arrow_array::types::Int64Type>().values(),
                list.value_offsets(),
            );
            for off in newly.into_iter().filter(|&o| (o as usize) < list.len()) {
                let i = off as usize;
                deleted.push((
                    RowAddr::new(fid, off),
                    Pos(vals[offs[i] as usize..offs[i + 1] as usize].to_vec()),
                ));
            }
        }
    }
    Ok(VersionDiff { added, deleted, moved: vec![] })
}

async fn read_filtered_group(
    store: &Store,
    fid: FileId,
    g: Key,
    del: &DelBitmap,
    after: Option<&Pos>,
    cols: &[String],
) -> Result<Option<RecordBatch>> {
    let mut proj: Vec<&str> = cols.iter().map(String::as_str).filter(|c| *c != crate::cell::ADDR).collect();
    if after.is_some() && !proj.contains(&"_pos") {
        proj.push("_pos");
    }
    let raw = match store::read_group_projected(store, g, &proj).await {
        Ok(bs) => one_batch(bs)?,
        Err(_) => one_batch(store::read_group(store, g).await?)?,
    };
    let mut b = attach_addr(raw, fid)?;
    let dels = deleted_offsets(store, del).await?;
    let mut mask = (!dels.is_empty())
        .then(|| (0..b.num_rows() as u32).map(|i| dels.binary_search(&i).is_err()).collect::<Vec<_>>());
    if let Some(lo) = after
        && let Some(list) = b.column_by_name("_pos").and_then(|c| c.as_any().downcast_ref::<ListArray>())
    {
        let (vals, offs) =
            (list.values().as_primitive::<arrow_array::types::Int64Type>().values(), list.value_offsets());
        let pos_ok =
            (0..list.len()).map(|i| &vals[offs[i] as usize..offs[i + 1] as usize] >= lo.0.as_slice());
        mask = Some(match mask {
            Some(m) => m.into_iter().zip(pos_ok).map(|(a, b)| a && b).collect(),
            None => pos_ok.collect(),
        });
    }
    if let Some(keep) = mask {
        b = filter_record_batch(&b, &BooleanArray::from(keep))?;
    }
    if b.num_rows() == 0 {
        return Ok(None);
    }
    Ok(Some(project_cols(&b, &cols.iter().map(String::as_str).collect::<Vec<_>>())?))
}

pub(crate) async fn scan_after(
    store: &Store,
    table: TableId,
    v: u64,
    after: Option<&Pos>,
    cols: &[&str],
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let groups = table_groups(store, table, v).await?.into_iter();
    let state =
        (groups, store.clone(), after.cloned(), cols.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>());
    let s = futures::stream::unfold(state, |(mut groups, store, after, cols)| async move {
        loop {
            let (fid, g, del) = groups.next()?;
            match read_filtered_group(&store, fid, g, &del, after.as_ref(), &cols).await {
                Ok(None) => continue,
                Ok(Some(b)) => return Some((Ok(b), (groups, store, after, cols))),
                Err(e) => return Some((Err(e), (groups, store, after, cols))),
            }
        }
    });
    Ok(s.fuse().boxed())
}

pub(crate) async fn compact_fragments(
    store: &Store,
    table: TableId,
    files: &[File],
    mut ids: Range<u64>,
    index: &[String],
) -> Result<Vec<FileRef>> {
    let (mut bs, mut offs, mut total) = (Vec::new(), std::collections::BTreeMap::new(), 0u32);
    for f in files.iter().filter(|f| f.id == f.fragment && f.retired.is_none()) {
        let b = read_fragment_file(store, f).await?;
        offs.insert(f.id, total);
        total += b.num_rows() as u32;
        bs.push(b);
    }
    if bs.is_empty() {
        return Ok(vec![]);
    }
    let id = FileId(ids.next().ok_or_else(|| Error::Invalid("compaction needs an output file id".into()))?);
    let mut out = vec![write_indexed(store, table, id, &concat_batches(&bs[0].schema(), &bs)?, index).await?];
    out.extend(crate::lazy_bucket::compact_cells(store, table, files, &offs, id, &mut ids).await?);
    Ok(out)
}

#[cfg(test)]
pub(crate) use crate::batcher::commit_fragment;
