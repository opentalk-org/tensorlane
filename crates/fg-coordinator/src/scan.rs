//! Pure Value-Edge group scans, deletions, `fragment_schema`, `by_id`, `take`, `version_diff`,
//! `scan_after`, `addressed`, `rename_field`, `retype`, and `rewrite_all`.

use crate::catalog::Catalog;
pub(crate) use crate::rows::{rename_field, retype};
pub(crate) use crate::stage::rewrite_all;
use crate::tables::group_key;
use arrow_array::{ArrayRef, BooleanArray, ListArray, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use fg_model::Result;
use fg_model::edge::{CommitOp, CommitRecord, DelBitmap, commit_path};
use fg_model::ids::{FileId, Key, Pos, RowAddr, TableId};
use fg_model::record::File;
use fg_store::objstore::Store;
use fg_store::{commit, index, store};
use futures::stream::{BoxStream, StreamExt};
use lance::deps::datafusion::arrow::compute::{concat_batches, filter_record_batch};
use object_store::path::Path;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, OnceLock};

#[derive(Clone, Debug, Default)]
pub(crate) struct VersionDiff {
    pub(crate) added: Vec<FileId>,
    pub(crate) deleted: Vec<(RowAddr, Pos)>,
}

async fn load_commits(store: &Store, max_seq: u64) -> Result<Vec<Arc<CommitRecord>>> {
    type CommitCache = HashMap<(String, u64), Arc<CommitRecord>>;
    static CACHE: OnceLock<Mutex<CommitCache>> = OnceLock::new();
    let root = store.local_packs().map(|p| p.to_string_lossy().into_owned());
    let mut out = Vec::new();
    for seq in 1..=max_seq {
        if let Some(ref r) = root
            && let Some(hit) =
                CACHE.get_or_init(Default::default).lock().unwrap().get(&(r.clone(), seq)).cloned()
        {
            out.push(hit);
            continue;
        }
        let Some(bytes) = store.get_opt(&Path::from(commit_path(seq))).await? else { continue };
        let rec = Arc::new(commit::decode_commit(&bytes)?);
        if let Some(ref r) = root {
            let mut g = CACHE.get_or_init(Default::default).lock().unwrap();
            if g.len() >= 4096 {
                g.clear();
            }
            g.insert((r.clone(), seq), rec.clone());
        }
        out.push(rec);
    }
    Ok(out)
}

pub(crate) async fn table_groups(
    store: &Store,
    catalog: &Catalog,
    table: TableId,
    v: u64,
) -> Result<Vec<(FileId, Key, DelBitmap)>> {
    if v == 0 {
        return Ok(vec![]);
    }
    let src = catalog.source_id(table);
    let last_seq = catalog.ve().last_commit_seq().await?;
    if v >= last_seq && last_seq > 0 {
        let sgs = catalog.ve().source_groups(&src).await?;
        if !sgs.is_empty() {
            return Ok(sgs.into_iter().map(|g| (FileId(g.seq), g.group, g.del_bitmap)).collect());
        }
    }
    let mut map: BTreeMap<u64, (Key, DelBitmap)> = BTreeMap::new();
    for rec in load_commits(store, v).await? {
        for op in &rec.ops {
            match op {
                CommitOp::AppendSource { source_id, seq, group } if *source_id == src => {
                    map.insert(*seq, (*group, DelBitmap::Empty));
                }
                CommitOp::DeleteRows { source_id, seq, added_offsets, spilled_hash, .. }
                    if *source_id == src =>
                {
                    if let Some((_, d)) = map.get_mut(seq) {
                        *d = match spilled_hash {
                            Some(hash) => DelBitmap::Spilled { hash: *hash, count: 0 },
                            None => {
                                let mut cur = match d {
                                    DelBitmap::Inline(v) => v.clone(),
                                    _ => vec![],
                                };
                                cur.extend(added_offsets);
                                DelBitmap::from_offsets(cur)
                            }
                        };
                    }
                }
                CommitOp::CompactSource { source_id, old_seqs, new_seq, new_group } if *source_id == src => {
                    old_seqs.iter().for_each(|(s, _)| drop(map.remove(s)));
                    map.insert(*new_seq, (*new_group, DelBitmap::Empty));
                }
                _ => {}
            }
        }
    }
    Ok(map.into_iter().map(|(s, (g, d))| (FileId(s), g, d)).collect())
}

pub(crate) async fn deleted(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    files: &BTreeSet<FileId>,
) -> Result<impl Fn(RowAddr) -> bool + use<>> {
    let mut gone = BTreeSet::new();
    if !files.is_empty() {
        let groups = catalog.ve().source_groups(&catalog.source_id(t)).await?;
        for g in groups {
            let fid = FileId(g.seq);
            if !files.contains(&fid) {
                continue;
            }
            match g.del_bitmap {
                DelBitmap::Empty => {}
                DelBitmap::Inline(offs) => {
                    gone.extend(offs.into_iter().map(|o| RowAddr::new(fid, o)));
                }
                DelBitmap::Spilled { hash, .. } => {
                    let offs = store::read_spilled_deletion(store, hash).await?;
                    gone.extend(offs.into_iter().map(|o| RowAddr::new(fid, o)));
                }
            }
        }
    }
    Ok(move |a: RowAddr| gone.contains(&a))
}

pub(crate) fn attach_addr(b: RecordBatch, fid: FileId) -> Result<RecordBatch> {
    if b.column_by_name("_rowaddr").is_some() {
        return Ok(b);
    }
    let addrs: Vec<u64> = (0..b.num_rows()).map(|i| u64::from(RowAddr::new(fid, i as u32))).collect();
    let mut fields: Vec<_> = b.schema().fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new("_rowaddr", arrow_schema::DataType::UInt64, false)));
    let mut cols = b.columns().to_vec();
    cols.push(Arc::new(UInt64Array::from(addrs)));
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}

fn project_cols(b: &RecordBatch, cols: &[&str]) -> Result<RecordBatch> {
    if cols.is_empty() {
        return Ok(b.clone());
    }
    let idxs: Vec<usize> = cols.iter().filter_map(|c| b.schema().index_of(c).ok()).collect();
    Ok(b.project(&idxs)?)
}

pub(crate) async fn filter_deleted(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    fid: FileId,
    b: RecordBatch,
) -> Result<RecordBatch> {
    let del = deleted(store, catalog, t, &BTreeSet::from([fid])).await?;
    let keep: Vec<bool> = (0..b.num_rows()).map(|i| !del(RowAddr::new(fid, i as u32))).collect();
    if keep.iter().all(|&k| k) {
        return Ok(b);
    }
    Ok(filter_record_batch(&b, &BooleanArray::from(keep))?)
}

pub(crate) async fn fragment_schema(store: &Store, catalog: &Catalog, t: TableId) -> Result<Option<Schema>> {
    let Some(h) = catalog.head(t).await? else { return Ok(None) };
    catalog.fragment_schema_cached(store, t, h).await
}

pub(crate) async fn id_addrs(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    ids: &[&str],
) -> Result<Vec<RowAddr>> {
    if ids.is_empty() {
        return Ok(vec![]);
    }
    let Some(h) = catalog.head(t).await? else { return Ok(vec![]) };
    let keys: Vec<Key> = ids.iter().map(|id| index::id_key(id)).collect();
    let found = catalog.lookup_ids(store, t, h, &keys).await?;
    let mut fids: BTreeSet<FileId> = found.iter().flatten().map(|r| r.file).collect();
    let mut extra = Vec::new();
    let want: BTreeSet<&str> = ids.iter().copied().collect();
    for f in
        catalog.files(t, h).await?.into_iter().filter(|f| f.id == f.fragment && f.tail_start == f.tail_end)
    {
        if let Ok(b) = crate::tables::read_fragment_file(store, &f).await
            && let Some(col) =
                b.column_by_name("_id").and_then(|c| c.as_any().downcast_ref::<arrow_array::StringArray>())
        {
            for i in 0..b.num_rows() {
                if want.contains(col.value(i)) {
                    fids.insert(f.id);
                    extra.push(RowAddr::new(f.id, i as u32));
                }
            }
        }
    }
    if fids.is_empty() {
        return Ok(vec![]);
    }
    let del = deleted(store, catalog, t, &fids).await?;
    let mut out = Vec::new();
    for addr in found.into_iter().flatten().map(|r| RowAddr::new(r.file, r.row)).chain(extra) {
        if !del(addr) && !out.contains(&addr) {
            out.push(addr);
        }
    }
    Ok(out)
}

pub(crate) async fn by_id(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    ids: &[&str],
) -> Result<Option<RecordBatch>> {
    let addrs = id_addrs(store, catalog, t, ids).await?;
    if addrs.is_empty() {
        return Ok(None);
    }
    let Some(h) = catalog.head(t).await? else { return Ok(None) };
    Ok(Some(take(store, catalog, t, h, &addrs, &[]).await?))
}

pub(crate) async fn take(
    store: &Store,
    catalog: &Catalog,
    table: TableId,
    v: u64,
    addrs: &[RowAddr],
    cols: &[&str],
) -> Result<RecordBatch> {
    if addrs.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::new(Schema::empty())));
    }
    let mut by_file: BTreeMap<FileId, Vec<(usize, u32)>> = BTreeMap::new();
    for (pos, a) in addrs.iter().enumerate() {
        by_file.entry(a.file()).or_default().push((pos, u64::from(*a) as u32));
    }
    let gmap: HashMap<FileId, Key> = catalog
        .files(table, v)
        .await?
        .into_iter()
        .filter(|f| f.id == f.fragment)
        .map(|f| (f.id, crate::tables::file_group_key(&f)))
        .collect();
    let lance_cols: Vec<&str> = cols.iter().copied().filter(|&c| c != "_rowaddr").collect();
    let mut taken: Vec<(usize, RecordBatch)> = Vec::with_capacity(addrs.len());
    for (fid, items) in by_file {
        let rows: Vec<u32> = items.iter().map(|&(_, r)| r).collect();
        let gk = gmap.get(&fid).copied().unwrap_or_else(|| group_key(table, fid));
        let b = store::take_group_rows(store, gk, &rows, &lance_cols).await?;
        let addrs_col: Vec<u64> = rows.iter().map(|&r| u64::from(RowAddr::new(fid, r))).collect();
        let b = if b.schema().index_of("_rowaddr").is_ok() {
            b
        } else {
            let mut fields: Vec<Arc<Field>> = b.schema().fields().iter().cloned().collect();
            let mut cs: Vec<ArrayRef> = b.columns().to_vec();
            fields.push(Arc::new(Field::new("_rowaddr", DataType::UInt64, false)));
            cs.push(Arc::new(UInt64Array::from(addrs_col)));
            RecordBatch::try_new(Arc::new(Schema::new(fields)), cs)?
        };
        let b = project_cols(&b, cols)?;
        for (idx, (pos, _)) in items.into_iter().enumerate() {
            taken.push((pos, b.slice(idx, 1)));
        }
    }
    taken.sort_by_key(|(pos, _)| *pos);
    let parts: Vec<RecordBatch> = taken.into_iter().map(|(_, b)| b).collect();
    Ok(concat_batches(&parts[0].schema(), &parts)?)
}

async fn del_offsets(store: &Store, del: &DelBitmap) -> Result<BTreeSet<u32>> {
    Ok(match del {
        DelBitmap::Empty => BTreeSet::new(),
        DelBitmap::Inline(v) => v.iter().copied().collect(),
        DelBitmap::Spilled { hash, .. } => {
            store::read_spilled_deletion(store, *hash).await?.into_iter().collect()
        }
    })
}

pub(crate) async fn version_diff(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    old: u64,
    now: u64,
) -> Result<VersionDiff> {
    let before: BTreeMap<FileId, DelBitmap> =
        table_groups(store, catalog, t, old).await?.into_iter().map(|(f, _, d)| (f, d)).collect();
    let after = table_groups(store, catalog, t, now).await?;
    let mut added = Vec::new();
    let mut deleted = Vec::new();
    for (fid, g, after_del) in after {
        if !before.contains_key(&fid) {
            added.push(fid);
        }
        let after_offs = del_offsets(store, &after_del).await?;
        let before_offs = match before.get(&fid) {
            Some(d) => del_offsets(store, d).await?,
            None => BTreeSet::new(),
        };
        let newly: Vec<u32> = after_offs.difference(&before_offs).copied().collect();
        if !newly.is_empty() {
            let b = crate::tables::one_batch(store::read_group(store, g).await?)?;
            if let Some(list) = b.column_by_name("_pos").and_then(|c| c.as_any().downcast_ref::<ListArray>())
            {
                for off in newly {
                    if (off as usize) < b.num_rows()
                        && let Some(pos) = Pos::from_arrow(&list.slice(off as usize, 1))?.pop()
                    {
                        deleted.push((RowAddr::new(fid, off), pos));
                    }
                }
            }
        }
    }
    Ok(VersionDiff { added, deleted })
}

pub(crate) async fn scan_after(
    store: &Store,
    catalog: &Catalog,
    table: TableId,
    v: u64,
    after: Option<&Pos>,
    cols: &[&str],
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let frags: Vec<File> = catalog
        .files(table, v)
        .await?
        .into_iter()
        .filter(|f| f.id == f.fragment && f.retired.is_none())
        .collect();
    let fids: BTreeSet<FileId> = frags.iter().map(|f| f.id).collect();
    let del = Arc::new(deleted(store, catalog, table, &fids).await?);
    let cols_owned: Vec<String> = cols.iter().map(|s| (*s).to_owned()).collect();
    let state = (store.clone(), table, frags.into_iter(), del, after.cloned(), cols_owned);
    Ok(futures::stream::unfold(state, |(store, table, mut frags, del, after, cols)| async move {
        loop {
            let f = frags.next()?;
            let res = async {
                let mut b = attach_addr(crate::tables::read_fragment_file(&store, &f).await?, f.id)?;
                let keep: Vec<bool> = (0..b.num_rows()).map(|i| !del(RowAddr::new(f.id, i as u32))).collect();
                if !keep.iter().all(|&k| k) {
                    b = filter_record_batch(&b, &BooleanArray::from(keep))?;
                }
                if let Some(lo) = after.as_ref()
                    && let Some(list) =
                        b.column_by_name("_pos").and_then(|c| c.as_any().downcast_ref::<ListArray>())
                {
                    let keep = BooleanArray::from(
                        Pos::from_arrow(list)?.into_iter().map(|p| p >= *lo).collect::<Vec<_>>(),
                    );
                    b = filter_record_batch(&b, &keep)?;
                }
                let refs: Vec<&str> = cols.iter().map(String::as_str).collect();
                (b.num_rows() > 0).then(|| project_cols(&b, &refs)).transpose()
            }
            .await;
            match res {
                Ok(Some(b)) => return Some((Ok(b), (store, table, frags, del, after, cols))),
                Ok(None) => continue,
                Err(e) => return Some((Err(e), (store, table, frags, del, after, cols))),
            }
        }
    })
    .fuse()
    .boxed())
}

pub(crate) async fn manifest_files(
    _store: &Store,
    read: &[(TableId, u64)],
) -> Vec<(TableId, u64, fg_model::lease::Base64)> {
    read.iter()
        .filter(|(_, v)| *v > 0)
        .map(|&(t, v)| (t, v, fg_model::lease::Base64(format!("{}:{}", t.0, v).into_bytes())))
        .collect()
}

pub(crate) fn prefetch(_store: &Store, _files: &[File]) {}
