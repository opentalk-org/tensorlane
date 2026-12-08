//! Phase 1 Fenced GC + Phase 2 Layout Optimization (compaction, sparse pack repacking) + RFC 8949 CBOR.

use crate::commit::{SourceGroup, StoreCatalog};
use crate::index::{LsmRun, write_lsm_run};
use crate::objstore::{Store, store_error};
use crate::sql::{EdgeSource, RunSnapshot};
use crate::store::*;
use arrow_array::{BooleanArray, RecordBatch};
use bytes::Bytes;
use fg_logic::value_edge::{plan_fenced_gc, supergroup_hash};
use fg_model::{Error, Result, edge::*, ids::Key};
use futures::TryStreamExt;
use lance::deps::datafusion::arrow::compute::{concat_batches, filter_record_batch};
use object_store::{ObjectStore, path::Path};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

pub use crate::lance_write::{decode_commit, put_commit};
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GcReport {
    pub tombstoned: Vec<String>,
    pub deleted: Vec<String>,
}
/// Executes Phase 1 of 2-Phase Fenced GC (unbounded).
#[allow(clippy::too_many_arguments)]
pub async fn execute_fenced_gc(
    s: &Store,
    c: &StoreCatalog,
    owned: &[(String, i64)],
    live: &BTreeSet<String>,
    now: i64,
    ret: i64,
    lease: Option<i64>,
    dry: bool,
) -> Result<GcReport> {
    execute_fenced_gc_budgeted(s, c, owned, live, now, ret, lease, dry, GcBudget::default()).await
}
/// Executes Phase 1 of 2-Phase Fenced GC with optional `GcBudget`, batched deletes, and tombstone pruning.
#[allow(clippy::too_many_arguments)]
pub async fn execute_fenced_gc_budgeted(
    s: &Store,
    c: &StoreCatalog,
    owned: &[(String, i64)],
    live: &BTreeSet<String>,
    now: i64,
    ret: i64,
    lease: Option<i64>,
    dry: bool,
    b: GcBudget,
) -> Result<GcReport> {
    let t0 = Instant::now();
    let timeout = || b.max_duration_ms.is_some_and(|ms| t0.elapsed().as_millis() as u64 >= ms);
    let mut live_pins = live.clone();
    live_pins.extend(c.external_pins().await?);
    let plan = plan_fenced_gc(owned, &live_pins, &c.tombstones().await?, now, ret, lease);
    let mut del = plan.to_delete;
    del.truncate(b.max_containers.unwrap_or(usize::MAX));
    if b.max_bytes.is_some() || b.max_duration_ms.is_some() {
        let (mut kept, mut used) = (Vec::new(), 0u64);
        for p in del {
            let sz = match b.max_bytes {
                Some(_) => s.head(&Path::from(p.as_str())).await?.unwrap_or(0),
                None => 0,
            };
            if timeout() || b.max_bytes.is_some_and(|m| used.saturating_add(sz) > m) {
                break;
            }
            used += sz;
            kept.push(p);
        }
        del = kept;
    }
    if dry {
        return Ok(GcReport { tombstoned: plan.to_tombstone, deleted: del });
    }
    if !plan.to_tombstone.is_empty() && !timeout() {
        let mk = |r: &String| CommitOp::Tombstone { container_ref: r.clone(), tombstoned_at_ms: now };
        c.commit(s, plan.to_tombstone.iter().map(mk).collect(), now).await?;
    }
    if !del.is_empty() && !timeout() {
        s.delete(del.iter().map(|p| Path::from(p.as_str())).collect()).await?;
        c.prune_tombstones(&del).await?;
    } else if timeout() {
        del.clear();
    }
    Ok(GcReport { tombstoned: plan.to_tombstone, deleted: del })
}
/// Sweeps uncommitted orphan objects under `prefix` not in `known` whose age exceeds `min_age_ms`.
pub async fn sweep_orphans(
    s: &Store,
    prefix: &str,
    known: &BTreeSet<String>,
    max_del: usize,
    min_age: i64,
    now: i64,
    max_ms: Option<u64>,
) -> Result<Vec<String>> {
    let t0 = Instant::now();
    let timeout = || max_ms.is_some_and(|ms| t0.elapsed().as_millis() as u64 >= ms);
    let parse = |m: object_store::ObjectMeta| async move {
        Ok((now.saturating_sub(m.last_modified.timestamp_millis()) > min_age).then_some(m.location))
    };
    let st = s.inner.list(Some(&Path::from(prefix))).try_filter_map(parse);
    let locs: Vec<Path> = st.try_collect().await.map_err(store_error)?;
    let f = |l: &Path| !known.contains(&l.to_string());
    let del: Vec<Path> = locs.into_iter().take_while(|_| !timeout()).filter(f).take(max_del).collect();
    let out = del.iter().map(ToString::to_string).collect();
    if !del.is_empty() {
        s.delete(del).await?;
    }
    Ok(out)
}
/// Deletes `_commits/<s:012>.cbor` objects with `s < seq` after a SQLite snapshot upload.
pub async fn truncate_commits_before(store: &Store, seq: u64) -> Result<usize> {
    let parse = |m: object_store::ObjectMeta| async move {
        let s = m.location.filename().and_then(|n| n.strip_suffix(".cbor")).and_then(|s| s.parse().ok());
        Ok(s.filter(|&s: &u64| s < seq).map(|_| m.location))
    };
    let st = store.inner.list(Some(&Path::from("_commits"))).try_filter_map(parse);
    let paths: Vec<Path> = st.try_collect().await.map_err(store_error)?;
    let n = paths.len();
    if n > 0 {
        store.delete(paths).await?;
    }
    Ok(n)
}
async fn filter_live_rows(store: &Store, batch: &RecordBatch, del: &DelBitmap) -> Result<RecordBatch> {
    if del.is_empty() {
        return Ok(batch.clone());
    }
    let spilled = match del {
        DelBitmap::Spilled { hash, .. } => Some(read_spilled_deletion(store, *hash).await?),
        _ => None,
    };
    let keep = (0..batch.num_rows()).map(|i| match &spilled {
        Some(v) => v.binary_search(&(i as u32)).is_err(),
        None => del.contains_inline(i as u32) == Some(false),
    });
    filter_record_batch(batch, &BooleanArray::from(keep.collect::<Vec<_>>())).map_err(Error::from)
}
async fn collect_live(s: &Store, sel: &[SourceGroup], edge: Option<Key>) -> Result<Vec<RecordBatch>> {
    let mut out = Vec::with_capacity(sel.len());
    for sg in sel {
        let bs = match edge {
            Some(e) => read_edge(s, e, sg.group).await?,
            None => read_group(s, sg.group).await?,
        };
        for b in bs {
            let live = filter_live_rows(s, &b, &sg.del_bitmap).await?;
            live.num_rows().gt(&0).then(|| out.push(live));
        }
    }
    Ok(out)
}
/// Fenced size-tiered compaction of `seqs` in `source_id` with `del_seq` CAS & edge folding.
pub async fn compact_source_groups(
    s: &Store,
    c: &StoreCatalog,
    src: &str,
    seqs: &[u64],
    edges: &[Key],
    now: i64,
) -> Result<Key> {
    let all = c.source_groups(src).await?;
    let pick = |&seq| {
        all.iter()
            .find(|g| g.seq == seq)
            .cloned()
            .ok_or_else(|| Error::NotFound(format!("source {src} seq {seq}")))
    };
    let sel: Vec<_> = seqs.iter().map(pick).collect::<Result<_>>()?;
    if sel.is_empty() {
        return Err(Error::Invalid("compact_source_groups requires at least one group".into()));
    }
    let base = collect_live(s, &sel, None).await?;
    let first = base.first().ok_or_else(|| Error::Invalid("cannot compact into empty group".into()))?;
    let (new_group, st) = write_group(s, &concat_batches(&first.schema(), &base)?).await?;
    let sg_key = supergroup_hash(&[new_group]);
    write_supergroup_stats(s, sg_key, new_group, &[st]).await?;
    for &edge in edges {
        let eb = collect_live(s, &sel, Some(edge)).await?;
        if let Some(first) = eb.first() {
            let m = concat_batches(&first.schema(), &eb)?;
            write_edge(s, edge, new_group, &m).await?;
            write_supergroup_stats(s, sg_key, edge, &[compute_group_stats(new_group, &m, 0)]).await?;
        }
    }
    let old_seqs = sel.iter().map(|g| (g.seq, g.del_seq)).collect();
    let new_seq = all.last().map_or(1, |g| g.seq + 1);
    let op = CommitOp::CompactSource { source_id: src.to_owned(), old_seqs, new_seq, new_group };
    c.commit(s, vec![op], now).await?;
    Ok(new_group)
}
/// Selects `.pack` / `.epack` containers with strictly `> 50%` dead bytes (`(pack_ref, total, live)`).
pub fn find_sparse_packs(packs: &[(String, u64, u64)]) -> Vec<String> {
    let dead = |(_, t, l): &&(String, u64, u64)| *t > 0 && t.saturating_sub(*l) * 2 > *t;
    packs.iter().filter(dead).map(|(p, _, _)| p.clone()).collect()
}
/// Repacks live `(supergroup, edge, group)` entries from a sparse `.epack` into `new_round_id`.
pub async fn repack_sparse_epack(
    s: &Store,
    c: &StoreCatalog,
    old: &str,
    round: u64,
    live: &[(Key, Key, Key)],
    now: i64,
) -> Result<String> {
    if live.is_empty() {
        return Err(Error::Invalid("repack_sparse_epack requires at least one live entry".into()));
    }
    let (mut builder, mut pairs) = (EpackBuilder::default(), BTreeSet::new());
    for &(sg, edge, group) in live {
        let batch = match read_epack_edge(s, old, edge, group).await?.as_slice() {
            [] => continue,
            [one] => one.clone(),
            many => concat_batches(&many[0].schema(), many)?,
        };
        builder.add(edge, group, &encode_batch(&batch)?);
        pairs.insert((sg, edge));
    }
    let epack_ref = builder.finish(s, round).await?;
    let mk =
        |(supergroup, edge)| CommitOp::SetSupergroupEpack { supergroup, edge, epack_ref: epack_ref.clone() };
    c.commit(s, pairs.into_iter().map(mk).collect(), now).await?;
    Ok(epack_ref)
}
/// Repacks live blobs from `old_pack_id` into `new_pack_id`, updating `blob_index` & `pack_redirect`.
pub async fn repack_sparse_blob_pack(
    s: &Store,
    c: &StoreCatalog,
    old_pack_id: u64,
    new_pack_id: u64,
    live: &[(Key, Bytes)],
    now: i64,
) -> Result<String> {
    let (mut buf, mut tail, mut entries) = (Vec::new(), BTreeMap::new(), Vec::with_capacity(live.len()));
    for (hash, bytes) in live {
        let (off, len) = (buf.len() as u32, bytes.len() as u32);
        buf.extend_from_slice(bytes);
        tail.insert(*hash, (new_pack_id, off, len));
        let p = [new_pack_id.to_le_bytes().as_slice(), &off.to_le_bytes(), &len.to_le_bytes()].concat();
        entries.push((*hash, IndexValue::Inline(p)));
    }
    let pack_path = blob_pack_path(new_pack_id);
    put_with_tail_json(s, &pack_path, buf, &tail).await?;
    let idx_ref = format!("index/blob_index/p{new_pack_id}.lsm");
    write_lsm_run(s, &idx_ref, &LsmRun::build(0, entries)).await?;
    let ops = vec![
        CommitOp::SetPackRedirect { old_pack_id, new_pack_id },
        CommitOp::RegisterKeyMapRun { map_id: "blob_index".into(), level: 0, run_ref: idx_ref },
    ];
    c.commit(s, ops, now).await?;
    Ok(pack_path)
}
pub(crate) fn extract_snapshot_refs(raw: &[u8], live: &mut BTreeSet<String>) {
    if let Ok(entries) = serde_json::from_slice::<Vec<RunSnapshotEntry>>(raw) {
        for e in entries {
            for &g in &e.supergroups {
                live.insert(group_path(g));
                live.extend(e.edges.iter().map(|&(_, k)| edge_path(k, g)));
            }
            let p = |(n, _): (String, _)| (n.starts_with("epacks/") || n.starts_with("edges/")).then_some(n);
            live.extend(e.edges.into_iter().filter_map(p));
        }
    } else if let Ok(snap) = serde_json::from_slice::<RunSnapshot>(raw) {
        for b in snap.into_values().flatten() {
            live.insert(group_path(b.group));
            if let DelBitmap::Spilled { hash, .. } = b.del_bitmap {
                live.insert(deletion_path(hash));
            }
            live.extend(b.edge_overrides.into_values().map(|s| match s {
                EdgeSource::EdgeFile(e) => edge_path(e, b.group),
                EdgeSource::Epack { epack_ref, .. } => epack_ref,
            }));
        }
    }
}
pub async fn gc_if_present(s: &Store, now: i64, win: i64, lease: Option<i64>) {
    let p = s.local_packs().and_then(|d| d.parent().map(|r| r.join("_catalog/catalog.sqlite")));
    let Some(p) = p.filter(|p| p.is_file()) else { return };
    let Ok(c) = StoreCatalog::open(&p.display().to_string()).await else { return };
    let Ok(live) = c.all_live_containers_with_store(s).await else { return };
    let l = lease.or(c.min_active_lease_start_ms(now).await.ok().flatten());
    let _ = execute_fenced_gc_budgeted(s, &c, &[], &live, now, win, l, false, Default::default()).await;
}
impl StoreCatalog {
    pub async fn keep_map(&self) -> Result<fg_logic::value_edge::KeepMap> {
        use sqlx::Row;
        let mut map = fg_logic::value_edge::KeepMap::default();
        for r in self.all("SELECT new_fn, old_fn FROM fn_keep").await? {
            map.insert(r.get::<String, _>(0).parse()?, r.get::<String, _>(1).parse()?);
        }
        Ok(map)
    }
    pub async fn tombstones(&self) -> Result<BTreeMap<String, i64>> {
        use sqlx::Row;
        let rs = self.all("SELECT container_ref, tombstoned_at FROM tombstones").await?;
        Ok(rs.into_iter().map(|r| (r.get(0), r.get(1))).collect())
    }
    pub async fn is_tombstoned(&self, c: &str) -> Result<bool> {
        Ok(self.one("SELECT 1 FROM tombstones WHERE container_ref=?1", c).await?.is_some())
    }
    pub async fn key_map_runs(&self, map_id: &str) -> Result<Vec<(u8, String)>> {
        use sqlx::Row;
        let q = "SELECT level, run_ref FROM key_map_runs WHERE map_id=?1 ORDER BY level, run_ref";
        Ok(self.all_k(q, map_id).await?.into_iter().map(|r| (r.get::<i64, _>(0) as u8, r.get(1))).collect())
    }
    pub async fn pack_redirects(&self) -> Result<BTreeMap<u64, u64>> {
        use sqlx::Row;
        let rs = self.all("SELECT old_pack_id, new_pack_id FROM pack_redirect").await?;
        Ok(rs.into_iter().map(|r| (r.get::<i64, _>(0) as u64, r.get::<i64, _>(1) as u64)).collect())
    }
    pub async fn external_pins(&self) -> Result<BTreeSet<String>> {
        use sqlx::Row;
        let rs = self.all("SELECT container_ref FROM external_pins").await?;
        Ok(rs.into_iter().map(|r| r.get(0)).collect())
    }
    pub async fn fn_index_mode(&self, f: Key) -> Result<Option<FnIndexMode>> {
        use {FnIndexMode::*, sqlx::Row};
        let r = self.one("SELECT mode FROM fn_index_mode WHERE canon_fn=?1", &f.to_string()).await?;
        Ok(r.map(|r| if r.get::<String, _>(0) == "value" { ValueIndexed } else { GroupOnly }))
    }
    pub async fn run_snapshot(&self, run_id: &str) -> Result<Option<crate::commit::RunSnap>> {
        use sqlx::Row;
        let q = "SELECT snapshot_inline, snapshot_path, pinned FROM runs WHERE run_id=?1";
        Ok(self.one(q, run_id).await?.map(|r| (r.get(0), r.get(1), r.get::<i64, _>(2) != 0)))
    }
}
pub fn local_pre_dedup<'a>(vals: impl IntoIterator<Item = &'a str>) -> BTreeSet<String> {
    vals.into_iter().map(str::to_owned).collect()
}
pub fn merge_distinct(parts: &[BTreeSet<String>]) -> BTreeSet<String> {
    parts.iter().flat_map(|s| s.iter().cloned()).collect()
}
pub fn left_join_affected_groups(left: &[(Key, BTreeSet<Key>)], changed: &BTreeSet<Key>) -> Vec<Key> {
    let mut bloom = fg_logic::value_edge::BloomFilter64::default();
    changed.iter().for_each(|k| bloom.insert_bytes(&k.0));
    let hit = |ks: &BTreeSet<Key>| ks.iter().any(|k| bloom.may_contain_bytes(&k.0) && changed.contains(k));
    left.iter().filter(|(_, ks)| hit(ks)).map(|(g, _)| *g).collect()
}
pub async fn probe_lsm_slice(
    store: &Store,
    path: &Path,
    slice: std::ops::Range<u64>,
    keys: &[Key],
) -> Result<BTreeMap<Key, IndexValue>> {
    use crate::index::{LSM_MAGIC, LsmFooter, decode_lsm_block, parse_lsm_footer};
    use std::sync::{Arc, Mutex, OnceLock};
    if keys.is_empty() || slice.end.saturating_sub(slice.start) < 16 {
        return Ok(BTreeMap::new());
    }
    type FtCache = std::collections::HashMap<(String, String, u64, u64), (Arc<LsmFooter>, Option<Bytes>)>;
    static FT: OnceLock<Mutex<FtCache>> = OnceLock::new();
    let ck = (store.url().as_str().to_owned(), path.to_string(), slice.start, slice.end);
    let (ft, whole) = match { FT.get_or_init(Default::default).lock().unwrap().get(&ck).cloned() } {
        Some(hit) => hit,
        None => {
            let t0 = slice.end.saturating_sub(65536).max(slice.start);
            let tail = store.get(path, t0..slice.end).await?;
            if tail.len() < 8 || &tail[tail.len() - 4..] != LSM_MAGIC {
                return Err(Error::Corrupt("invalid FGLM magic".into()));
            }
            let flen = u32::from_le_bytes(tail[tail.len() - 8..tail.len() - 4].try_into().unwrap()) as u64;
            let fstart = slice.end.checked_sub(8 + flen).ok_or_else(|| Error::Corrupt("bad FGLM".into()))?;
            let fb = if fstart >= t0 {
                tail.slice((fstart - t0) as usize..tail.len() - 8)
            } else {
                store.get(path, fstart..slice.end - 8).await?
            };
            let entry = (Arc::new(parse_lsm_footer(&fb)?), (t0 == slice.start).then_some(tail));
            let mut g = FT.get_or_init(Default::default).lock().unwrap();
            let _ = (g.len() >= 4096).then(|| g.clear());
            g.insert(ck, entry.clone());
            entry
        }
    };
    let mut by_blk: BTreeMap<usize, Vec<Key>> = BTreeMap::new();
    for &k in keys.iter().filter(|&&k| !ft.block_fences.is_empty() && ft.may_contain(k)) {
        let bi = ft.block_fences.partition_point(|(fk, _, _)| *fk <= k).saturating_sub(1);
        by_blk.entry(bi).or_default().push(k);
    }
    let mut found = BTreeMap::new();
    for (bi, bkeys) in by_blk {
        let (_, off, len) = ft.block_fences[bi];
        let blk = match &whole {
            Some(b) => b.slice(off as usize..(off + len) as usize),
            None => store.get(path, slice.start + off as u64..slice.start + (off + len) as u64).await?,
        };
        let es = decode_lsm_block(&blk)?;
        for k in bkeys {
            if let Ok(i) = es.binary_search_by_key(&k, |(ek, _)| *ek) {
                found.insert(k, es[i].1.clone());
            }
        }
    }
    Ok(found)
}
#[cfg(test)]
#[path = "tests/compact.rs"]
mod tests;
