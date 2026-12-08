//! Phase 1 Fenced GC + Phase 2 Layout Optimization (compaction, sparse pack repacking) + RFC 8949 CBOR.

use crate::objstore::{Store, store_error};
use crate::ve_commit::{SourceGroup, VeCatalog};
use crate::ve_index::{LsmRun, write_lsm_run};
use crate::ve_sql::{EdgeSource, VeRunSnapshot};
use crate::ve_store::*;
use arrow_array::{BooleanArray, RecordBatch};
use bytes::Bytes;
use fg_logic::value_edge::{plan_fenced_gc, supergroup_hash};
use fg_model::{Error, Result, edge::*, ids::Key};
use futures::TryStreamExt;
use lance::deps::datafusion::arrow::compute::{concat_batches, filter_record_batch};
use object_store::{ObjectStore, path::Path};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GcReport {
    pub tombstoned: Vec<String>,
    pub deleted: Vec<String>,
}
/// Executes Phase 1 of 2-Phase Fenced GC (unbounded).
#[allow(clippy::too_many_arguments)]
pub async fn execute_fenced_gc(
    s: &Store,
    c: &VeCatalog,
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
    c: &VeCatalog,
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
            (used += sz, kept.push(p));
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
    c: &VeCatalog,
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
    c: &VeCatalog,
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
        (builder.add(edge, group, &encode_batch(&batch)?), pairs.insert((sg, edge)));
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
    c: &VeCatalog,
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
    } else if let Ok(snap) = serde_json::from_slice::<VeRunSnapshot>(raw) {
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
    let p = s.local_packs().and_then(|d| d.parent().map(|r| r.join("_catalog/ve_catalog.sqlite")));
    let Some(p) = p.filter(|p| p.is_file()) else { return };
    let Ok(c) = VeCatalog::open(&p.display().to_string()).await else { return };
    let Ok(live) = c.all_live_containers_with_store(s).await else { return };
    let l = lease.or(c.min_active_lease_start_ms(now).await.ok().flatten());
    let _ = execute_fenced_gc_budgeted(s, &c, &[], &live, now, win, l, false, Default::default()).await;
}
/// Minimal RFC 8949 CBOR codec over `serde_json::Value` (no CBOR crate in offline `Cargo.lock`).
pub(crate) fn cbor_encode(v: &serde_json::Value) -> Vec<u8> {
    let mut out = Vec::new();
    (cbor_enc(v, &mut out), out).1
}
fn cbor_head(out: &mut Vec<u8>, major: u8, n: u64) {
    let (ai, k) = match n {
        0..=23 => (n as u8, 8),
        24..=0xff => (24, 7),
        0x100..=0xffff => (25, 6),
        0x1_0000..=0xffff_ffff => (26, 4),
        _ => (27, 0),
    };
    (out.push((major << 5) | ai), out.extend_from_slice(&n.to_be_bytes()[k..]));
}
fn cbor_str(out: &mut Vec<u8>, s: &str) {
    (cbor_head(out, 3, s.len() as u64), out.extend_from_slice(s.as_bytes()));
}
fn cbor_enc(v: &serde_json::Value, out: &mut Vec<u8>) {
    use serde_json::Value::*;
    match v {
        Null => out.push(0xf6),
        Bool(b) => out.push(0xf4 + u8::from(*b)),
        Number(n) => match (n.as_u64(), n.as_i64(), n.as_f64()) {
            (Some(u), _, _) => cbor_head(out, 0, u),
            (_, Some(i), _) => cbor_head(out, 1, (!i) as u64),
            (_, _, Some(f)) => out.extend_from_slice(&[&[0xfb], f.to_be_bytes().as_slice()].concat()),
            _ => {}
        },
        String(s) => cbor_str(out, s),
        Array(a) => (cbor_head(out, 4, a.len() as u64), a.iter().for_each(|x| cbor_enc(x, out))).1,
        Object(m) => {
            cbor_head(out, 5, m.len() as u64);
            m.iter().for_each(|(k, val)| (cbor_str(out, k), cbor_enc(val, out)).1);
        }
    }
}
fn cbor_take<'a>(s: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (a, b) = s.split_at_checked(n).ok_or_else(|| Error::Corrupt("cbor eof".into()))?;
    (*s = b, Ok(a)).1
}
fn cbor_arg(s: &mut &[u8], ai: u8) -> Result<u64> {
    if ai < 24 {
        return Ok(u64::from(ai));
    }
    let w = (ai <= 27).then(|| 1usize << (ai - 24)).ok_or_else(|| Error::Corrupt(format!("cbor ai {ai}")))?;
    let mut a = [0u8; 8];
    a[8 - w..].copy_from_slice(cbor_take(s, w)?);
    Ok(u64::from_be_bytes(a))
}
fn cbor_bytes<'a>(s: &mut &'a [u8], ai: u8) -> Result<&'a [u8]> {
    let n = usize::try_from(cbor_arg(s, ai)?).map_err(|_| Error::Corrupt("cbor len".into()))?;
    cbor_take(s, n)
}
fn cbor_dec(s: &mut &[u8]) -> Result<serde_json::Value> {
    use serde_json::{Map, Number, Value};
    let b = cbor_take(s, 1)?[0];
    let ((major, ai), err) = ((b >> 5, b & 31), |m: &str| Error::Corrupt(m.into()));
    let len = |s: &mut &[u8]| usize::try_from(cbor_arg(s, ai)?).map_err(|_| err("cbor len"));
    let num = |f: f64| Ok(Number::from_f64(f).map_or(Value::Null, Value::Number));
    match major {
        0 => Ok(Value::from(cbor_arg(s, ai)?)),
        1 => cbor_arg(s, ai)?.try_into().map(|n: i64| Value::from(!n)).map_err(|_| err("cbor i64")),
        2 => Ok(Value::Array(cbor_bytes(s, ai)?.iter().map(|&x| Value::from(x)).collect())),
        3 => std::str::from_utf8(cbor_bytes(s, ai)?).map(|t| t.into()).map_err(|_| err("utf8")),
        4 => (0..len(s)?).map(|_| cbor_dec(s)).collect::<Result<Vec<_>>>().map(Value::Array),
        5 => (0..len(s)?)
            .map(|_| match cbor_dec(s)? {
                Value::String(k) => Ok((k, cbor_dec(s)?)),
                _ => Err(err("key")),
            })
            .collect::<Result<Map<_, _>>>()
            .map(Value::Object),
        6 => cbor_arg(s, ai).and_then(|_| cbor_dec(s)),
        7 => match ai {
            20 | 21 => Ok(Value::Bool(ai == 21)),
            22 | 23 => Ok(Value::Null),
            26 => num(f32::from_be_bytes(cbor_take(s, 4)?.try_into().unwrap()) as f64),
            27 => num(f64::from_be_bytes(cbor_take(s, 8)?.try_into().unwrap())),
            _ => Err(Error::Corrupt(format!("cbor simple {ai}"))),
        },
        _ => unreachable!(),
    }
}
pub(crate) fn cbor_decode(mut b: &[u8]) -> Result<serde_json::Value> {
    let v = cbor_dec(&mut b)?;
    b.is_empty().then_some(v).ok_or_else(|| Error::Corrupt("cbor trailing bytes".into()))
}
#[cfg(test)]
#[path = "tests/ve_compact.rs"]
mod tests;
