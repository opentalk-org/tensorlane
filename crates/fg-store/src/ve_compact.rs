//! Phase 1 Fenced GC execution + Phase 2 Layout Optimization:
//! fenced edge-preserving group compaction (with `del_seq` CAS & stats persistence),
//! sparse pack selection (`>50%` dead bytes), and sparse `.epack` / `.pack` repacking.

use crate::objstore::{Store, store_error};
use crate::ve_commit::VeCatalog;
use crate::ve_index::{LsmRun, write_lsm_run};
use crate::ve_sql::{EdgeSource, VeRunSnapshot};
use crate::ve_store::{
    EpackBuilder, blob_pack_path, compute_group_stats, encode_batch, put_with_tail_json, read_edge,
    read_epack_edge, read_group, read_spilled_deletion, write_edge, write_group, write_supergroup_stats,
};
use arrow_array::{BooleanArray, RecordBatch};
use bytes::Bytes;
use fg_logic::value_edge::{plan_fenced_gc, supergroup_hash};
use fg_model::edge::{
    CommitOp, DelBitmap, GcBudget, IndexValue, RunSnapshotEntry, deletion_path, edge_path, group_path,
};
use fg_model::ids::Key;
use fg_model::{Error, Result};
use futures::TryStreamExt;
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
    store: &Store,
    catalog: &VeCatalog,
    owned: &[(String, i64)],
    live: &BTreeSet<String>,
    now_ms: i64,
    retention_ms: i64,
    active_min_lease_start_ms: Option<i64>,
    dry_run: bool,
) -> Result<GcReport> {
    let b = GcBudget::default();
    execute_fenced_gc_budgeted(
        store,
        catalog,
        owned,
        live,
        now_ms,
        retention_ms,
        active_min_lease_start_ms,
        dry_run,
        b,
    )
    .await
}

/// Executes Phase 1 of 2-Phase Fenced GC with optional `GcBudget`, batched deletes, and tombstone pruning.
#[allow(clippy::too_many_arguments)]
pub async fn execute_fenced_gc_budgeted(
    store: &Store,
    catalog: &VeCatalog,
    owned: &[(String, i64)],
    live: &BTreeSet<String>,
    now_ms: i64,
    retention_ms: i64,
    active_min_lease_start_ms: Option<i64>,
    dry_run: bool,
    budget: GcBudget,
) -> Result<GcReport> {
    let start = Instant::now();
    let timed_out = || budget.max_duration_ms.is_some_and(|ms| start.elapsed().as_millis() as u64 >= ms);
    let tombstones = catalog.tombstones().await?;
    let mut live_with_pins = live.clone();
    live_with_pins.extend(catalog.external_pins().await?);
    let plan =
        plan_fenced_gc(owned, &live_with_pins, &tombstones, now_ms, retention_ms, active_min_lease_start_ms);
    let mut to_delete = plan.to_delete;
    if let Some(cap) = budget.max_containers {
        to_delete.truncate(cap);
    }
    if budget.max_bytes.is_some() || budget.max_duration_ms.is_some() {
        let (mut kept, mut used) = (Vec::new(), 0u64);
        for p in to_delete {
            if timed_out() {
                break;
            }
            if let Some(max_b) = budget.max_bytes {
                let sz = store.head(&Path::from(p.as_str())).await?.unwrap_or(0);
                if used.saturating_add(sz) > max_b {
                    break;
                }
                used += sz;
            }
            kept.push(p);
        }
        to_delete = kept;
    }
    if dry_run {
        return Ok(GcReport { tombstoned: plan.to_tombstone, deleted: to_delete });
    }
    if !plan.to_tombstone.is_empty() && !timed_out() {
        let ops = plan
            .to_tombstone
            .iter()
            .map(|c| CommitOp::Tombstone { container_ref: c.clone(), tombstoned_at_ms: now_ms })
            .collect();
        catalog.commit(store, ops, now_ms).await?;
    }
    if !to_delete.is_empty() && !timed_out() {
        store.delete(to_delete.iter().map(|p| Path::from(p.as_str())).collect()).await?;
        catalog.prune_tombstones(&to_delete).await?;
    } else if timed_out() {
        to_delete.clear();
    }
    Ok(GcReport { tombstoned: plan.to_tombstone, deleted: to_delete })
}

/// Sweeps uncommitted orphan objects under `prefix` not in `known` whose age exceeds `min_age_ms`.
pub async fn sweep_orphans(
    store: &Store,
    prefix: &str,
    known: &BTreeSet<String>,
    max_deletes: usize,
    min_age_ms: i64,
    now_ms: i64,
    max_duration_ms: Option<u64>,
) -> Result<Vec<String>> {
    let start = Instant::now();
    let timed_out = || max_duration_ms.is_some_and(|ms| start.elapsed().as_millis() as u64 >= ms);
    let parse = |m: object_store::ObjectMeta| async move {
        Ok((now_ms.saturating_sub(m.last_modified.timestamp_millis()) > min_age_ms).then_some(m.location))
    };
    let locs: Vec<Path> = store
        .inner
        .list(Some(&Path::from(prefix)))
        .try_filter_map(parse)
        .try_collect()
        .await
        .map_err(store_error)?;
    let mut to_del = Vec::new();
    for l in locs {
        if to_del.len() >= max_deletes || timed_out() {
            break;
        }
        if !known.contains(&l.to_string()) {
            to_del.push(l);
        }
    }
    let deleted: Vec<String> = to_del.iter().map(ToString::to_string).collect();
    if !to_del.is_empty() {
        store.delete(to_del).await?;
    }
    Ok(deleted)
}

/// Deletes `_commits/<s:012>.cbor` objects with `s < seq` after a SQLite snapshot upload.
pub async fn truncate_commits_before(store: &Store, seq: u64) -> Result<usize> {
    let parse = |m: object_store::ObjectMeta| async move {
        let s =
            m.location.filename().and_then(|n| n.strip_suffix(".cbor")).and_then(|s| s.parse::<u64>().ok());
        Ok(s.filter(|&s| s < seq).map(|_| m.location))
    };
    let paths: Vec<Path> = store
        .inner
        .list(Some(&Path::from("_commits")))
        .try_filter_map(parse)
        .try_collect()
        .await
        .map_err(store_error)?;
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
    let keep: Vec<bool> = (0..batch.num_rows())
        .map(|i| match &spilled {
            Some(v) => v.binary_search(&(i as u32)).is_err(),
            None => del.contains_inline(i as u32) == Some(false),
        })
        .collect();
    let pred = BooleanArray::from(keep);
    lance::deps::datafusion::arrow::compute::filter_record_batch(batch, &pred).map_err(Error::from)
}

/// Fenced size-tiered compaction of `seqs` in `source_id`:
/// - Reads live rows of each `G_i` (applying `del_bitmap`), writes `G_clean` + persists base stats.
/// - Folds every sibling dense edge in `live_edges` using the exact same live-row mask + persists edge stats.
/// - Commits via `CommitOp::CompactSource` with `(seq, expected_del_seq)` CAS guard.
pub async fn compact_source_groups(
    store: &Store,
    catalog: &VeCatalog,
    source_id: &str,
    seqs: &[u64],
    live_edges: &[Key],
    now_ms: i64,
) -> Result<Key> {
    let all = catalog.source_groups(source_id).await?;
    let mut selected = Vec::with_capacity(seqs.len());
    for &seq in seqs {
        let sg = all.iter().find(|g| g.seq == seq);
        selected.push(sg.ok_or_else(|| Error::NotFound(format!("source {source_id} seq {seq}")))?.clone());
    }
    if selected.is_empty() {
        return Err(Error::Invalid("compact_source_groups requires at least one group".into()));
    }
    let mut base_batches = Vec::with_capacity(selected.len());
    for sg in &selected {
        for b in read_group(store, sg.group).await? {
            let live = filter_live_rows(store, &b, &sg.del_bitmap).await?;
            if live.num_rows() > 0 {
                base_batches.push(live);
            }
        }
    }
    let first =
        base_batches.first().ok_or_else(|| Error::Invalid("cannot compact into empty group".into()))?;
    let merged_base = lance::deps::datafusion::arrow::compute::concat_batches(&first.schema(), &base_batches)
        .map_err(Error::from)?;
    let (new_group, base_stats) = write_group(store, &merged_base).await?;
    let sg_key = supergroup_hash(&[new_group]);
    write_supergroup_stats(store, sg_key, new_group, &[base_stats]).await?;
    for &edge in live_edges {
        let mut edge_batches = Vec::with_capacity(selected.len());
        for sg in &selected {
            for b in read_edge(store, edge, sg.group).await? {
                let live = filter_live_rows(store, &b, &sg.del_bitmap).await?;
                if live.num_rows() > 0 {
                    edge_batches.push(live);
                }
            }
        }
        if let Some(first) = edge_batches.first() {
            let merged =
                lance::deps::datafusion::arrow::compute::concat_batches(&first.schema(), &edge_batches)
                    .map_err(Error::from)?;
            write_edge(store, edge, new_group, &merged).await?;
            let stats = compute_group_stats(new_group, &merged, 0);
            write_supergroup_stats(store, sg_key, edge, &[stats]).await?;
        }
    }
    let old_seqs = selected.iter().map(|s| (s.seq, s.del_seq)).collect();
    let new_seq = all.last().map_or(1, |g| g.seq + 1);
    let op = CommitOp::CompactSource { source_id: source_id.to_owned(), old_seqs, new_seq, new_group };
    catalog.commit(store, vec![op], now_ms).await?;
    Ok(new_group)
}

/// Selects `.pack` / `.epack` containers with strictly `> 50%` dead bytes (`(pack_ref, total, live)`).
pub fn find_sparse_packs(packs: &[(String, u64, u64)]) -> Vec<String> {
    packs
        .iter()
        .filter(|(_, total, live)| *total > 0 && total.saturating_sub(*live) * 2 > *total)
        .map(|(p, _, _)| p.clone())
        .collect()
}

/// Repacks live `(supergroup, edge, group)` entries from a sparse `.epack` into `new_round_id`
/// and atomically updates `ve_supergroup_epacks`.
pub async fn repack_sparse_epack(
    store: &Store,
    catalog: &VeCatalog,
    old_epack_ref: &str,
    new_round_id: u64,
    live_entries: &[(Key, Key, Key)],
    now_ms: i64,
) -> Result<String> {
    if live_entries.is_empty() {
        return Err(Error::Invalid("repack_sparse_epack requires at least one live entry".into()));
    }
    let mut builder = EpackBuilder::default();
    let mut updated_pairs = BTreeSet::new();
    for &(sg, edge, group) in live_entries {
        let batches = read_epack_edge(store, old_epack_ref, edge, group).await?;
        let batch = match batches.as_slice() {
            [] => continue,
            [one] => one.clone(),
            many => lance::deps::datafusion::arrow::compute::concat_batches(&many[0].schema(), many)
                .map_err(Error::from)?,
        };
        builder.add(edge, group, &encode_batch(&batch)?);
        updated_pairs.insert((sg, edge));
    }
    let new_epack_ref = builder.finish(store, new_round_id).await?;
    let mk = |(supergroup, edge)| CommitOp::SetSupergroupEpack {
        supergroup,
        edge,
        epack_ref: new_epack_ref.clone(),
    };
    catalog.commit(store, updated_pairs.into_iter().map(mk).collect(), now_ms).await?;
    Ok(new_epack_ref)
}

/// Repacks live blobs from a sparse `old_pack_id` into `new_pack_id`, updates `blob_index`,
/// and records `pack_redirect(old -> new)` so cross-project GC preserves the new pack.
pub async fn repack_sparse_blob_pack(
    store: &Store,
    catalog: &VeCatalog,
    old_pack_id: u64,
    new_pack_id: u64,
    live_blobs: &[(Key, Bytes)],
    now_ms: i64,
) -> Result<String> {
    let mut pack_buf = Vec::new();
    let mut tail_index = BTreeMap::new();
    let mut index_entries = Vec::with_capacity(live_blobs.len());
    for (hash, bytes) in live_blobs {
        let off = pack_buf.len() as u32;
        let len = bytes.len() as u32;
        pack_buf.extend_from_slice(bytes);
        tail_index.insert(*hash, (new_pack_id, off, len));
        let mut payload = Vec::with_capacity(16);
        payload.extend_from_slice(&new_pack_id.to_le_bytes());
        payload.extend_from_slice(&off.to_le_bytes());
        payload.extend_from_slice(&len.to_le_bytes());
        index_entries.push((*hash, IndexValue::Inline(payload)));
    }
    let pack_path = blob_pack_path(new_pack_id);
    put_with_tail_json(store, &pack_path, pack_buf, &tail_index).await?;
    let idx_ref = format!("index/blob_index/p{new_pack_id}.lsm");
    write_lsm_run(store, &idx_ref, &LsmRun::build(0, index_entries)).await?;
    let ops = vec![
        CommitOp::SetPackRedirect { old_pack_id, new_pack_id },
        CommitOp::RegisterKeyMapRun { map_id: "blob_index".into(), level: 0, run_ref: idx_ref },
    ];
    catalog.commit(store, ops, now_ms).await?;
    Ok(pack_path)
}

pub(crate) fn extract_snapshot_refs(raw: &[u8], live: &mut BTreeSet<String>) {
    if let Ok(entries) = serde_json::from_slice::<Vec<RunSnapshotEntry>>(raw) {
        for e in entries {
            live.extend(e.supergroups.iter().map(|&g| group_path(g)));
            for &g in &e.supergroups {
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
#[cfg(test)]
#[path = "tests/ve_compact.rs"]
mod tests;
