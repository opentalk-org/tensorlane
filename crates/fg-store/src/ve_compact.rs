//! Phase 2 Layout Optimization: fenced edge-preserving group compaction (with `del_seq` CAS)
//! and sparse blob-pack repacking (with `pack_redirect`).

use crate::objstore::Store;
use crate::ve_commit::VeCatalog;
use crate::ve_index::{LsmRun, write_lsm_run};
use crate::ve_store::{read_edge, read_group, read_spilled_deletion, write_edge, write_group};
use arrow_array::{BooleanArray, RecordBatch};
use bytes::Bytes;
use fg_model::edge::{CommitOp, DelBitmap, IndexValue};
use fg_model::ids::Key;
use fg_model::{Error, Result};
use object_store::path::Path;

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
/// - Reads live rows of each `G_i` (applying `del_bitmap`), writes `G_clean` (preserving `__fg_h`).
/// - Folds every sibling dense edge in `live_edges` using the exact same live-row mask (0 recompute!).
/// - Commits via `CommitOp::CompactSource` with `(seq, expected_del_seq)` CAS guard so any
///   concurrent `fg delete` aborts compaction instead of resurrecting deleted rows.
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
        let sg = all
            .iter()
            .find(|g| g.seq == seq)
            .ok_or_else(|| Error::NotFound(format!("source {source_id} seq {seq}")))?;
        selected.push(sg.clone());
    }
    if selected.is_empty() {
        return Err(Error::Invalid("compact_source_groups requires at least one group".into()));
    }

    // 1. Filter & concatenate live rows of base groups.
    let mut base_batches = Vec::with_capacity(selected.len());
    for sg in &selected {
        let batches = read_group(store, sg.group).await?;
        for b in batches {
            let live = filter_live_rows(store, &b, &sg.del_bitmap).await?;
            if live.num_rows() > 0 {
                base_batches.push(live);
            }
        }
    }
    let schema = base_batches
        .first()
        .ok_or_else(|| Error::Invalid("cannot compact into empty group".into()))?
        .schema();
    let merged_base = lance::deps::datafusion::arrow::compute::concat_batches(&schema, &base_batches)
        .map_err(Error::from)?;
    let (new_group, _) = write_group(store, &merged_base).await?;

    // 2. Fold every sibling dense edge with the exact same deletion mask (0 recomputation!).
    for &edge in live_edges {
        let mut edge_batches = Vec::with_capacity(selected.len());
        for sg in &selected {
            let batches = read_edge(store, edge, sg.group).await?;
            for b in batches {
                let live = filter_live_rows(store, &b, &sg.del_bitmap).await?;
                if live.num_rows() > 0 {
                    edge_batches.push(live);
                }
            }
        }
        if let Some(first) = edge_batches.first() {
            let es = first.schema();
            let merged_edge = lance::deps::datafusion::arrow::compute::concat_batches(&es, &edge_batches)
                .map_err(Error::from)?;
            write_edge(store, edge, new_group, &merged_edge).await?;
        }
    }

    // 3. Atomic CAS commit: fails with Conflict if any del_seq changed concurrently!
    let old_seqs: Vec<(u64, u64)> = selected.iter().map(|s| (s.seq, s.del_seq)).collect();
    let new_seq = all.last().map_or(1, |g| g.seq + 1);
    catalog
        .commit(
            store,
            vec![CommitOp::CompactSource { source_id: source_id.to_owned(), old_seqs, new_seq, new_group }],
            now_ms,
        )
        .await?;
    Ok(new_group)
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
    let mut index_entries = Vec::with_capacity(live_blobs.len());
    for (hash, bytes) in live_blobs {
        let off = pack_buf.len() as u32;
        let len = bytes.len() as u32;
        pack_buf.extend_from_slice(bytes);
        let mut payload = Vec::with_capacity(16);
        payload.extend_from_slice(&new_pack_id.to_le_bytes());
        payload.extend_from_slice(&off.to_le_bytes());
        payload.extend_from_slice(&len.to_le_bytes());
        index_entries.push((*hash, IndexValue::Inline(payload)));
    }
    let pack_path = format!("blobs/p{new_pack_id}.pack");
    store.put(&Path::from(pack_path.as_str()), Bytes::from(pack_buf)).await?;

    let idx_ref = format!("index/blob_index/p{new_pack_id}.lsm");
    let run = LsmRun::build(0, index_entries);
    write_lsm_run(store, &idx_ref, &run).await?;

    catalog
        .commit(
            store,
            vec![
                CommitOp::SetPackRedirect { old_pack_id, new_pack_id },
                CommitOp::RegisterKeyMapRun { map_id: "blob_index".into(), level: 0, run_ref: idx_ref },
            ],
            now_ms,
        )
        .await?;
    Ok(pack_path)
}

#[cfg(test)]
#[path = "tests/ve_compact.rs"]
mod tests;
