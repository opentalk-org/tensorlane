//! Value-Edge object storage: groups, dense edges, `.epack` co-packing, 32B `BlobDesc` blobs,
//! supergroup zone-map stats, and 2-phase fenced GC execution.

use crate::Ctx;
use crate::objstore::{Store, store_error};
use crate::ve_commit::VeCatalog;
use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringArray};
use bytes::Bytes;
use fg_logic::value_edge::plan_fenced_gc;
use fg_model::edge::{
    BLOB_PACK_MAX, BlobDesc, CommitOp, EPACK_EDGE_MAX, GroupStats, INLINE_SNAPSHOT_MAX, blob_standalone_path,
    deletion_path, edge_path, epack_path, group_path, run_path, stats_path,
};
use fg_model::ids::{Domain, Key};
use fg_model::{Error, Result};
use futures::TryStreamExt;
use lance::deps::datafusion::arrow::ipc::reader::FileReader;
use lance::deps::datafusion::arrow::ipc::writer::FileWriter;
use object_store::{ObjectStoreExt, path::Path};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Cursor;

/// Encodes an Arrow `RecordBatch` to IPC file bytes (zero-copy friendly, self-describing schema).
pub fn encode_batch(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    {
        let mut w = FileWriter::try_new(&mut buf, batch.schema().as_ref())?;
        w.write(batch)?;
        w.finish()?;
    }
    Ok(buf)
}

/// Decodes an Arrow IPC file back into `RecordBatch`es.
pub fn decode_batches(bytes: &[u8]) -> Result<Vec<RecordBatch>> {
    let reader = FileReader::try_new(Cursor::new(bytes), None)?;
    reader.collect::<std::result::Result<Vec<_>, _>>().map_err(Error::from)
}

/// Computes per-group zone-map statistics for a single column in `batch`.
pub fn compute_group_stats(group: Key, batch: &RecordBatch, col_idx: usize) -> GroupStats {
    let mut s = GroupStats { group, row_count: batch.num_rows() as u64, ..Default::default() };
    let Some(col) = batch.columns().get(col_idx) else { return s };
    s.null_count = col.null_count() as u64;
    if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
        for v in a.iter().flatten() {
            if !v.is_finite() {
                s.non_finite_count += 1;
                continue;
            }
            s.min_f64 = Some(s.min_f64.map_or(v, |m| m.min(v)));
            s.max_f64 = Some(s.max_f64.map_or(v, |m| m.max(v)));
        }
    } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        for v in a.iter().flatten() {
            s.min_i64 = Some(s.min_i64.map_or(v, |m| m.min(v)));
            s.max_i64 = Some(s.max_i64.map_or(v, |m| m.max(v)));
        }
    } else if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
        for v in a.iter().flatten() {
            if s.min_str.as_deref().is_none_or(|m| v < m) {
                s.min_str = Some(v.to_owned());
            }
            if s.max_str.as_deref().is_none_or(|m| v > m) {
                s.max_str = Some(v.to_owned());
            }
        }
    }
    s
}

/// Writes an immutable content-addressed group to `groups/<group_hash>.lance`.
pub async fn write_group(store: &Store, batch: &RecordBatch) -> Result<(Key, GroupStats)> {
    let raw = encode_batch(batch)?;
    let hash = Key::derive(Domain::Group, &[&raw]);
    store.put(&Path::from(group_path(hash)), Bytes::from(raw)).await?;
    let stats = compute_group_stats(hash, batch, 0);
    Ok((hash, stats))
}

/// Reads a group back from `groups/<group_hash>.lance`.
pub async fn read_group(store: &Store, group: Key) -> Result<Vec<RecordBatch>> {
    let bytes = store
        .inner
        .get(&Path::from(group_path(group)))
        .await
        .map_err(store_error)?
        .bytes()
        .await
        .map_err(store_error)?;
    decode_batches(&bytes)
}

/// Writes a dense edge file to `edges/<edge>/<group>.lance` (or returns bytes for `.epack` if `< 256 KiB`).
pub async fn write_edge(
    store: &Store,
    edge: Key,
    group: Key,
    batch: &RecordBatch,
) -> Result<(String, usize)> {
    let raw = encode_batch(batch)?;
    let len = raw.len();
    let p = edge_path(edge, group);
    store.put(&Path::from(p.as_str()), Bytes::from(raw)).await?;
    Ok((p, len))
}

/// Reads an edge back from `edges/<edge>/<group>.lance`.
pub async fn read_edge(store: &Store, edge: Key, group: Key) -> Result<Vec<RecordBatch>> {
    let bytes = store
        .inner
        .get(&Path::from(edge_path(edge, group)))
        .await
        .map_err(store_error)?
        .bytes()
        .await
        .map_err(store_error)?;
    decode_batches(&bytes)
}

/// Write-time `.epack` co-packer for tiny edges (`< 256 KiB`, including `< 4 KiB`): 1 PUT per round.
#[derive(Default)]
pub struct EpackBuilder {
    buf: Vec<u8>,
    entries: BTreeMap<String, (u64, u64)>, // "edge/group" -> (offset, len)
}

impl EpackBuilder {
    pub fn should_pack(len: usize) -> bool {
        len < EPACK_EDGE_MAX
    }

    pub fn add(&mut self, edge: Key, group: Key, payload: &[u8]) {
        let off = self.buf.len() as u64;
        self.buf.extend_from_slice(payload);
        self.entries.insert(format!("{edge}/{group}"), (off, payload.len() as u64));
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Flushes `epacks/<round_id>.epack` with a JSON footer `[payload][footer_json][footer_len:u32]`.
    pub async fn finish(mut self, store: &Store, round_id: u64) -> Result<String> {
        let footer = serde_json::to_vec(&self.entries).ctx("encode epack footer")?;
        let flen = u32::try_from(footer.len()).map_err(|_| Error::Invalid("epack footer > 4 GiB".into()))?;
        self.buf.extend_from_slice(&footer);
        self.buf.extend_from_slice(&flen.to_le_bytes());
        let path = epack_path(round_id);
        store.put(&Path::from(path.as_str()), Bytes::from(self.buf)).await?;
        Ok(path)
    }
}

/// Reads a single co-packed edge out of an `.epack` object.
pub async fn read_epack_edge(store: &Store, epack: &str, edge: Key, group: Key) -> Result<Vec<RecordBatch>> {
    let raw =
        store.inner.get(&Path::from(epack)).await.map_err(store_error)?.bytes().await.map_err(store_error)?;
    if raw.len() < 4 {
        return Err(Error::Corrupt("truncated epack".into()));
    }
    let flen = u32::from_le_bytes(raw[raw.len() - 4..].try_into().unwrap()) as usize;
    let footer_start =
        raw.len().checked_sub(4 + flen).ok_or_else(|| Error::Corrupt("bad epack footer len".into()))?;
    let entries: BTreeMap<String, (u64, u64)> =
        serde_json::from_slice(&raw[footer_start..raw.len() - 4]).ctx("decode epack footer")?;
    let key = format!("{edge}/{group}");
    let &(off, len) = entries.get(&key).ok_or_else(|| Error::NotFound(format!("epack entry {key}")))?;
    let slice = &raw[off as usize..(off + len) as usize];
    decode_batches(slice)
}

/// Writes heavy media: `> 4 MiB` as standalone `blobs/<hash>.blob` (never repacked),
/// `<= 4 MiB` into `blobs/p<pack_id>.pack` returning a 32B `BlobDesc`.
pub async fn write_heavy_blob(store: &Store, pack_id: u64, data: Bytes) -> Result<BlobDesc> {
    let hash = Key::derive(Domain::Cell, &[&data]);
    let len = u32::try_from(data.len()).map_err(|_| Error::Invalid("blob > 4 GiB".into()))?;
    if data.len() > BLOB_PACK_MAX {
        store.put(&Path::from(blob_standalone_path(hash)), data).await?;
        Ok(BlobDesc::standalone(hash, len))
    } else {
        let pack_path = format!("blobs/p{pack_id}.pack");
        store.put(&Path::from(pack_path), data).await?;
        Ok(BlobDesc::packed(hash, pack_id, 0, len))
    }
}

/// Reads heavy media using `BlobDesc` hint directly (1 GET / 1 RTT), falling back to
/// `blob_index` ONLY on `NotFound` (e.g. after sparse pack repacking).
pub async fn read_heavy_blob(
    store: &Store,
    desc: BlobDesc,
    blob_index: &BTreeMap<Key, (u64, u32, u32)>,
) -> Result<Bytes> {
    if desc.is_standalone() {
        return store
            .inner
            .get(&Path::from(blob_standalone_path(desc.blob_hash)))
            .await
            .map_err(store_error)?
            .bytes()
            .await
            .map_err(store_error);
    }
    let hint_path = Path::from(format!("blobs/p{}.pack", desc.hint_pack_id));
    let range = desc.hint_off as u64..(desc.hint_off + desc.hint_len) as u64;
    match store.inner.get_range(&hint_path, range).await {
        Ok(bytes) => Ok(bytes),
        Err(object_store::Error::NotFound { .. }) => {
            let &(pack_id, off, len) = blob_index
                .get(&desc.blob_hash)
                .ok_or_else(|| Error::NotFound(format!("blob {}", desc.blob_hash)))?;
            let p = Path::from(format!("blobs/p{pack_id}.pack"));
            store.inner.get_range(&p, off as u64..(off + len) as u64).await.map_err(store_error)
        }
        Err(e) => Err(store_error(e)),
    }
}

/// Writes aggregated supergroup zone-map stats (`~8 KiB/supergroup` -> 250x fewer S3 GETs).
pub async fn write_supergroup_stats(
    store: &Store,
    supergroup: Key,
    edge: Key,
    stats: &[GroupStats],
) -> Result<String> {
    let p = stats_path(supergroup, edge);
    let raw = serde_json::to_vec(stats).ctx("encode supergroup stats")?;
    store.put(&Path::from(p.as_str()), Bytes::from(raw)).await?;
    Ok(p)
}

pub async fn read_supergroup_stats(store: &Store, supergroup: Key, edge: Key) -> Result<Vec<GroupStats>> {
    let raw = store
        .inner
        .get(&Path::from(stats_path(supergroup, edge)))
        .await
        .map_err(store_error)?
        .bytes()
        .await
        .map_err(store_error)?;
    serde_json::from_slice(&raw).ctx("decode supergroup stats")
}

/// Spills a large deletion bitmap (`> 4 KiB`) to `deletions/<hash>.roaring`.
pub async fn write_spilled_deletion(store: &Store, offsets: &[u32]) -> Result<Key> {
    let raw: Vec<u8> = offsets.iter().flat_map(|v| v.to_le_bytes()).collect();
    let hash = Key::derive(Domain::Mask, &[&raw]);
    store.put(&Path::from(deletion_path(hash)), Bytes::from(raw)).await?;
    Ok(hash)
}

pub async fn read_spilled_deletion(store: &Store, hash: Key) -> Result<Vec<u32>> {
    let raw = store
        .inner
        .get(&Path::from(deletion_path(hash)))
        .await
        .map_err(store_error)?
        .bytes()
        .await
        .map_err(store_error)?;
    Ok(raw.chunks_exact(4).map(|c| u32::from_le_bytes(c.try_into().unwrap())).collect())
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GcReport {
    pub tombstoned: Vec<String>,
    pub deleted: Vec<String>,
}

/// Executes Phase 1 of 2-Phase Fenced GC:
/// - `dry_run = true` returns exact plan without mutating catalog or object store.
/// - `dry_run = false` commits tombstones (Phase 1a) and deletes post-lease tombstones (Phase 1b).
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
    let tombstones = catalog.tombstones().await?;
    let mut live_with_pins = live.clone();
    live_with_pins.extend(catalog.external_pins().await?);
    let plan =
        plan_fenced_gc(owned, &live_with_pins, &tombstones, now_ms, retention_ms, active_min_lease_start_ms);
    if dry_run {
        return Ok(GcReport { tombstoned: plan.to_tombstone, deleted: plan.to_delete });
    }
    if !plan.to_tombstone.is_empty() {
        let ops = plan
            .to_tombstone
            .iter()
            .map(|c| CommitOp::Tombstone { container_ref: c.clone(), tombstoned_at_ms: now_ms })
            .collect();
        catalog.commit(store, ops, now_ms).await?;
    }
    for path in &plan.to_delete {
        let _ = store.inner.delete(&Path::from(path.as_str())).await;
    }
    Ok(GcReport { tombstoned: plan.to_tombstone, deleted: plan.to_delete })
}

/// Splits an Arrow `RecordBatch` into byte-bounded groups (`target_bytes`, capped at `max_rows`).
pub fn split_byte_bounded(batch: &RecordBatch, target_bytes: usize, max_rows: usize) -> Vec<RecordBatch> {
    let n = batch.num_rows();
    if n == 0 {
        return vec![];
    }
    let avg_row = (batch.get_array_memory_size() / n).max(1);
    let rows_per_group = (target_bytes / avg_row).clamp(1, max_rows.max(1));
    (0..n).step_by(rows_per_group).map(|off| batch.slice(off, (n - off).min(rows_per_group))).collect()
}

/// Records a run snapshot: inlines `<= 4 KiB` in `_catalog.sqlite` (0 PUT/RTT), spills `> 4 KiB` to `runs/<id>.parquet`.
pub async fn record_run_snapshot(
    store: &Store,
    catalog: &VeCatalog,
    run_id: &str,
    project: &str,
    payload: Vec<u8>,
    pinned: bool,
    now_ms: i64,
) -> Result<()> {
    let (snapshot_inline, snapshot_path) = if payload.len() <= INLINE_SNAPSHOT_MAX {
        (Some(payload), None)
    } else {
        let p = run_path(run_id);
        store.put(&Path::from(p.as_str()), Bytes::from(payload)).await?;
        (None, Some(p))
    };
    catalog
        .commit(
            store,
            vec![CommitOp::RecordRun {
                run_id: run_id.to_owned(),
                project: project.to_owned(),
                snapshot_inline,
                snapshot_path,
                pinned,
            }],
            now_ms,
        )
        .await?;
    Ok(())
}

/// Loads a historical run snapshot (`FOR VERSION AS OF '<run_id>'`).
pub async fn load_run_snapshot(store: &Store, catalog: &VeCatalog, run_id: &str) -> Result<Option<Vec<u8>>> {
    let Some((inline, path, _)) = catalog.run_snapshot(run_id).await? else { return Ok(None) };
    if inline.is_some() {
        return Ok(inline);
    }
    let Some(p) = path else { return Ok(None) };
    let b = store
        .inner
        .get(&Path::from(p.as_str()))
        .await
        .map_err(store_error)?
        .bytes()
        .await
        .map_err(store_error)?;
    Ok(Some(b.to_vec()))
}

/// Sweeps uncommitted crashed-worker orphan objects under `prefix` not in `known`, bounded by `max_deletes`.
pub async fn sweep_orphans(
    store: &Store,
    prefix: &str,
    known: &BTreeSet<String>,
    max_deletes: usize,
) -> Result<Vec<String>> {
    let metas: Vec<Path> = store
        .inner
        .list(Some(&Path::from(prefix)))
        .try_filter_map(|m| async move { Ok(Some(m.location)) })
        .try_collect()
        .await
        .map_err(store_error)?;
    let mut deleted = Vec::new();
    for loc in metas.into_iter().filter(|l| !known.contains(&l.to_string())).take(max_deletes) {
        let _ = store.inner.delete(&loc).await;
        deleted.push(loc.to_string());
    }
    Ok(deleted)
}

#[cfg(test)]
#[path = "tests/ve_store.rs"]
mod tests;
