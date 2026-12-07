//! Value-Edge LSM indexes: `index/<canon_fn>/`, `index/_id/<source_id>/`, and `blob_index`.
//! Supports 2-level root fence blocks (<= 64 KiB for coordinator grants), L1+ `<= 32 B` inline
//! materialization, range-split sharding, `NoSuchKey -> cache miss`, and tombstone dropping.

use crate::Ctx;
use crate::objstore::{Store, store_error};
use crate::ve_commit::VeCatalog;
use bytes::Bytes;
use fg_model::edge::{CommitOp, INDEX_INLINE_MAX, IndexValue};
use fg_model::ids::Key;
use fg_model::{Error, Result};
use object_store::{ObjectStoreExt, path::Path};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub const ROOT_FENCE_MAX_BYTES: usize = 64 * 1024;
pub const DEFAULT_SHARD_BYTES: usize = 64 * 1024 * 1024;

/// Compact 2-level root fence block (carried in coordinator grants; bounded `<= 64 KiB`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RootFence {
    pub run_ref: String,
    pub min_key: Key,
    pub max_key: Key,
    pub entry_count: u64,
    pub bloom_bits: Vec<u8>,
}

impl RootFence {
    pub fn may_contain(&self, key: Key) -> bool {
        if self.entry_count == 0 || key < self.min_key || key > self.max_key {
            return false;
        }
        bloom_check(&self.bloom_bits, key)
    }
}

/// On-disk sorted LSM run (L0 edge tail or L1+ compacted shard).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LsmRun {
    pub level: u8,
    pub min_key: Key,
    pub max_key: Key,
    pub bloom_bits: Vec<u8>,
    pub entries: Vec<(Key, IndexValue)>,
}

impl LsmRun {
    pub fn build(level: u8, mut entries: Vec<(Key, IndexValue)>) -> Self {
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        entries.dedup_by(|a, b| a.0 == b.0);
        let (min_key, max_key) = match (entries.first(), entries.last()) {
            (Some(a), Some(b)) => (a.0, b.0),
            _ => (Key::default(), Key::default()),
        };
        let bloom_bits = bloom_build(&entries);
        Self { level, min_key, max_key, bloom_bits, entries }
    }

    pub fn root_fence(&self, run_ref: String) -> RootFence {
        RootFence {
            run_ref,
            min_key: self.min_key,
            max_key: self.max_key,
            entry_count: self.entries.len() as u64,
            bloom_bits: self.bloom_bits.clone(),
        }
    }

    pub fn lookup(&self, key: Key) -> Option<&IndexValue> {
        if self.entries.is_empty() || key < self.min_key || key > self.max_key {
            return None;
        }
        if !bloom_check(&self.bloom_bits, key) {
            return None;
        }
        self.entries.binary_search_by_key(&key, |(k, _)| *k).ok().map(|i| &self.entries[i].1)
    }
}

fn bloom_build(entries: &[(Key, IndexValue)]) -> Vec<u8> {
    if entries.is_empty() {
        return Vec::new();
    }
    // ~10 bits/key, capped at 32 KiB per root fence so grant stays <= 64 KiB.
    let bytes = ((entries.len() * 10).div_ceil(8)).clamp(8, 32 * 1024);
    let mut bits = vec![0u8; bytes];
    let nbits = (bytes * 8) as u64;
    for (k, _) in entries {
        for h in bloom_hashes(*k, nbits) {
            bits[(h / 8) as usize] |= 1 << (h % 8);
        }
    }
    bits
}

fn bloom_check(bits: &[u8], key: Key) -> bool {
    if bits.is_empty() {
        return true;
    }
    let nbits = (bits.len() * 8) as u64;
    bloom_hashes(key, nbits).into_iter().all(|h| (bits[(h / 8) as usize] >> (h % 8)) & 1 == 1)
}

fn bloom_hashes(key: Key, nbits: u64) -> [u64; 3] {
    let h1 = u64::from_le_bytes(key.0[0..8].try_into().unwrap());
    let h2 = u64::from_le_bytes(key.0[8..16].try_into().unwrap());
    [h1 % nbits, h2 % nbits, h1.wrapping_add(h2.wrapping_mul(31)) % nbits]
}

/// Writes an LSM run to object storage and returns its `RootFence`.
pub async fn write_lsm_run(store: &Store, run_ref: &str, run: &LsmRun) -> Result<RootFence> {
    let raw = serde_json::to_vec(run).ctx("encode lsm run")?;
    store.put(&Path::from(run_ref), Bytes::from(raw)).await?;
    Ok(run.root_fence(run_ref.to_owned()))
}

/// Reads an LSM run; returns `Ok(None)` on `NoSuchKey` (GC-safe cache miss!).
pub async fn read_lsm_run(store: &Store, run_ref: &str) -> Result<Option<LsmRun>> {
    match store.inner.get(&Path::from(run_ref)).await {
        Ok(res) => {
            let bytes = res.bytes().await.map_err(store_error)?;
            Ok(Some(serde_json::from_slice(&bytes).ctx("decode lsm run")?))
        }
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(e) => Err(store_error(e)),
    }
}

/// Sorted batch probe across LSM runs (newest first). Uses `RootFence`s to skip non-matching runs
/// in 0 GETs and treats `NoSuchKey` as a cache miss (never fails the job).
pub async fn probe_lsm_batch(
    store: &Store,
    runs: &[String],
    fences: &BTreeMap<String, RootFence>,
    keys: &[Key],
) -> Result<BTreeMap<Key, IndexValue>> {
    let mut remaining: Vec<Key> = keys.to_vec();
    remaining.sort_unstable();
    remaining.dedup();
    let mut found = BTreeMap::new();

    // Probe newest runs first.
    for run_ref in runs.iter().rev() {
        if remaining.is_empty() {
            break;
        }
        if let Some(fence) = fences.get(run_ref)
            && !remaining.iter().any(|&k| fence.may_contain(k))
        {
            continue; // 0 GETs!
        }
        let Some(run) = read_lsm_run(store, run_ref).await? else {
            continue; // NoSuchKey -> cache miss!
        };
        remaining.retain(|&k| {
            if let Some(val) = run.lookup(k) {
                found.insert(k, val.clone());
                false
            } else {
                true
            }
        });
    }
    Ok(found)
}

/// Compacts L0/L1 runs of `map_id`:
/// - Drops tombstoned `edge_file` references.
/// - Optionally materializes `<= 32 B` `IndexValue::Inline` via `inline_fn` during L0 -> L1+.
/// - Splits output into range shards when serialized size exceeds `shard_max_bytes`.
/// - Atomically registers new runs and drops old runs via `VeCatalog::commit`.
#[allow(clippy::too_many_arguments)]
pub async fn compact_lsm_runs<F>(
    store: &Store,
    catalog: &VeCatalog,
    map_id: &str,
    target_level: u8,
    shard_max_entries: usize,
    tombstoned_files: &BTreeSet<String>,
    now_ms: i64,
    mut inline_fn: F,
) -> Result<Vec<RootFence>>
where
    F: FnMut(&str, u32, u32) -> Option<Vec<u8>>,
{
    let runs = catalog.key_map_runs(map_id).await?;
    if runs.is_empty() {
        return Ok(vec![]);
    }
    let mut merged: BTreeMap<Key, IndexValue> = BTreeMap::new();
    let mut old_refs = Vec::with_capacity(runs.len());
    // Iterate oldest -> newest so newer entries overwrite older ones.
    for (_, run_ref) in &runs {
        old_refs.push(run_ref.clone());
        let Some(run) = read_lsm_run(store, run_ref).await? else { continue };
        for (k, v) in run.entries {
            match v {
                IndexValue::EdgeRef { ref edge_file, row, count } => {
                    if tombstoned_files.contains(edge_file) {
                        continue;
                    }
                    let val = match inline_fn(edge_file, row, count) {
                        Some(bytes) if bytes.len() <= INDEX_INLINE_MAX => IndexValue::Inline(bytes),
                        _ => v,
                    };
                    merged.insert(k, val);
                }
                inline => {
                    merged.insert(k, inline);
                }
            }
        }
    }

    let all: Vec<(Key, IndexValue)> = merged.into_iter().collect();
    let chunk_size = shard_max_entries.max(1);
    let mut fences = Vec::new();
    let mut ops = Vec::new();
    for (shard_idx, chunk) in all.chunks(chunk_size).enumerate() {
        let run = LsmRun::build(target_level, chunk.to_vec());
        let run_ref = format!("index/{map_id}/l{target_level}_s{shard_idx:04}_{now_ms}.lsm");
        let fence = write_lsm_run(store, &run_ref, &run).await?;
        fences.push(fence);
        ops.push(CommitOp::RegisterKeyMapRun { map_id: map_id.to_owned(), level: target_level, run_ref });
    }
    ops.push(CommitOp::DropKeyMapRuns { map_id: map_id.to_owned(), run_refs: old_refs });
    catalog.commit(store, ops, now_ms).await?;
    Ok(fences)
}

/// Encodes `(group_seq, row_idx)` for `index/_id/<source_id>/` (12 bytes <= 32B inline!).
pub fn encode_id_loc(group_seq: u64, row_idx: u32) -> IndexValue {
    let mut b = Vec::with_capacity(12);
    b.extend_from_slice(&group_seq.to_le_bytes());
    b.extend_from_slice(&row_idx.to_le_bytes());
    IndexValue::Inline(b)
}

pub fn decode_id_loc(v: &IndexValue) -> Result<(u64, u32)> {
    match v {
        IndexValue::Inline(b) if b.len() == 12 => Ok((
            u64::from_le_bytes(b[0..8].try_into().unwrap()),
            u32::from_le_bytes(b[8..12].try_into().unwrap()),
        )),
        _ => Err(Error::Corrupt("invalid _id index payload".into())),
    }
}

#[cfg(test)]
#[path = "tests/ve_index.rs"]
mod tests;
