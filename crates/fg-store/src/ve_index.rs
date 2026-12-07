//! Value-Edge LSM indexes: `index/<canon_fn>/`, `index/_id/<source_id>/`, and `blob_index`.
//! Compact binary + Zstd (`FGLM`) runs with 2-level index footers (<= 64 KiB root fences),
//! L1+ `<= 32 B` inline materialization, byte-size range-split sharding, and tombstone dropping.

use crate::objstore::{Store, store_error};
use crate::ve_commit::VeCatalog;
use crate::ve_store::{decode_batches, zstd_pack, zstd_unpack};
use arrow_array::RecordBatch;
use bytes::Bytes;
use fg_model::edge::{CommitOp, INDEX_INLINE_MAX, IndexValue};
use fg_model::ids::{Domain, Key};
use fg_model::{Error, Result};
use object_store::{ObjectStoreExt, path::Path};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub const LSM_MAGIC: &[u8; 4] = b"FGLM";
pub const ROOT_FENCE_MAX_BYTES: usize = 64 * 1024;
pub const DEFAULT_SHARD_BYTES: usize = 64 * 1024 * 1024;
const BLOCK_FENCE_STRIDE: usize = 64;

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
        fence_hit(self.entry_count, self.min_key, self.max_key, &self.bloom_bits, key)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LsmFooter {
    pub level: u8,
    pub min_key: Key,
    pub max_key: Key,
    pub entry_count: u64,
    pub bloom_bits: Vec<u8>,
    pub block_fences: Vec<(Key, u32)>,
}
impl LsmFooter {
    pub fn may_contain(&self, key: Key) -> bool {
        fence_hit(self.entry_count, self.min_key, self.max_key, &self.bloom_bits, key)
    }
    pub fn matches_root_fence(&self, f: &RootFence) -> bool {
        (self.min_key, self.max_key, self.entry_count) == (f.min_key, f.max_key, f.entry_count)
            && self.bloom_bits == f.bloom_bits
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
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
        let (min_key, max_key) =
            entries.first().zip(entries.last()).map_or((Key::default(), Key::default()), |(a, b)| (a.0, b.0));
        Self { level, min_key, max_key, bloom_bits: bloom_build(&entries), entries }
    }
    pub fn root_fence(&self, run_ref: String) -> RootFence {
        let (min_key, max_key, entry_count) = (self.min_key, self.max_key, self.entries.len() as u64);
        RootFence { run_ref, min_key, max_key, entry_count, bloom_bits: self.bloom_bits.clone() }
    }
    pub fn lookup(&self, key: Key) -> Option<&IndexValue> {
        fence_hit(self.entries.len() as u64, self.min_key, self.max_key, &self.bloom_bits, key)
            .then(|| self.entries.binary_search_by_key(&key, |(k, _)| *k).ok().map(|i| &self.entries[i].1))
            .flatten()
    }
}

fn fence_hit(count: u64, min_key: Key, max_key: Key, bloom: &[u8], key: Key) -> bool {
    count > 0 && key >= min_key && key <= max_key && bloom_check(bloom, key)
}
fn bloom_build(entries: &[(Key, IndexValue)]) -> Vec<u8> {
    if entries.is_empty() {
        return Vec::new();
    }
    let bytes = (entries.len() * 10).div_ceil(8).clamp(8, 32 * 1024);
    let (mut bits, nbits) = (vec![0u8; bytes], (bytes * 8) as u64);
    for (k, _) in entries {
        for h in bloom_hashes(*k, nbits) {
            bits[(h / 8) as usize] |= 1 << (h % 8);
        }
    }
    bits
}
fn bloom_check(bits: &[u8], key: Key) -> bool {
    bits.is_empty()
        || bloom_hashes(key, (bits.len() * 8) as u64)
            .into_iter()
            .all(|h| (bits[(h / 8) as usize] >> (h % 8)) & 1 == 1)
}
fn bloom_hashes(key: Key, nbits: u64) -> [u64; 3] {
    let h1 = u64::from_le_bytes(key.0[0..8].try_into().unwrap());
    let h2 = u64::from_le_bytes(key.0[8..16].try_into().unwrap());
    [h1 % nbits, h2 % nbits, h1.wrapping_add(h2.wrapping_mul(31)) % nbits]
}
fn entry_bytes(v: &IndexValue) -> usize {
    match v {
        IndexValue::Inline(b) => 21 + b.len(),
        IndexValue::EdgeRef { edge_file, .. } => 29 + edge_file.len(),
    }
}
fn put_bytes(buf: &mut Vec<u8>, b: &[u8]) {
    buf.extend_from_slice(&(b.len() as u32).to_le_bytes());
    buf.extend_from_slice(b);
}
fn take<'a>(buf: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (head, tail) = buf.split_at_checked(n).ok_or_else(|| Error::Corrupt("truncated FGLM".into()))?;
    *buf = tail;
    Ok(head)
}
fn take_u32(buf: &mut &[u8]) -> Result<u32> {
    Ok(u32::from_le_bytes(take(buf, 4)?.try_into().unwrap()))
}
fn take_key(buf: &mut &[u8]) -> Result<Key> {
    Ok(Key(take(buf, 16)?.try_into().unwrap()))
}
pub fn encode_lsm_run(run: &LsmRun) -> Result<Vec<u8>> {
    let mut plain = Vec::with_capacity(4 + run.entries.len() * 32);
    plain.extend_from_slice(&(run.entries.len() as u32).to_le_bytes());
    for (k, v) in &run.entries {
        plain.extend_from_slice(&k.0);
        match v {
            IndexValue::Inline(b) => {
                plain.push(0);
                put_bytes(&mut plain, b);
            }
            IndexValue::EdgeRef { edge_file, row, count } => {
                plain.push(1);
                put_bytes(&mut plain, edge_file.as_bytes());
                plain.extend_from_slice(&row.to_le_bytes());
                plain.extend_from_slice(&count.to_le_bytes());
            }
        }
    }
    let body = zstd_pack(&plain)?;
    let mut f = vec![run.level];
    f.extend_from_slice(&run.min_key.0);
    f.extend_from_slice(&run.max_key.0);
    f.extend_from_slice(&(run.entries.len() as u64).to_le_bytes());
    put_bytes(&mut f, &run.bloom_bits);
    f.extend_from_slice(&(run.entries.len().div_ceil(BLOCK_FENCE_STRIDE) as u32).to_le_bytes());
    for idx in (0..run.entries.len()).step_by(BLOCK_FENCE_STRIDE) {
        f.extend_from_slice(&run.entries[idx].0.0);
        f.extend_from_slice(&(idx as u32).to_le_bytes());
    }
    let mut out = Vec::with_capacity(16 + body.len() + f.len());
    out.extend_from_slice(LSM_MAGIC);
    put_bytes(&mut out, &body);
    out.extend_from_slice(&f);
    out.extend_from_slice(&(f.len() as u32).to_le_bytes());
    out.extend_from_slice(LSM_MAGIC);
    Ok(out)
}
pub fn decode_lsm_footer(raw: &[u8]) -> Result<LsmFooter> {
    if raw.len() < 16 || &raw[..4] != LSM_MAGIC || &raw[raw.len() - 4..] != LSM_MAGIC {
        return Err(Error::Corrupt("invalid FGLM magic".into()));
    }
    let flen = u32::from_le_bytes(raw[raw.len() - 8..raw.len() - 4].try_into().unwrap()) as usize;
    let fstart = raw.len().checked_sub(8 + flen).ok_or_else(|| Error::Corrupt("bad FGLM footer".into()))?;
    let mut f = &raw[fstart..raw.len() - 8];
    let (level, min_key, max_key) = (take(&mut f, 1)?[0], take_key(&mut f)?, take_key(&mut f)?);
    let entry_count = u64::from_le_bytes(take(&mut f, 8)?.try_into().unwrap());
    let blen = take_u32(&mut f)? as usize;
    let bloom_bits = take(&mut f, blen)?.to_vec();
    let fcount = take_u32(&mut f)? as usize;
    let block_fences =
        (0..fcount).map(|_| Ok((take_key(&mut f)?, take_u32(&mut f)?))).collect::<Result<_>>()?;
    Ok(LsmFooter { level, min_key, max_key, entry_count, bloom_bits, block_fences })
}
pub fn decode_lsm_run(raw: &[u8]) -> Result<LsmRun> {
    let footer = decode_lsm_footer(raw)?;
    let blen = u32::from_le_bytes(raw[4..8].try_into().unwrap()) as usize;
    let bend = 8usize.checked_add(blen).filter(|&e| e <= raw.len() - 8);
    let bend = bend.ok_or_else(|| Error::Corrupt("bad FGLM body len".into()))?;
    let plain = zstd_unpack(&raw[8..bend])?;
    let mut p = plain.as_slice();
    let count = take_u32(&mut p)? as usize;
    if count as u64 != footer.entry_count {
        return Err(Error::Corrupt("FGLM entry count mismatch".into()));
    }
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let (key, tag, len) = (take_key(&mut p)?, take(&mut p, 1)?[0], take_u32(&mut p)? as usize);
        let bytes = take(&mut p, len)?;
        let val = match tag {
            0 => IndexValue::Inline(bytes.to_vec()),
            1 => {
                let s = std::str::from_utf8(bytes).map_err(|_| Error::Corrupt("utf8".into()))?.to_owned();
                IndexValue::EdgeRef { edge_file: s, row: take_u32(&mut p)?, count: take_u32(&mut p)? }
            }
            _ => return Err(Error::Corrupt(format!("unknown FGLM tag {tag}"))),
        };
        entries.push((key, val));
    }
    let LsmFooter { level, min_key, max_key, bloom_bits, .. } = footer;
    Ok(LsmRun { level, min_key, max_key, bloom_bits, entries })
}

async fn get_optional(store: &Store, path: &str) -> Result<Option<Bytes>> {
    match store.inner.get(&Path::from(path)).await {
        Ok(res) => Ok(Some(res.bytes().await.map_err(store_error)?)),
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(e) => Err(store_error(e)),
    }
}
pub async fn write_lsm_run(store: &Store, run_ref: &str, run: &LsmRun) -> Result<RootFence> {
    store.put(&Path::from(run_ref), Bytes::from(encode_lsm_run(run)?)).await?;
    Ok(run.root_fence(run_ref.to_owned()))
}
pub async fn read_lsm_run(store: &Store, run_ref: &str) -> Result<Option<LsmRun>> {
    get_optional(store, run_ref).await?.map(|b| decode_lsm_run(&b)).transpose()
}

pub async fn probe_lsm_batch(
    store: &Store,
    runs: &[String],
    fences: &BTreeMap<String, RootFence>,
    keys: &[Key],
) -> Result<BTreeMap<Key, IndexValue>> {
    let mut remaining = keys.to_vec();
    remaining.sort_unstable();
    remaining.dedup();
    let mut found = BTreeMap::new();
    for run_ref in runs.iter().rev() {
        if remaining.is_empty() {
            break;
        }
        let fence = fences.get(run_ref);
        if fence.is_some_and(|f| !remaining.iter().any(|&k| f.may_contain(k))) {
            continue;
        }
        let Some(raw) = get_optional(store, run_ref).await? else { continue };
        let footer = decode_lsm_footer(&raw)?;
        if fence.is_some_and(|f| !footer.matches_root_fence(f)) {
            return Err(Error::Corrupt(format!("root fence mismatch for {run_ref}")));
        }
        if !remaining.iter().any(|&k| footer.may_contain(k)) {
            continue;
        }
        let run = decode_lsm_run(&raw)?;
        remaining.retain(|&k| run.lookup(k).map(|v| found.insert(k, v.clone())).is_none());
    }
    Ok(found)
}

pub async fn resolve_edge_ref(store: &Store, edge_ref: &IndexValue) -> Result<Option<RecordBatch>> {
    let IndexValue::EdgeRef { edge_file, row, count } = edge_ref else {
        return Err(Error::Invalid("resolve_edge_ref requires IndexValue::EdgeRef".into()));
    };
    let Some(bytes) = get_optional(store, edge_file).await? else { return Ok(None) };
    let batches = decode_batches(&bytes)?;
    let first = batches.first().ok_or_else(|| Error::Corrupt(format!("empty edge {edge_file}")))?;
    let merged = if batches.len() == 1 {
        first.clone()
    } else {
        lance::deps::datafusion::arrow::compute::concat_batches(&first.schema(), &batches)?
    };
    let (start, len) = (*row as usize, *count as usize);
    if start.saturating_add(len) > merged.num_rows() {
        return Err(Error::Corrupt(format!("EdgeRef {edge_file}[{start}..+{len}] out of bounds")));
    }
    Ok(Some(merged.slice(start, len)))
}

#[allow(clippy::too_many_arguments)]
pub async fn compact_lsm_runs<F: FnMut(&str, u32, u32) -> Option<Vec<u8>>>(
    store: &Store,
    catalog: &VeCatalog,
    map_id: &str,
    target_level: u8,
    shard_max_bytes: usize,
    tombstoned_files: &BTreeSet<String>,
    now_ms: i64,
    mut inline_fn: F,
) -> Result<Vec<RootFence>> {
    let runs = catalog.key_map_runs(map_id).await?;
    if runs.is_empty() {
        return Ok(vec![]);
    }
    let (mut merged, mut old_refs) = (BTreeMap::new(), Vec::with_capacity(runs.len()));
    for (_, run_ref) in &runs {
        old_refs.push(run_ref.clone());
        let Some(run) = read_lsm_run(store, run_ref).await? else { continue };
        for (k, v) in run.entries {
            if let IndexValue::EdgeRef { ref edge_file, row, count } = v {
                if tombstoned_files.contains(edge_file) {
                    continue;
                }
                let val = inline_fn(edge_file, row, count)
                    .filter(|b| b.len() <= INDEX_INLINE_MAX)
                    .map_or(v, IndexValue::Inline);
                merged.insert(k, val);
            } else {
                merged.insert(k, v);
            }
        }
    }
    let (max_b, mut shards, mut cur, mut cur_b) = (shard_max_bytes.max(1), Vec::new(), Vec::new(), 0);
    for (k, v) in merged {
        let sz = entry_bytes(&v);
        if !cur.is_empty() && cur_b + sz > max_b {
            shards.push(std::mem::take(&mut cur));
            cur_b = 0;
        }
        cur.push((k, v));
        cur_b += sz;
    }
    shards.extend((!cur.is_empty()).then_some(cur));
    let (mut fences, mut ops) = (Vec::with_capacity(shards.len()), Vec::with_capacity(shards.len() + 1));
    for (idx, chunk) in shards.into_iter().enumerate() {
        let run_ref = format!("index/{map_id}/l{target_level}_s{idx:06}_{now_ms}.lsm");
        fences.push(write_lsm_run(store, &run_ref, &LsmRun::build(target_level, chunk)).await?);
        ops.push(CommitOp::RegisterKeyMapRun { map_id: map_id.to_owned(), level: target_level, run_ref });
    }
    ops.push(CommitOp::DropKeyMapRuns { map_id: map_id.to_owned(), run_refs: old_refs });
    catalog.commit(store, ops, now_ms).await?;
    Ok(fences)
}

pub fn encode_id_loc(group_seq: u64, row_idx: u32) -> IndexValue {
    IndexValue::Inline([group_seq.to_le_bytes().as_slice(), &row_idx.to_le_bytes()].concat())
}
pub fn decode_id_loc(v: &IndexValue) -> Result<(u64, u32)> {
    let IndexValue::Inline(b) = v else { return Err(Error::Corrupt("invalid _id payload".into())) };
    if b.len() != 12 {
        return Err(Error::Corrupt("invalid _id index payload".into()));
    }
    Ok((u64::from_le_bytes(b[0..8].try_into().unwrap()), u32::from_le_bytes(b[8..12].try_into().unwrap())))
}
pub fn id_key(id: &str) -> Key {
    Key::derive(Domain::Id, &[id.as_bytes()])
}
pub async fn write_id_lsm(
    store: &Store,
    catalog: &VeCatalog,
    source_id: &str,
    group_seq: u64,
    ids: &[&str],
    now_ms: i64,
) -> Result<RootFence> {
    let entries = ids.iter().enumerate().map(|(r, id)| (id_key(id), encode_id_loc(group_seq, r as u32)));
    let (map_id, run_ref) =
        (format!("_id/{source_id}"), format!("index/_id/{source_id}/l0_g{group_seq:08}_{now_ms}.lsm"));
    let fence = write_lsm_run(store, &run_ref, &LsmRun::build(0, entries.collect())).await?;
    catalog.commit(store, vec![CommitOp::RegisterKeyMapRun { map_id, level: 0, run_ref }], now_ms).await?;
    Ok(fence)
}
pub async fn probe_id_lsm(
    s: &Store,
    cat: &VeCatalog,
    source_id: &str,
    fences: &BTreeMap<String, RootFence>,
    ids: &[&str],
) -> Result<BTreeMap<String, (u64, u32)>> {
    let runs: Vec<String> =
        cat.key_map_runs(&format!("_id/{source_id}")).await?.into_iter().map(|(_, r)| r).collect();
    let pairs: Vec<(&str, Key)> = ids.iter().map(|&id| (id, id_key(id))).collect();
    let keys: Vec<Key> = pairs.iter().map(|(_, k)| *k).collect();
    let hits = probe_lsm_batch(s, &runs, fences, &keys).await?;
    let dec = |(id, k): (&str, Key)| hits.get(&k).map(|v| Ok((id.to_owned(), decode_id_loc(v)?)));
    pairs.into_iter().filter_map(dec).collect()
}

#[cfg(test)]
#[path = "tests/ve_index.rs"]
mod tests;
