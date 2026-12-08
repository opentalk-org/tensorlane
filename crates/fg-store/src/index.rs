//! Value-Edge LSM indexes (`FGLM`): 2-level range-GET footers, L1+ `<= 32 B` inlining, and byte sharding.
use crate::commit::StoreCatalog;
pub use crate::compact::probe_lsm_slice;
use crate::objstore::{Store, store_error};
use crate::store::{decode_batches, zstd_pack, zstd_unpack};
use arrow_array::{BinaryArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use fg_model::{Error, Result, edge::*, ids::Domain, ids::Key};
use object_store::{ObjectStoreExt, path::Path};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, collections::BTreeSet, ops::Range, sync::Arc};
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
    pub block_fences: Vec<(Key, u32, u32)>,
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
        entries.sort_by_key(|a| a.0);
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
    let bytes = (entries.len() * 12).div_ceil(8).clamp(8, 2 * 1024 * 1024);
    let (mut bits, nbits) = (vec![0u8; bytes], (bytes * 8) as u64);
    for (k, _) in entries {
        for h in bloom_hashes(*k, nbits) {
            bits[(h / 8) as usize] |= 1 << (h % 8);
        }
    }
    bits
}
fn bloom_check(bits: &[u8], key: Key) -> bool {
    let h = bloom_hashes(key, (bits.len() * 8) as u64);
    bits.is_empty() || h.into_iter().all(|h| (bits[(h / 8) as usize] >> (h % 8)) & 1 == 1)
}
fn bloom_hashes(key: Key, nbits: u64) -> [u64; 7] {
    let (h1, h2) = (
        u64::from_le_bytes(key.0[0..8].try_into().unwrap()),
        u64::from_le_bytes(key.0[8..16].try_into().unwrap()) | 1,
    );
    std::array::from_fn(|i| h1.wrapping_add(h2.wrapping_mul(i as u64)) % nbits)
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
fn put_tagged(buf: &mut Vec<u8>, tag: u8, b: &[u8]) {
    buf.push(tag);
    put_bytes(buf, b);
}
fn take<'a>(buf: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (h, t) = buf.split_at_checked(n).ok_or_else(|| Error::Corrupt("truncated FGLM".into()))?;
    *buf = t;
    Ok(h)
}
fn take_u32(buf: &mut &[u8]) -> Result<u32> {
    Ok(u32::from_le_bytes(take(buf, 4)?.try_into().unwrap()))
}
fn take_key(buf: &mut &[u8]) -> Result<Key> {
    Ok(Key(take(buf, 16)?.try_into().unwrap()))
}
pub fn encode_lsm_run(run: &LsmRun) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(64 + run.entries.len() * 24);
    out.extend_from_slice(LSM_MAGIC);
    let mut fences = Vec::with_capacity(run.entries.len().div_ceil(BLOCK_FENCE_STRIDE));
    for chunk in run.entries.chunks(BLOCK_FENCE_STRIDE) {
        let mut plain = Vec::with_capacity(4 + chunk.len() * 32);
        plain.extend_from_slice(&(chunk.len() as u32).to_le_bytes());
        for (k, v) in chunk {
            plain.extend_from_slice(&k.0);
            match v {
                IndexValue::Inline(b) => put_tagged(&mut plain, 0, b),
                IndexValue::EdgeRef { edge_file, row, count } => {
                    put_tagged(&mut plain, 1, edge_file.as_bytes());
                    plain.extend_from_slice(&[row.to_le_bytes(), count.to_le_bytes()].concat());
                }
            }
        }
        let blk = zstd_pack(&plain)?;
        let (off, len) = (out.len() as u32, blk.len() as u32);
        out.extend_from_slice(&blk);
        fences.push((chunk[0].0, off, len));
    }
    let (mut f, n) = (vec![run.level], run.entries.len() as u64);
    f.extend_from_slice(&[run.min_key.0.as_slice(), &run.max_key.0, &n.to_le_bytes()].concat());
    put_bytes(&mut f, &run.bloom_bits);
    f.extend_from_slice(&(fences.len() as u32).to_le_bytes());
    for (fk, off, len) in fences {
        f.extend_from_slice(&[fk.0.as_slice(), &off.to_le_bytes(), &len.to_le_bytes()].concat());
    }
    out.extend_from_slice(&[f.as_slice(), &(f.len() as u32).to_le_bytes(), LSM_MAGIC].concat());
    Ok(out)
}
pub(crate) fn parse_lsm_footer(mut f: &[u8]) -> Result<LsmFooter> {
    let (level, min_key, max_key) = (take(&mut f, 1)?[0], take_key(&mut f)?, take_key(&mut f)?);
    let (entry_count, blen) = (u64::from_le_bytes(take(&mut f, 8)?.try_into().unwrap()), take_u32(&mut f)?);
    let bloom_bits = take(&mut f, blen as usize)?.to_vec();
    let mut block_fences = Vec::with_capacity(take_u32(&mut f)? as usize);
    for _ in 0..block_fences.capacity() {
        block_fences.push((take_key(&mut f)?, take_u32(&mut f)?, take_u32(&mut f)?));
    }
    Ok(LsmFooter { level, min_key, max_key, entry_count, bloom_bits, block_fences })
}
pub fn decode_lsm_footer(raw: &[u8]) -> Result<LsmFooter> {
    if raw.len() < 16 || &raw[..4] != LSM_MAGIC || &raw[raw.len() - 4..] != LSM_MAGIC {
        return Err(Error::Corrupt("invalid FGLM magic".into()));
    }
    let flen = u32::from_le_bytes(raw[raw.len() - 8..raw.len() - 4].try_into().unwrap()) as usize;
    let fstart = raw.len().checked_sub(8 + flen).ok_or_else(|| Error::Corrupt("bad FGLM footer".into()))?;
    parse_lsm_footer(&raw[fstart..raw.len() - 8])
}
pub(crate) fn decode_lsm_block(raw_blk: &[u8]) -> Result<Vec<(Key, IndexValue)>> {
    let plain = zstd_unpack(raw_blk)?;
    let mut p = plain.as_slice();
    let mut entries = Vec::with_capacity(take_u32(&mut p)? as usize);
    for _ in 0..entries.capacity() {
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
    Ok(entries)
}
pub fn decode_lsm_run(raw: &[u8]) -> Result<LsmRun> {
    let footer = decode_lsm_footer(raw)?;
    let mut entries = Vec::with_capacity(footer.entry_count as usize);
    for &(_, off, len) in &footer.block_fences {
        let end = (off as usize).saturating_add(len as usize);
        let blk = raw.get(off as usize..end).filter(|_| end <= raw.len() - 8);
        entries.extend(decode_lsm_block(blk.ok_or_else(|| Error::Corrupt("bad FGLM block".into()))?)?);
    }
    if entries.len() as u64 != footer.entry_count {
        return Err(Error::Corrupt("FGLM entry count mismatch".into()));
    }
    let LsmFooter { level, min_key, max_key, bloom_bits, .. } = footer;
    Ok(LsmRun { level, min_key, max_key, bloom_bits, entries })
}
fn opt_res<T>(r: object_store::Result<T>) -> Result<Option<T>> {
    match r {
        Ok(v) => Ok(Some(v)),
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(e) => Err(store_error(e)),
    }
}
async fn get_optional(store: &Store, path: &str) -> Result<Option<Bytes>> {
    let Some(res) = opt_res(store.inner.get(&Path::from(path)).await)? else { return Ok(None) };
    Ok(Some(res.bytes().await.map_err(store_error)?))
}
async fn get_range_opt(store: &Store, path: &Path, range: Range<u64>) -> Result<Option<Bytes>> {
    opt_res(store.inner.get_range(path, range).await)
}
async fn read_lsm_footer_range(store: &Store, path: &Path) -> Result<Option<LsmFooter>> {
    let Some(size) = store.head(path).await? else { return Ok(None) };
    let tail_start =
        size.checked_sub(16).ok_or_else(|| Error::Corrupt("truncated FGLM".into()))?.saturating_sub(4080);
    let Some(tail) = get_range_opt(store, path, tail_start..size).await? else { return Ok(None) };
    if &tail[tail.len() - 4..] != LSM_MAGIC {
        return Err(Error::Corrupt("invalid FGLM magic".into()));
    }
    let flen = u32::from_le_bytes(tail[tail.len() - 8..tail.len() - 4].try_into().unwrap()) as u64;
    let fstart = size.checked_sub(8 + flen).ok_or_else(|| Error::Corrupt("bad FGLM footer".into()))?;
    if fstart >= tail_start {
        return Ok(Some(parse_lsm_footer(&tail[(fstart - tail_start) as usize..tail.len() - 8])?));
    }
    get_range_opt(store, path, fstart..size - 8).await?.map(|fb| parse_lsm_footer(&fb)).transpose()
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
    let mut rem = keys.to_vec();
    rem.sort_unstable();
    rem.dedup();
    let mut found = BTreeMap::new();
    for run_ref in runs.iter().rev() {
        let fence = fences.get(run_ref);
        if rem.is_empty() || fence.is_some_and(|f| !rem.iter().any(|&k| f.may_contain(k))) {
            continue;
        }
        let path = Path::from(run_ref.as_str());
        let Some(ft) = read_lsm_footer_range(store, &path).await? else { continue };
        if fence.is_some_and(|f| !ft.matches_root_fence(f)) {
            return Err(Error::Corrupt(format!("root fence mismatch for {run_ref}")));
        }
        if ft.block_fences.is_empty() {
            continue;
        }
        let blk = |&k: &Key| ft.block_fences.partition_point(|(fk, _, _)| *fk <= k).saturating_sub(1);
        let blk_ids: BTreeSet<usize> = rem.iter().filter(|&&k| ft.may_contain(k)).map(blk).collect();
        for bi in blk_ids {
            let (_, off, len) = ft.block_fences[bi];
            let rng = off as u64..(off + len) as u64;
            let Some(raw) = get_range_opt(store, &path, rng).await? else { continue };
            let es = decode_lsm_block(&raw)?;
            rem.retain(|&k| {
                es.binary_search_by_key(&k, |(ek, _)| *ek).map(|i| found.insert(k, es[i].1.clone())).is_err()
            });
        }
    }
    Ok(found)
}
pub async fn resolve_edge_ref(store: &Store, edge_ref: &IndexValue) -> Result<Option<RecordBatch>> {
    let IndexValue::EdgeRef { edge_file, row, count } = edge_ref else {
        let IndexValue::Inline(bytes) = edge_ref else { unreachable!() };
        if bytes.starts_with(b"ARROW1") {
            return Ok(decode_batches(bytes)?.into_iter().next());
        }
        let sc = Arc::new(Schema::new(vec![Field::new("value", DataType::Binary, false)]));
        let arr = Arc::new(BinaryArray::from_vec(vec![bytes.as_slice()]));
        return Ok(Some(RecordBatch::try_new(sc, vec![arr])?));
    };
    let Some(bytes) = get_optional(store, edge_file).await? else { return Ok(None) };
    let batches = decode_batches(&bytes)?;
    let merged = match batches.as_slice() {
        [] => return Err(Error::Corrupt(format!("empty edge {edge_file}"))),
        [one] => one.clone(),
        many => lance::deps::datafusion::arrow::compute::concat_batches(&many[0].schema(), many)?,
    };
    let (start, len) = (*row as usize, *count as usize);
    if start.saturating_add(len) > merged.num_rows() {
        return Err(Error::Corrupt(format!("EdgeRef {edge_file}[{start}..+{len}] out of bounds")));
    }
    Ok(Some(merged.slice(start, len)))
}
#[allow(clippy::too_many_arguments)]
pub async fn compact_lsm_runs<F: FnMut(&str, u32, u32) -> Option<Vec<u8>>>(
    s: &Store,
    cat: &StoreCatalog,
    map_id: &str,
    lvl: u8,
    max_b: usize,
    tomb: &BTreeSet<String>,
    now_ms: i64,
    mut f: F,
) -> Result<Vec<RootFence>> {
    let runs = cat.key_map_runs(map_id).await?;
    if runs.is_empty() {
        return Ok(vec![]);
    }
    let (mut merged, old_refs): (BTreeMap<_, _>, Vec<_>) =
        (BTreeMap::new(), runs.iter().map(|(_, r)| r.clone()).collect());
    for (_, run_ref) in &runs {
        let Some(run) = read_lsm_run(s, run_ref).await? else { continue };
        for (k, v) in run.entries {
            let v = match v {
                IndexValue::EdgeRef { ref edge_file, .. } if tomb.contains(edge_file) => continue,
                IndexValue::EdgeRef { ref edge_file, row, count } => {
                    let b = f(edge_file, row, count).filter(|b| b.len() <= INDEX_INLINE_MAX);
                    b.map_or(v, IndexValue::Inline)
                }
                other => other,
            };
            merged.insert(k, v);
        }
    }
    let (max_b, mut shards, mut cur, mut cur_b) = (max_b.max(1), Vec::new(), Vec::new(), 0);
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
        let run_ref = format!("index/{map_id}/l{lvl}_s{idx:06}_{now_ms}.lsm");
        fences.push(write_lsm_run(s, &run_ref, &LsmRun::build(lvl, chunk)).await?);
        ops.push(CommitOp::RegisterKeyMapRun { map_id: map_id.to_owned(), level: lvl, run_ref });
    }
    ops.push(CommitOp::DropKeyMapRuns { map_id: map_id.to_owned(), run_refs: old_refs });
    cat.commit(s, ops, now_ms).await?;
    Ok(fences)
}
pub fn encode_id_loc(group_seq: u64, row_idx: u32) -> IndexValue {
    IndexValue::Inline([group_seq.to_le_bytes().as_slice(), &row_idx.to_le_bytes()].concat())
}
pub fn decode_id_loc(v: &IndexValue) -> Result<(u64, u32)> {
    let IndexValue::Inline(b) = v else { return Err(Error::Corrupt("invalid _id payload".into())) };
    let b: &[u8; 12] = b.as_slice().try_into().map_err(|_| Error::Corrupt("bad _id len".into()))?;
    Ok((u64::from_le_bytes(b[0..8].try_into().unwrap()), u32::from_le_bytes(b[8..12].try_into().unwrap())))
}
pub fn id_key(id: &str) -> Key {
    Key::derive(Domain::Id, &[id.as_bytes()])
}
pub async fn write_id_lsm(
    s: &Store,
    cat: &StoreCatalog,
    src: &str,
    seq: u64,
    ids: &[&str],
    now_ms: i64,
) -> Result<RootFence> {
    let es = ids.iter().enumerate().map(|(r, id)| (id_key(id), encode_id_loc(seq, r as u32))).collect();
    let (map_id, run_ref) = (format!("_id/{src}"), format!("index/_id/{src}/l0_g{seq:08}_{now_ms}.lsm"));
    let fence = write_lsm_run(s, &run_ref, &LsmRun::build(0, es)).await?;
    cat.commit(s, vec![CommitOp::RegisterKeyMapRun { map_id, level: 0, run_ref }], now_ms).await?;
    Ok(fence)
}
pub async fn probe_id_lsm(
    s: &Store,
    cat: &StoreCatalog,
    src: &str,
    fences: &BTreeMap<String, RootFence>,
    ids: &[&str],
) -> Result<BTreeMap<String, (u64, u32)>> {
    let runs: Vec<String> =
        cat.key_map_runs(&format!("_id/{src}")).await?.into_iter().map(|(_, r)| r).collect();
    let keys: Vec<Key> = ids.iter().map(|&id| id_key(id)).collect();
    let hits = probe_lsm_batch(s, &runs, fences, &keys).await?;
    let dec = |(&id, k): (&&str, Key)| hits.get(&k).map(|v| Ok((id.to_owned(), decode_id_loc(v)?)));
    ids.iter().zip(keys).filter_map(dec).collect()
}
#[cfg(test)]
#[path = "tests/index.rs"]
mod tests;
