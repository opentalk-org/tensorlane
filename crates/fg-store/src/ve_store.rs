//! Value-Edge storage: groups, edges, `.epack`s, `.pack`s, Parquet stats/snapshots, masks, deletions, offsets.

use crate::Ctx;
use crate::objstore::{Store, store_error};
use crate::ve_commit::VeCatalog;
use crate::ve_index::read_lsm_run;
use arrow_array::{Array, BinaryArray, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use fg_logic::value_edge::resolve_pack_redirect;
use fg_model::{Error, Result, edge::*, ids::Domain, ids::Key};
use lance::deps::datafusion::arrow::ipc::{reader::FileReader, writer::FileWriter};
use object_store::{ObjectStoreExt, path::Path};
use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
use std::{collections::BTreeMap, io::Cursor, sync::Arc};

pub use crate::ve_compact::{GcReport, execute_fenced_gc, execute_fenced_gc_budgeted, sweep_orphans};
const DEL_ZSTD_MAGIC: &[u8; 4] = b"FGDZ";
const CHILD_OFF_MAGIC: &[u8; 4] = b"FGCO";
type BlobIdx = BTreeMap<Key, (u64, u32, u32)>;
pub(crate) fn zstd_pack(raw: &[u8]) -> Result<Vec<u8>> {
    zstd::bulk::compress(raw, 3).ctx("zstd compress")
}
pub(crate) fn zstd_unpack(packed: &[u8]) -> Result<Vec<u8>> {
    let sz = zstd::zstd_safe::get_frame_content_size(packed).ok().flatten();
    let sz = sz.ok_or_else(|| Error::Corrupt("zstd frame missing size".into()))?;
    zstd::bulk::decompress(packed, sz as usize).ctx("zstd decompress")
}
async fn get_all(store: &Store, path: &str) -> Result<Bytes> {
    store.inner.get(&Path::from(path)).await.map_err(store_error)?.bytes().await.map_err(store_error)
}
pub(crate) async fn put_with_tail_json<T: serde::Serialize>(
    s: &Store,
    p: &str,
    mut b: Vec<u8>,
    t: &T,
) -> Result<()> {
    let footer = serde_json::to_vec(t).ctx("encode tail footer")?;
    let flen = u32::try_from(footer.len()).map_err(|_| Error::Invalid("footer > 4 GiB".into()))?;
    b.extend_from_slice(&footer);
    b.extend_from_slice(&flen.to_le_bytes());
    s.put(&Path::from(p), Bytes::from(b)).await
}
async fn read_tail_json<T: serde::de::DeserializeOwned>(store: &Store, path: &Path) -> Result<T> {
    let size = store.head(path).await?.ok_or_else(|| Error::NotFound(path.to_string()))?;
    let tail_start = size.checked_sub(4).ok_or_else(|| Error::Corrupt(format!("truncated {path}")))?;
    let tail_start = tail_start.saturating_sub(4092);
    let tail = store.inner.get_range(path, tail_start..size).await.map_err(store_error)?;
    let flen = u32::from_le_bytes(tail[tail.len() - 4..].try_into().unwrap()) as u64;
    let fstart = size.checked_sub(4 + flen).ok_or_else(|| Error::Corrupt("bad footer len".into()))?;
    let bytes = if fstart >= tail_start {
        tail.slice((fstart - tail_start) as usize..tail.len() - 4)
    } else {
        store.inner.get_range(path, fstart..size - 4).await.map_err(store_error)?
    };
    serde_json::from_slice(&bytes).ctx("decode tail footer")
}
async fn write_parquet_blob(store: &Store, path: &str, payload: &[u8]) -> Result<()> {
    let sc = Arc::new(Schema::new(vec![Field::new("payload", DataType::Binary, false)]));
    let batch = RecordBatch::try_new(sc, vec![Arc::new(BinaryArray::from_vec(vec![payload]))])?;
    let mut buf = Vec::new();
    let mut w = ArrowWriter::try_new(&mut buf, batch.schema(), None).ctx("parquet writer")?;
    w.write(&batch).ctx("parquet write")?;
    w.close().ctx("parquet close")?;
    store.put(&Path::from(path), Bytes::from(buf)).await
}
fn read_parquet_blob(raw: Bytes) -> Result<Option<Vec<u8>>> {
    if !raw.starts_with(b"PAR1") {
        return Ok(Some(raw.to_vec()));
    }
    let mut r = ParquetRecordBatchReaderBuilder::try_new(raw).ctx("pq open")?.build().ctx("pq")?;
    let Some(b) = r.next().transpose().ctx("pq batch")? else { return Ok(None) };
    let a = b.column(0).as_any().downcast_ref::<BinaryArray>().ok_or_else(|| Error::Corrupt("pq".into()))?;
    Ok(Some(a.value(0).to_vec()))
}
pub fn blob_pack_path(pack_id: u64) -> String {
    format!("blobs/{:02x}/{pack_id:016x}.pack", pack_id & 0xff)
}
pub fn parse_blob_pack_id(path: &str) -> Option<u64> {
    let rest = path.strip_prefix("blobs/")?.strip_suffix(".pack")?;
    rest.strip_prefix('p')
        .map_or_else(|| u64::from_str_radix(rest.split_once('/')?.1, 16).ok(), |d| d.parse().ok())
}
pub fn encode_batch(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    let mut w = FileWriter::try_new(&mut buf, batch.schema().as_ref())?;
    w.write(batch)?;
    w.finish()?;
    Ok(buf)
}
pub fn decode_batches(bytes: &[u8]) -> Result<Vec<RecordBatch>> {
    Ok(FileReader::try_new(Cursor::new(bytes), None)?.collect::<std::result::Result<_, _>>()?)
}
pub fn compute_group_stats(group: Key, batch: &RecordBatch, col_idx: usize) -> GroupStats {
    let mut s = GroupStats { group, row_count: batch.num_rows() as u64, ..Default::default() };
    let Some(col) = batch.columns().get(col_idx) else { return s };
    s.null_count = col.null_count() as u64;
    if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
        for v in a.iter().flatten() {
            if !v.is_finite() {
                s.non_finite_count += 1;
            } else {
                (s.min_f64, s.max_f64) =
                    (Some(s.min_f64.map_or(v, |m| m.min(v))), Some(s.max_f64.map_or(v, |m| m.max(v))));
            }
        }
    } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        for v in a.iter().flatten() {
            (s.min_i64, s.max_i64) =
                (Some(s.min_i64.map_or(v, |m| m.min(v))), Some(s.max_i64.map_or(v, |m| m.max(v))));
        }
    } else if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
        let (mut lo, mut hi): (Option<&str>, Option<&str>) = (None, None);
        for v in a.iter().flatten() {
            (lo, hi) = (Some(lo.map_or(v, |m| m.min(v))), Some(hi.map_or(v, |m| m.max(v))));
        }
        (s.min_str, s.max_str) = (lo.map(str::to_owned), hi.map(str::to_owned));
    }
    s
}
pub fn compute_all_group_stats(group: Key, batch: &RecordBatch) -> BTreeMap<String, GroupStats> {
    let sc = batch.schema();
    sc.fields()
        .iter()
        .enumerate()
        .map(|(i, f)| (f.name().clone(), compute_group_stats(group, batch, i)))
        .collect()
}
pub async fn write_group(store: &Store, batch: &RecordBatch) -> Result<(Key, GroupStats)> {
    let raw = encode_batch(batch)?;
    let hash = Key::derive(Domain::Group, &[&raw]);
    store.put(&Path::from(group_path(hash)), Bytes::from(raw)).await?;
    Ok((hash, compute_group_stats(hash, batch, 0)))
}
pub async fn read_group(store: &Store, group: Key) -> Result<Vec<RecordBatch>> {
    decode_batches(&get_all(store, &group_path(group)).await?)
}
pub async fn write_edge(s: &Store, edge: Key, group: Key, b: &RecordBatch) -> Result<(String, usize)> {
    let raw = encode_batch(b)?;
    let (len, p) = (raw.len(), edge_path(edge, group));
    s.put(&Path::from(p.as_str()), Bytes::from(raw)).await?;
    Ok((p, len))
}
pub async fn read_edge(store: &Store, edge: Key, group: Key) -> Result<Vec<RecordBatch>> {
    decode_batches(&get_all(store, &edge_path(edge, group)).await?)
}

/// Write-time `.epack` co-packer for tiny edges (`< 256 KiB`): 1 PUT per round.
#[derive(Default)]
pub struct EpackBuilder {
    buf: Vec<u8>,
    entries: BTreeMap<String, (u64, u64)>,
}
impl EpackBuilder {
    pub fn should_pack(len: usize) -> bool {
        len < EPACK_EDGE_MAX
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    pub fn add(&mut self, edge: Key, group: Key, payload: &[u8]) {
        let off = self.buf.len() as u64;
        self.buf.extend_from_slice(payload);
        self.entries.insert(format!("{edge}/{group}"), (off, payload.len() as u64));
    }
    pub async fn finish(self, store: &Store, round_id: u64) -> Result<String> {
        let path = epack_path(round_id);
        put_with_tail_json(store, &path, self.buf, &self.entries).await?;
        Ok(path)
    }
}
pub async fn read_epack_edge(store: &Store, epack: &str, edge: Key, group: Key) -> Result<Vec<RecordBatch>> {
    let path = Path::from(epack);
    let entries: BTreeMap<String, (u64, u64)> = read_tail_json(store, &path).await?;
    let key = format!("{edge}/{group}");
    let &(off, len) = entries.get(&key).ok_or_else(|| Error::NotFound(format!("epack entry {key}")))?;
    decode_batches(&store.inner.get_range(&path, off..off + len).await.map_err(store_error)?)
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoredBlob {
    Inline(Bytes),
    External(BlobDesc),
}
/// Multi-blob pack writer: `<= 64 KiB` inline, `64 KiB..=4 MiB` packed, `> 4 MiB` standalone.
pub struct BlobPackWriter {
    pack_id: u64,
    buf: Vec<u8>,
    index: BlobIdx,
}
impl BlobPackWriter {
    pub fn new(pack_id: u64) -> Self {
        Self { pack_id, buf: Vec::new(), index: BTreeMap::new() }
    }
    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }
    async fn add_external(&mut self, store: &Store, data: Bytes) -> Result<BlobDesc> {
        let hash = Key::derive(Domain::Cell, &[&data]);
        let len = u32::try_from(data.len()).map_err(|_| Error::Invalid("blob > 4 GiB".into()))?;
        if data.len() > BLOB_PACK_MAX {
            store.put(&Path::from(blob_standalone_path(hash)), data).await?;
            return Ok(BlobDesc::standalone(hash, len));
        }
        let off = u32::try_from(self.buf.len()).map_err(|_| Error::Invalid("pack > 4 GiB".into()))?;
        self.buf.extend_from_slice(&data);
        self.index.insert(hash, (self.pack_id, off, len));
        Ok(BlobDesc::packed(hash, self.pack_id, off, len))
    }
    pub async fn add(&mut self, store: &Store, data: Bytes) -> Result<StoredBlob> {
        if data.len() <= BLOB_INLINE_MAX {
            return Ok(StoredBlob::Inline(data));
        }
        Ok(StoredBlob::External(self.add_external(store, data).await?))
    }
    pub async fn finish(self, store: &Store) -> Result<(String, BlobIdx)> {
        let path = blob_pack_path(self.pack_id);
        put_with_tail_json(store, &path, self.buf, &self.index).await?;
        Ok((path, self.index))
    }
}
pub async fn write_heavy_blob(store: &Store, pack_id: u64, data: Bytes) -> Result<BlobDesc> {
    let mut w = BlobPackWriter::new(pack_id);
    let desc = w.add_external(store, data).await?;
    if !desc.is_standalone() {
        w.finish(store).await?;
    }
    Ok(desc)
}
/// Reads heavy media via 1-RTT `BlobDesc` hint, falling back to `blob_index` / `pack_redirect`.
pub async fn read_heavy_blob(
    s: &Store,
    d: BlobDesc,
    idx: &BlobIdx,
    cat: Option<&VeCatalog>,
) -> Result<Bytes> {
    if d.is_standalone() {
        return get_all(s, &blob_standalone_path(d.blob_hash)).await;
    }
    let rng = |off: u32, len: u32| off as u64..(off + len) as u64;
    let hint = Path::from(blob_pack_path(d.hint_pack_id));
    match s.inner.get_range(&hint, rng(d.hint_off, d.hint_len)).await {
        Ok(bytes) => return Ok(bytes),
        Err(object_store::Error::NotFound { .. }) => {}
        Err(e) => return Err(store_error(e)),
    }
    let mut loc = idx.get(&d.blob_hash).copied();
    if loc.is_none()
        && let Some(cat) = cat
    {
        let redir = cat.pack_redirects().await?;
        let tgt = resolve_pack_redirect(d.hint_pack_id, &redir);
        if tgt != d.hint_pack_id
            && let Ok(t) = read_tail_json::<BlobIdx>(s, &Path::from(blob_pack_path(tgt))).await
        {
            loc = t.get(&d.blob_hash).copied();
        }
        if loc.is_none() {
            for (_, run_ref) in cat.key_map_runs("blob_index").await?.into_iter().rev() {
                if let Some(run) = read_lsm_run(s, &run_ref).await?
                    && let Some(IndexValue::Inline(b)) = run.lookup(d.blob_hash)
                    && b.len() == 16
                {
                    let u32_le = |x: &[u8]| u32::from_le_bytes(x.try_into().unwrap());
                    let pid = resolve_pack_redirect(u64::from_le_bytes(b[0..8].try_into().unwrap()), &redir);
                    loc = Some((pid, u32_le(&b[8..12]), u32_le(&b[12..16])));
                    break;
                }
            }
        }
    }
    let (pid, off, len) = loc.ok_or_else(|| Error::NotFound(format!("blob {}", d.blob_hash)))?;
    s.inner.get_range(&Path::from(blob_pack_path(pid)), rng(off, len)).await.map_err(store_error)
}
pub async fn write_supergroup_stats(s: &Store, sg: Key, edge: Key, stats: &[GroupStats]) -> Result<String> {
    let p = stats_path(sg, edge);
    write_parquet_blob(s, &p, &serde_json::to_vec(stats).ctx("encode stats")?).await?;
    Ok(p)
}
pub async fn read_supergroup_stats(store: &Store, sg: Key, edge: Key) -> Result<Vec<GroupStats>> {
    let Some(bytes) = read_parquet_blob(get_all(store, &stats_path(sg, edge)).await?)? else {
        return Ok(vec![]);
    };
    serde_json::from_slice(&bytes).ctx("decode stats")
}
pub async fn write_mask(store: &Store, mask_hash: Key, bits: &[bool]) -> Result<String> {
    let live = bits.iter().filter(|&&b| b).count() as u32;
    let mut raw = vec![0u8; 8 + bits.len().div_ceil(8)];
    raw[0..4].copy_from_slice(&(bits.len() as u32).to_le_bytes());
    raw[4..8].copy_from_slice(&live.to_le_bytes());
    for (i, _) in bits.iter().enumerate().filter(|(_, b)| **b) {
        raw[8 + i / 8] |= 1 << (i % 8);
    }
    let p = mask_path(mask_hash);
    store.put(&Path::from(p.as_str()), Bytes::from(zstd_pack(&raw)?)).await?;
    Ok(p)
}
pub async fn read_mask(store: &Store, mask_hash: Key) -> Result<(Vec<bool>, u32)> {
    let raw = zstd_unpack(&get_all(store, &mask_path(mask_hash)).await?)?;
    if raw.len() < 8 {
        return Err(Error::Corrupt("truncated mask".into()));
    }
    let u32_le = |s: &[u8]| u32::from_le_bytes(s.try_into().unwrap());
    let (len, live) = (u32_le(&raw[0..4]) as usize, u32_le(&raw[4..8]));
    if raw.len() < 8 + len.div_ceil(8) {
        return Err(Error::Corrupt("truncated mask bits".into()));
    }
    Ok(((0..len).map(|i| (raw[8 + i / 8] >> (i % 8)) & 1 == 1).collect(), live))
}
pub async fn write_spilled_deletion(store: &Store, offsets: &[u32]) -> Result<Key> {
    let mut sorted = offsets.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    let mut prev = 0u32;
    let d: Vec<u8> =
        sorted.into_iter().flat_map(|v| (v - std::mem::replace(&mut prev, v)).to_le_bytes()).collect();
    let encoded = [DEL_ZSTD_MAGIC.as_slice(), &zstd_pack(&d)?].concat();
    let hash = Key::derive(Domain::Mask, &[&encoded]);
    store.put(&Path::from(deletion_path(hash)), Bytes::from(encoded)).await?;
    Ok(hash)
}
pub async fn read_spilled_deletion(store: &Store, hash: Key) -> Result<Vec<u32>> {
    let raw = get_all(store, &deletion_path(hash)).await?;
    let u32_le = |c: &[u8]| u32::from_le_bytes(c.try_into().unwrap());
    let Some(rest) = raw.strip_prefix(DEL_ZSTD_MAGIC) else {
        return Ok(raw.chunks_exact(4).map(u32_le).collect());
    };
    let mut acc = 0u32;
    let mut out = Vec::new();
    for c in zstd_unpack(rest)?.chunks_exact(4) {
        acc = acc.wrapping_add(u32_le(c));
        out.push(acc);
    }
    Ok(out)
}
pub fn child_offsets_path(edge: Key, group: Key) -> String {
    format!("edges/{edge}/{group}.offsets")
}
pub async fn write_child_offsets(s: &Store, edge: Key, group: Key, offs: &ChildEndOffsets) -> Result<String> {
    let (mut prev, mut d) = (0u64, Vec::with_capacity(offs.0.len() * 8));
    for &v in &offs.0 {
        d.extend_from_slice(&v.saturating_sub(std::mem::replace(&mut prev, v)).to_le_bytes());
    }
    let p = child_offsets_path(edge, group);
    let raw = [CHILD_OFF_MAGIC.as_slice(), &zstd_pack(&d)?].concat();
    s.put(&Path::from(p.as_str()), Bytes::from(raw)).await?;
    Ok(p)
}
pub async fn read_child_offsets(store: &Store, edge: Key, group: Key) -> Result<ChildEndOffsets> {
    let raw = get_all(store, &child_offsets_path(edge, group)).await?;
    let rest = raw.strip_prefix(CHILD_OFF_MAGIC).ok_or_else(|| Error::Corrupt("bad FGCO magic".into()))?;
    let (mut acc, mut vals) = (0u64, Vec::new());
    for c in zstd_unpack(rest)?.chunks_exact(8) {
        acc = acc.wrapping_add(u64::from_le_bytes(c.try_into().unwrap()));
        vals.push(acc);
    }
    Ok(ChildEndOffsets(vals))
}
pub fn split_byte_bounded(batch: &RecordBatch, target_bytes: usize, max_rows: usize) -> Vec<RecordBatch> {
    let n = batch.num_rows();
    if n == 0 {
        return vec![];
    }
    let min_r = if max_rows >= MIN_GROUP_ROWS { MIN_GROUP_ROWS } else { 1 };
    let rows = (target_bytes / (batch.get_array_memory_size() / n).max(1))
        .clamp(min_r, max_rows.clamp(1, MAX_GROUP_ROWS));
    (0..n).step_by(rows).map(|off| batch.slice(off, (n - off).min(rows))).collect()
}
pub async fn record_run_snapshot(
    s: &Store,
    cat: &VeCatalog,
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
        write_parquet_blob(s, &p, &payload).await?;
        (None, Some(p))
    };
    let (run_id, project) = (run_id.into(), project.into());
    let op = CommitOp::RecordRun { run_id, project, snapshot_inline, snapshot_path, pinned };
    cat.commit(s, vec![op], now_ms).await?;
    Ok(())
}
pub async fn load_run_snapshot(s: &Store, cat: &VeCatalog, run_id: &str) -> Result<Option<Vec<u8>>> {
    match cat.run_snapshot(run_id).await? {
        Some((Some(inline), _, _)) => Ok(Some(inline)),
        Some((None, Some(p), _)) => read_parquet_blob(get_all(s, &p).await?),
        _ => Ok(None),
    }
}

#[cfg(test)]
#[path = "tests/ve_store.rs"]
mod tests;
