//! Value-Edge storage: Lance groups/edges, `.epack`/`.pack`, Parquet stats/runs, Roaring deletions, masks, offsets.

use crate::sql::{EdgeSource, GroupBinding, RunSnapshot};
use crate::{
    Ctx,
    commit::StoreCatalog,
    index::read_lsm_run,
    lance_write::write_lance,
    lancefile as lf,
    objstore::{Store, store_error},
};
use arrow_array::{Array, Float64Array, Int64Array, RecordBatch as RB, StringArray};
use arrow_schema::{DataType as Dt, Field, Schema};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use bytes::Bytes;
use fg_logic::value_edge::resolve_pack_redirect;
use fg_model::{Error, Result, edge::*, ids::Domain, ids::Key};
use lance::deps::datafusion::arrow::ipc::{reader::FileReader, writer::FileWriter};
use lance_io::ReadBatchParams;
use object_store::{ObjectStoreExt, path::Path};
use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
use roaring::RoaringBitmap;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{collections::BTreeMap, collections::HashMap, io::Cursor, ops::Range, sync::Arc};

pub use crate::compact::{GcReport, execute_fenced_gc, execute_fenced_gc_budgeted, sweep_orphans};
type BlobIdx = BTreeMap<Key, (u64, u32, u32)>;
type Res<T = ()> = Result<T>;
type EdgeTail = Res<(String, usize, Range<u64>)>;
type GroupTail = Res<(Key, GroupStats, Range<u64>, u64)>;

macro_rules! def_fn {
    ($v:vis fn $n:ident($($a:ident: $t:ty),*) -> $r:ty => $e:expr) => { $v fn $n($($a: $t),*) -> $r { $e } };
    ($v:vis async fn $n:ident($($a:ident: $t:ty),*) -> $r:ty => $e:expr) => { $v async fn $n($($a: $t),*) -> $r { $e } };
}
def_fn!(fn u32_le(x: &[u8]) -> u32 => u32::from_le_bytes(x.try_into().unwrap()));
def_fn!(fn epack_of(v: &EdgeSource) -> Option<&str> => match v { EdgeSource::Epack { epack_ref, .. } => Some(epack_ref), _ => None });
def_fn!(fn run_row(t: &str, g: &str, r: u64, c: &str, e: &str, ep: &str) -> Value => json!({"table_name": t, "group_hash": g, "rows": r, "base_cols": c, "edges_json": e, "epack_ref": ep}));
pub(crate) fn zstd_pack(raw: &[u8]) -> Res<Vec<u8>> {
    thread_local! {
        static CC: std::cell::RefCell<zstd::bulk::Compressor<'static>> =
            std::cell::RefCell::new(zstd::bulk::Compressor::new(1).expect("zstd"));
    }
    CC.with(|c| c.borrow_mut().compress(raw).ctx("zstd"))
}
def_fn!(pub(crate) fn decode_roaring(b: &[u8]) -> Res<Vec<u32>> => Ok(RoaringBitmap::deserialize_from(b).ctx("roaring")?.iter().collect()));
def_fn!(pub fn blob_hash(bytes: &[u8]) -> String => blake3::hash(bytes).to_hex().to_string());
def_fn!(pub fn blob_pack_path(id: u64) -> String => format!("blobs/{:02x}/{id:016x}.pack", id & 0xff));
def_fn!(pub fn child_offsets_path(e: Key, g: Key) -> String => format!("edges/{e}/{g}.offsets"));
def_fn!(pub fn compute_all_group_stats(g: Key, b: &RB) -> BTreeMap<String, GroupStats> => b.schema().fields().iter().enumerate().map(|(i, f)| (f.name().clone(), compute_group_stats(g, b, i))).collect());
def_fn!(async fn get_all(s: &Store, p: &str) -> Res<Bytes> => s.inner.get(&Path::from(p)).await.map_err(store_error)?.bytes().await.map_err(store_error));
def_fn!(async fn put_ret(s: &Store, p: String, b: Vec<u8>) -> Res<String> => { s.put(&Path::from(p.as_str()), Bytes::from(b)).await?; Ok(p) });
def_fn!(pub async fn write_group(s: &Store, b: &RB) -> Res<(Key, GroupStats)> => write_group_with_tail(s, b, &[]).await.map(|(h, st, _, _)| (h, st)));
def_fn!(pub async fn read_group(s: &Store, g: Key) -> Res<Vec<RB>> => read_lance_batches(s, &group_path(g), None).await);
def_fn!(pub async fn read_group_schema(s: &Store, g: Key) -> Res<Arc<Schema>> => Ok(Arc::new(Schema::from(lf::open_lazy(s, &Path::from(group_path(g))).await?.schema().as_ref()))));
def_fn!(pub async fn take_group_rows(s: &Store, g: Key, rows: &[u32], c: &[&str]) -> Res<RB> => lf::read_indices(&lf::open_lazy(s, &Path::from(group_path(g))).await?, rows, c).await);
def_fn!(pub async fn read_group_projected(s: &Store, g: Key, c: &[&str]) -> Res<Vec<RB>> => read_lance_batches(s, &group_path(g), Some(c)).await);
def_fn!(pub async fn write_edge(s: &Store, e: Key, g: Key, b: &RB) -> Res<(String, usize)> => write_edge_with_tail(s, e, g, b, &[]).await.map(|(p, sz, _)| (p, sz)));
def_fn!(pub async fn read_edge(s: &Store, e: Key, g: Key) -> Res<Vec<RB>> => read_lance_batches(s, &edge_path(e, g), None).await);
def_fn!(pub async fn read_edge_schema(s: &Store, e: Key, g: Key) -> Res<Arc<Schema>> => Ok(Arc::new(Schema::from(lf::open_lazy(s, &Path::from(edge_path(e, g))).await?.schema().as_ref()))));
def_fn!(pub async fn read_spilled_deletion(s: &Store, h: Key) -> Res<Vec<u32>> => decode_roaring(&get_all(s, &deletion_path(h)).await?));
def_fn!(pub async fn read_supergroup_stats(s: &Store, sg: Key, e: Key) -> Res<Vec<GroupStats>> => { let (_, mut rows) = read_pq::<Value>(get_all(s, &stats_path(sg, e)).await?)?; rename_stats(&mut rows, true); rows.into_iter().map(|v| serde_json::from_value(v).ctx("stat")).collect() });
def_fn!(pub async fn load_run_snapshot(s: &Store, cat: &StoreCatalog, run_id: &str) -> Res<Option<Vec<u8>>> => match cat.run_snapshot(run_id).await? { Some((Some(i), _, _)) => Ok(Some(i)), Some((None, Some(p), _)) => read_run_parquet(get_all(s, &p).await?), _ => Ok(None) });

def_fn!(pub(crate) fn zstd_unpack(p: &[u8]) -> Res<Vec<u8>> => { let sz = zstd::zstd_safe::get_frame_content_size(p).ok().flatten().ok_or_else(|| Error::Corrupt("zstd".into()))?; zstd::bulk::decompress(p, sz as usize).ctx("zstd") });
def_fn!(pub fn parse_blob_pack_id(p: &str) -> Option<u64> => { let (sh, hex) = p.strip_prefix("blobs/")?.strip_suffix(".pack")?.split_once('/')?; (sh.len() == 2).then(|| u64::from_str_radix(hex, 16).ok()).flatten() });
def_fn!(async fn read_lance_batches(s: &Store, p: &str, cols: Option<&[&str]>) -> Res<Vec<RB>> => { let r = lf::open(s, &Path::from(p), 0).await?; Ok(vec![match cols { Some(c) => lf::read_columns(&r, c).await?, None => lf::read(&r, ReadBatchParams::RangeFull).await? }]) });
def_fn!(pub async fn write_group_with_tail(s: &Store, b: &RB, t: &[u8]) -> GroupTail => { let h = Key::derive(Domain::Group, &[&encode_batch(b)?]); let (tr, sz) = write_lance(s, Path::from(group_path(h)), b, t).await?; Ok((h, compute_group_stats(h, b, 0), tr, sz)) });
def_fn!(pub async fn write_edge_with_tail(s: &Store, e: Key, g: Key, b: &RB, t: &[u8]) -> EdgeTail => { let p = edge_path(e, g); let (tr, sz) = write_lance(s, Path::from(p.as_str()), b, t).await?; Ok((p, sz as usize, tr)) });
def_fn!(pub async fn write_spilled_deletion(s: &Store, offsets: &[u32]) -> Res<Key> => { let enc = encode_roaring(offsets)?; let h = Key::derive(Domain::Mask, &[&enc]); s.put(&Path::from(deletion_path(h)), Bytes::from(enc)).await?; Ok(h) });

def_fn!(pub async fn read_epack_edge(s: &Store, epack: &str, e: Key, g: Key) -> Res<Vec<RB>> => { let (p, k) = (Path::from(epack), format!("{e}/{g}")); let m: BTreeMap<String, (u64, u64)> = read_tail_json(s, &p).await?; let &(o, l) = m.get(&k).ok_or_else(|| Error::NotFound(format!("epack {k}")))?; decode_batches(&s.get(&p, o..o + l).await?) });
def_fn!(pub async fn write_heavy_blob(s: &Store, pack_id: u64, data: Bytes) -> Res<BlobDesc> => { let mut w = BlobPackWriter::new(pack_id); let d = w.add_external(s, data).await?; if !d.is_standalone() { w.finish(s).await?; } Ok(d) });
def_fn!(pub async fn read_heavy_blob(s: &Store, d: BlobDesc, ix: &BlobIdx, cat: Option<&StoreCatalog>) -> Res<Bytes> => read_blob_slice(s, d, ix, cat, None).await);
def_fn!(pub async fn read_heavy_blob_range(s: &Store, cat: Option<&StoreCatalog>, d: &BlobDesc, r: Range<u64>) -> Res<Vec<u8>> => Ok(read_blob_slice(s, *d, &BTreeMap::new(), cat, Some(r)).await?.to_vec()));
def_fn!(pub async fn write_supergroup_stats(s: &Store, sg: Key, edge: Key, st: &[GroupStats]) -> Res<String> => { let sp = "group:s,rows:u,nulls:u,non_finite:u,min_f64:f?,max_f64:f?,min_i64:i?,max_i64:i?,min_str:s?,max_str:s?"; let mut rs: Vec<Value> = st.iter().map(|x| serde_json::to_value(x).ctx("stat")).collect::<Res<_>>()?; rename_stats(&mut rs, false); let p = stats_path(sg, edge); write_pq(s, &p, pq_schema(sp, None), &rs).await?; Ok(p) });
def_fn!(pub(crate) fn encode_roaring(offsets: &[u32]) -> Res<Vec<u8>> => { let bm: RoaringBitmap = offsets.iter().copied().collect(); let mut b = Vec::with_capacity(bm.serialized_size()); bm.serialize_into(&mut b).ctx("roaring")?; Ok(b) });
pub(crate) async fn put_with_tail_json<T: Serialize>(s: &Store, p: &str, mut b: Vec<u8>, t: &T) -> Res {
    let f = serde_json::to_vec(t).ctx("tail")?;
    let n = u32::try_from(f.len()).map_err(|_| Error::Invalid("footer > 4G".into()))?;
    b.extend_from_slice(&f);
    b.extend_from_slice(&n.to_le_bytes());
    s.put(&Path::from(p), Bytes::from(b)).await
}
async fn read_tail_json<T: DeserializeOwned>(s: &Store, p: &Path) -> Res<T> {
    let sz = s.head(p).await?.ok_or_else(|| Error::NotFound(p.to_string()))?;
    let t0 = sz.checked_sub(4).ok_or_else(|| Error::Corrupt(format!("truncated {p}")))?.saturating_sub(4092);
    let tail = s.get(p, t0..sz).await?;
    let f0 = sz
        .checked_sub(4 + u32_le(&tail[tail.len() - 4..]) as u64)
        .ok_or_else(|| Error::Corrupt("footer".into()))?;
    let b = match f0 >= t0 {
        true => tail.slice((f0 - t0) as usize..tail.len() - 4),
        false => s.get(p, f0..sz - 4).await?,
    };
    serde_json::from_slice(&b).ctx("tail")
}
fn pq_schema(spec: &str, kind: Option<&str>) -> Arc<Schema> {
    const T: [(u8, Dt); 3] = [(b'u', Dt::UInt64), (b'f', Dt::Float64), (b'i', Dt::Int64)];
    let f = |s: &str| {
        let (n, k) = s.split_once(':').unwrap();
        let dt = T.iter().find(|(c, _)| *c == k.as_bytes()[0]).map_or(Dt::Utf8, |(_, d)| d.clone());
        Field::new(n, dt, k.ends_with('?'))
    };
    let m = kind.map(|k| HashMap::from([("fg_run_kind".into(), k.into())])).unwrap_or_default();
    Arc::new(Schema::new_with_metadata(spec.split(',').map(f).collect::<Vec<_>>(), m))
}
async fn write_pq<T: Serialize>(s: &Store, p: &str, sc: Arc<Schema>, rows: &[T]) -> Res {
    let mut dec = arrow_json::ReaderBuilder::new(sc.clone()).build_decoder().ctx("pq")?;
    dec.serialize(rows).ctx("pq")?;
    let (b, mut buf) = (dec.flush().ctx("pq")?.unwrap_or_else(|| RB::new_empty(sc)), Vec::new());
    let mut w = ArrowWriter::try_new(&mut buf, b.schema(), None).ctx("pq")?;
    w.write(&b).ctx("pq")?;
    w.close().ctx("pq")?;
    s.put(&Path::from(p), Bytes::from(buf)).await
}
fn read_pq<T: DeserializeOwned>(raw: Bytes) -> Res<(HashMap<String, String>, Vec<T>)> {
    let b = ParquetRecordBatchReaderBuilder::try_new(raw).ctx("pq")?;
    let (meta, mut buf) = (b.schema().metadata().clone(), Vec::new());
    let mut w = arrow_json::LineDelimitedWriter::new(&mut buf);
    b.build().ctx("pq")?.try_for_each(|rb| w.write(&rb.ctx("pq")?).ctx("pq"))?;
    w.finish().ctx("pq")?;
    let rs =
        buf.split(|&c| c == b'\n').filter(|l| !l.is_empty()).map(|l| serde_json::from_slice(l).ctx("pq"));
    Ok((meta, rs.collect::<Res<_>>()?))
}
fn rename_stats(rows: &mut [Value], rev: bool) {
    let ps = [("row_count", "rows"), ("null_count", "nulls"), ("non_finite_count", "non_finite")];
    for m in rows.iter_mut().filter_map(Value::as_object_mut) {
        for (a, b) in ps {
            let (f, t) = if rev { (b, a) } else { (a, b) };
            let _ = m.remove(f).map(|x| m.insert(t.into(), x));
        }
    }
}
def_fn!(pub fn encode_batch(b: &RB) -> Res<Vec<u8>> => { let mut buf = Vec::new(); let mut w = FileWriter::try_new(&mut buf, b.schema().as_ref())?; w.write(b)?; w.finish()?; Ok(buf) });
def_fn!(pub async fn write_standalone_blob_stream(s: &Store, h: Key, cs: &[&[u8]]) -> Res<String> => { let p = blob_standalone_path(h); let mut k = s.sink(Path::from(p.as_str())); for c in cs { k.write(c).await?; } k.finish().await?; Ok(p) });
def_fn!(pub async fn write_child_offsets(s: &Store, e: Key, g: Key, o: &ChildEndOffsets) -> Res<String> => { let mut p = 0u64; let d: Vec<u8> = o.0.iter().flat_map(|&v| v.saturating_sub(std::mem::replace(&mut p, v)).to_le_bytes()).collect(); put_ret(s, child_offsets_path(e, g), [b"FGCO".as_slice(), &zstd_pack(&d)?].concat()).await });
def_fn!(pub async fn read_child_offsets(s: &Store, e: Key, g: Key) -> Res<ChildEndOffsets> => { let raw = get_all(s, &child_offsets_path(e, g)).await?; let rest = raw.strip_prefix(b"FGCO").ok_or_else(|| Error::Corrupt("bad FGCO".into()))?; Ok(ChildEndOffsets(zstd_unpack(rest)?.as_chunks::<8>().0.iter().scan(0u64, |a, c| { *a = a.wrapping_add(u64::from_le_bytes(*c)); Some(*a) }).collect())) });
def_fn!(pub fn split_byte_bounded(b: &RB, tb: usize, mr: usize) -> Vec<RB> => { let (n, lo) = (b.num_rows(), if mr >= MIN_GROUP_ROWS { MIN_GROUP_ROWS } else { 1 }); (n > 0).then(|| (tb / (b.get_array_memory_size() / n).max(1)).clamp(lo, mr.clamp(1, MAX_GROUP_ROWS))).map_or_else(Vec::new, |r| (0..n).step_by(r).map(|o| b.slice(o, (n - o).min(r))).collect()) });
pub fn decode_batches(bytes: &[u8]) -> Res<Vec<RB>> {
    if !bytes.ends_with(b"LANC") {
        return Ok(FileReader::try_new(Cursor::new(bytes), None)?.collect::<std::result::Result<_, _>>()?);
    }
    let raw = bytes.to_vec();
    let f = move || {
        tokio::runtime::Builder::new_current_thread().enable_all().build().ctx("rt")?.block_on(async {
            let st = Store::connect("memory:///", &[])?;
            st.put(&Path::from("m.lance"), Bytes::from(raw)).await?;
            read_lance_batches(&st, "m.lance", None).await
        })
    };
    std::thread::spawn(f).join().map_err(|_| Error::Failed("lance".into()))?
}
fn minmax<T: PartialOrd + Copy>(it: impl Iterator<Item = T>) -> (Option<T>, Option<T>) {
    let f = |(l, h): (Option<T>, Option<T>), v| {
        (Some(l.map_or(v, |m| if v < m { v } else { m })), Some(h.map_or(v, |m| if v > m { v } else { m })))
    };
    it.fold((None, None), f)
}
pub fn compute_group_stats(group: Key, b: &RB, col_idx: usize) -> GroupStats {
    let mut s = GroupStats { group, row_count: b.num_rows() as u64, ..Default::default() };
    let Some(col) = b.columns().get(col_idx) else { return s };
    s.null_count = col.null_count() as u64;
    if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
        s.non_finite_count = a.iter().flatten().filter(|v| !v.is_finite()).count() as u64;
        (s.min_f64, s.max_f64) = minmax(a.iter().flatten().filter(|v| v.is_finite()));
    } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        (s.min_i64, s.max_i64) = minmax(a.iter().flatten());
    } else if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
        let (lo, hi) = minmax(a.iter().flatten());
        (s.min_str, s.max_str) = (lo.map(str::to_owned), hi.map(str::to_owned));
    }
    s
}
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
    pub fn add(&mut self, e: Key, g: Key, p: &[u8]) {
        self.entries.insert(format!("{e}/{g}"), (self.buf.len() as u64, p.len() as u64));
        self.buf.extend_from_slice(p);
    }
    pub async fn finish(self, s: &Store, round_id: u64) -> Res<String> {
        let p = epack_path(round_id);
        put_with_tail_json(s, &p, self.buf, &self.entries).await?;
        Ok(p)
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoredBlob {
    Inline(Bytes),
    External(BlobDesc),
}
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
    async fn add_external(&mut self, s: &Store, data: Bytes) -> Res<BlobDesc> {
        let (h, e4) = (Key::derive(Domain::Cell, &[&data]), |_| Error::Invalid("blob > 4G".into()));
        let len = u32::try_from(data.len()).map_err(e4)?;
        if data.len() > BLOB_PACK_MAX {
            s.put(&Path::from(blob_standalone_path(h)), data).await?;
            return Ok(BlobDesc::standalone(h, len));
        }
        let off = u32::try_from(self.buf.len()).map_err(e4)?;
        self.buf.extend_from_slice(&data);
        self.index.insert(h, (self.pack_id, off, len));
        Ok(BlobDesc::packed(h, self.pack_id, off, len))
    }
    pub async fn add(&mut self, s: &Store, d: Bytes) -> Res<StoredBlob> {
        if d.len() <= BLOB_INLINE_MAX {
            return Ok(StoredBlob::Inline(d));
        }
        Ok(StoredBlob::External(self.add_external(s, d).await?))
    }
    pub async fn finish(self, s: &Store) -> Res<(String, BlobIdx)> {
        let p = blob_pack_path(self.pack_id);
        put_with_tail_json(s, &p, self.buf, &self.index).await?;
        Ok((p, self.index))
    }
}
async fn read_blob_slice(
    s: &Store,
    d: BlobDesc,
    ix: &BlobIdx,
    cat: Option<&StoreCatalog>,
    r: Option<Range<u64>>,
) -> Res<Bytes> {
    let (p, bad) = (blob_standalone_path(d.blob_hash), || Error::Invalid("blob range out of bounds".into()));
    if let Some(r) = &r {
        if r.start > r.end || (d.hint_len > 0 && r.end > d.hint_len as u64) {
            return Err(bad());
        }
        if r.is_empty() {
            return Ok(Bytes::new());
        }
    }
    if d.is_standalone() {
        let sp = Path::from(p.as_str());
        return match r {
            Some(r) => s.outage(|| s.get(&sp, r.clone())).await,
            None => get_all(s, &p).await,
        };
    }
    let slice = |o: u32, l: u32| match &r {
        Some(r) if r.end > l as u64 => Err(bad()),
        Some(r) => Ok(o as u64 + r.start..o as u64 + r.end),
        None => Ok(o as u64..(o + l) as u64),
    };
    let (hp, hr) = (Path::from(blob_pack_path(d.hint_pack_id)), slice(d.hint_off, d.hint_len)?);
    match s.outage(|| s.get(&hp, hr.clone())).await {
        Ok(b) => return Ok(b),
        Err(Error::NotFound(_)) => {}
        Err(e) => return Err(e),
    }
    let mut loc = ix.get(&d.blob_hash).copied();
    if let Some(cat) = cat.filter(|_| loc.is_none()) {
        let redir = cat.pack_redirects().await?;
        let tgt = resolve_pack_redirect(d.hint_pack_id, &redir);
        if tgt != d.hint_pack_id {
            loc = read_tail_json::<BlobIdx>(s, &Path::from(blob_pack_path(tgt)))
                .await
                .ok()
                .and_then(|t| t.get(&d.blob_hash).copied());
        }
        let runs = if loc.is_none() { cat.key_map_runs("blob_index").await? } else { vec![] };
        for (_, rr) in runs.into_iter().rev() {
            if let Some(run) = read_lsm_run(s, &rr).await?
                && let Some(IndexValue::Inline(b)) = run.lookup(d.blob_hash)
                && b.len() == 16
            {
                let pid = resolve_pack_redirect(u64::from_le_bytes(b[0..8].try_into().unwrap()), &redir);
                loc = Some((pid, u32_le(&b[8..12]), u32_le(&b[12..16])));
                break;
            }
        }
    }
    let (pid, off, len) = loc.ok_or_else(|| Error::NotFound(format!("blob {}", d.blob_hash)))?;
    let (fp, fr) = (Path::from(blob_pack_path(pid)), slice(off, len)?);
    s.outage(|| s.get(&fp, fr.clone())).await
}
pub async fn write_mask(s: &Store, mh: Key, bits: &[bool]) -> Res<String> {
    let (live, mut raw) = (bits.iter().filter(|&&b| b).count() as u32, vec![0u8; 8 + bits.len().div_ceil(8)]);
    raw[0..4].copy_from_slice(&(bits.len() as u32).to_le_bytes());
    raw[4..8].copy_from_slice(&live.to_le_bytes());
    bits.iter().enumerate().filter(|(_, b)| **b).for_each(|(i, _)| raw[8 + i / 8] |= 1 << (i % 8));
    put_ret(s, mask_path(mh), zstd_pack(&raw)?).await
}
pub async fn read_mask(s: &Store, mh: Key) -> Res<(Vec<bool>, u32)> {
    let (raw, bad) = (zstd_unpack(&get_all(s, &mask_path(mh)).await?)?, || Error::Corrupt("mask".into()));
    let (len, live) =
        (raw.len() >= 8).then(|| (u32_le(&raw[0..4]) as usize, u32_le(&raw[4..8]))).ok_or_else(bad)?;
    if raw.len() < 8 + len.div_ceil(8) {
        return Err(bad());
    }
    Ok(((0..len).map(|i| (raw[8 + i / 8] >> (i % 8)) & 1 == 1).collect(), live))
}
pub async fn write_run_parquet(s: &Store, p: &str, rid: &str, raw: &[u8]) -> Res {
    let mut rows = Vec::new();
    let kind = if let Ok(snap) = serde_json::from_slice::<RunSnapshot>(raw) {
        for (t, bs) in snap {
            for b in bs {
                let n = b.stats.values().next().map_or(0, |x| x.row_count);
                let c = b.stats.keys().cloned().collect::<Vec<_>>().join(",");
                let ep = b.edge_overrides.values().find_map(epack_of).unwrap_or("");
                let (g, j) = (b.group.to_string(), serde_json::to_string(&b).ctx("ve")?);
                rows.push(run_row(&t, &g, n, &c, &j, ep));
            }
        }
        "ve"
    } else if let Ok(es) = serde_json::from_slice::<Vec<RunSnapshotEntry>>(raw) {
        for e in es {
            let g = e.supergroups.first().map_or_else(String::new, ToString::to_string);
            let ep = e.edges.iter().find(|(n, _)| n.starts_with("epacks/")).map_or("", |(n, _)| n);
            let j = serde_json::to_string(&e).ctx("e")?;
            rows.push(run_row(&e.source_id, &g, e.supergroups.len() as u64, "", &j, ep));
        }
        "entries"
    } else {
        rows.push(run_row(rid, "", raw.len() as u64, "", &B64.encode(raw), ""));
        "b64"
    };
    let sc = pq_schema("table_name:s,group_hash:s,rows:u,base_cols:s,edges_json:s,epack_ref:s", Some(kind));
    write_pq(s, p, sc, &rows).await
}
fn read_run_parquet(raw: Bytes) -> Res<Option<Vec<u8>>> {
    let (meta, rows) = read_pq::<Value>(raw)?;
    fn gs<'a>(v: &'a Value, k: &str) -> &'a str {
        v[k].as_str().unwrap_or("")
    }
    let out = match meta.get("fg_run_kind").map(String::as_str).unwrap_or("") {
        "ve" => {
            let mut m: RunSnapshot = BTreeMap::new();
            for r in &rows {
                let b = serde_json::from_str::<GroupBinding>(gs(r, "edges_json")).ctx("ve")?;
                m.entry(gs(r, "table_name").into()).or_default().push(b);
            }
            serde_json::to_vec(&m).ctx("ve")?
        }
        "entries" => {
            let f = |r: &Value| serde_json::from_str::<RunSnapshotEntry>(gs(r, "edges_json")).ctx("e");
            serde_json::to_vec(&rows.iter().map(f).collect::<Res<Vec<_>>>()?).ctx("e")?
        }
        "b64" => B64.decode(rows.first().map_or("", |r| gs(r, "edges_json"))).ctx("b64")?,
        k => return Err(Error::Corrupt(format!("bad run kind {k:?}"))),
    };
    Ok(Some(out))
}
#[allow(clippy::too_many_arguments)]
pub async fn record_run_snapshot(
    s: &Store,
    cat: &StoreCatalog,
    rid: &str,
    proj: &str,
    raw: Vec<u8>,
    pin: bool,
    now: i64,
) -> Res {
    let (inl, sp) = if raw.len() <= INLINE_SNAPSHOT_MAX {
        (Some(raw), None)
    } else {
        let p = run_path(rid);
        write_run_parquet(s, &p, rid, &raw).await?;
        (None, Some(p))
    };
    let op = CommitOp::RecordRun {
        run_id: rid.into(),
        project: proj.into(),
        snapshot_inline: inl,
        snapshot_path: sp,
        pinned: pin,
    };
    cat.commit(s, vec![op], now).await.map(|_| ())
}
#[cfg(test)]
#[path = "tests/store.rs"]
mod tests;
