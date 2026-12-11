//! Writing single Lance v2.2 files with optional global-buffer tails, plus RFC 8949 CBOR commit I/O.

use crate::{Ctx, objstore::Sink, objstore::Store, objstore::store_error};
use arrow_array::RecordBatch;
use async_trait::async_trait;
use bytes::Bytes;
use fg_model::{Error, Result, edge::CommitRecord, edge::commit_path};
use lance_file::version::ConcreteFileVersion;
use lance_io::object_writer::WriteResult;
use object_store::{PutMode, PutOptions, PutPayload, path::Path};
use std::ops::Range;
use std::pin::Pin;
use std::task::{Context, Poll};

pub(crate) const VERSION: ConcreteFileVersion = ConcreteFileVersion::V2_2;

struct Upload {
    sink: Option<Sink>,
    pending: Vec<u8>,
}

impl tokio::io::AsyncWrite for Upload {
    fn poll_write(mut self: Pin<&mut Self>, _: &mut Context, b: &[u8]) -> Poll<std::io::Result<usize>> {
        self.pending.extend_from_slice(b);
        Poll::Ready(Ok(b.len()))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[async_trait]
impl lance_io::traits::Writer for Upload {
    async fn tell(&mut self) -> lance::Result<usize> {
        let sink = self.sink.as_mut().expect("tell before shutdown");
        sink.write(&std::mem::take(&mut self.pending)).await.map_err(|e| lance::Error::io(e.to_string()))?;
        Ok(sink.len() as usize)
    }
    async fn shutdown(&mut self) -> lance::Result<WriteResult> {
        self.tell().await?;
        let size = self
            .sink
            .take()
            .expect("one shutdown")
            .finish()
            .await
            .map_err(|e| lance::Error::io(e.to_string()))?;
        Ok(WriteResult { size: size as usize, e_tag: None })
    }
}

struct MemWriter(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl tokio::io::AsyncWrite for MemWriter {
    fn poll_write(self: Pin<&mut Self>, _: &mut Context, b: &[u8]) -> Poll<std::io::Result<usize>> {
        self.0.lock().unwrap().extend_from_slice(b);
        Poll::Ready(Ok(b.len()))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[async_trait]
impl lance_io::traits::Writer for MemWriter {
    async fn tell(&mut self) -> lance::Result<usize> {
        Ok(self.0.lock().unwrap().len())
    }
    async fn shutdown(&mut self) -> lance::Result<WriteResult> {
        Ok(WriteResult { size: self.0.lock().unwrap().len(), e_tag: None })
    }
}

pub async fn encode_lance(batch: &RecordBatch, tail: &[u8]) -> Result<(Bytes, Range<u64>, u64)> {
    let schema = lance::datatypes::Schema::try_from(batch.schema().as_ref()).ctx("schema")?;
    let buf = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut w = lance_file::versions::create_writer(
        VERSION,
        Box::new(MemWriter(buf.clone())),
        schema,
        Default::default(),
    )
    .ctx("write")?;
    w.write_batch(batch).await.ctx("write")?;
    let start = w.tell().await.ctx("write")?;
    w.add_global_buffer(Bytes::copy_from_slice(tail)).await.ctx("write")?;
    let size = w.finish().await.ctx("write")?.size_bytes;
    let bytes = Bytes::from(std::mem::take(&mut *buf.lock().unwrap()));
    Ok((bytes, start..start + tail.len() as u64, size))
}

pub async fn write_lance(
    store: &Store,
    path: Path,
    batch: &RecordBatch,
    tail: &[u8],
) -> Result<(Range<u64>, u64)> {
    write_lance_tail(store, path, batch, std::future::ready(Ok(Bytes::copy_from_slice(tail)))).await
}

pub async fn write_lance_tail(
    store: &Store,
    path: Path,
    batch: &RecordBatch,
    tail: impl std::future::Future<Output = Result<Bytes>>,
) -> Result<(Range<u64>, u64)> {
    let schema = lance::datatypes::Schema::try_from(batch.schema().as_ref()).ctx("schema")?;
    let upload = Upload { sink: Some(store.sink(path)), pending: vec![] };
    let mut w = lance_file::versions::create_writer(VERSION, Box::new(upload), schema, Default::default())
        .ctx("write")?;
    w.write_batch(batch).await.ctx("write")?;
    let start = w.tell().await.ctx("write")?;
    let tail = tail.await?;
    let len = tail.len() as u64;
    w.add_global_buffer(tail).await.ctx("write")?;
    let size = w.finish().await.ctx("write")?.size_bytes;
    Ok((start..start + len, size))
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
    out.push((major << 5) | ai);
    out.extend_from_slice(&n.to_be_bytes()[k..]);
}

fn cbor_str(out: &mut Vec<u8>, s: &str) {
    cbor_head(out, 3, s.len() as u64);
    out.extend_from_slice(s.as_bytes());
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

pub(crate) fn encode_commit(record: &CommitRecord) -> Result<Vec<u8>> {
    Ok(cbor_encode(&serde_json::to_value(record).ctx("encode commit")?))
}

pub fn decode_commit(b: &[u8]) -> Result<CommitRecord> {
    serde_json::from_value(cbor_decode(b)?).ctx("decode commit")
}

pub async fn put_commit(store: &Store, record: &CommitRecord) -> Result<()> {
    let (raw, p, seq) =
        (Bytes::from(encode_commit(record)?), Path::from(commit_path(record.seq)), record.seq);
    let r = store
        .outage(|| {
            let (raw, p) = (raw.clone(), p.clone());
            async move {
                let opts = PutOptions::from(PutMode::Create);
                store.inner.put_opts(&p, PutPayload::from(raw), opts).await.map(|_| ()).map_err(|e| match e {
                    object_store::Error::AlreadyExists { .. } => {
                        Error::Conflict(format!("commit seq {seq} fenced"))
                    }
                    other => store_error(other),
                })
            }
        })
        .await;
    r.map_err(|e| if let Error::Transient(m) = e { Error::Failed(m) } else { e })
}

/// Zero-alloc FGLM L0 tail encoder for `(Key -> Row { file_id, row })` fragment indexes.
pub fn encode_row_lsm_run(file_id: u64, keys: &[fg_model::ids::Key]) -> Result<Vec<u8>> {
    use crate::index::{LSM_MAGIC, bloom_prep};
    use rayon::prelude::*;
    if keys.is_empty() {
        return Ok(vec![]);
    }
    let mut entries: Vec<(fg_model::ids::Key, u32)> =
        keys.iter().enumerate().map(|(r, &k)| (k, r as u32)).collect();
    if entries.len() >= 4096 {
        entries.par_sort_unstable_by_key(|a| a.0);
    } else {
        entries.sort_unstable_by_key(|a| a.0);
    }
    entries.dedup_by(|a, b| a.0 == b.0);
    let (min_key, max_key, n) = (entries[0].0, entries[entries.len() - 1].0, entries.len());
    let bloom_bytes = (n * 4).next_power_of_two().clamp(8, 2 * 1024 * 1024);
    let (mut bloom, nmask) = (vec![0u8; bloom_bytes], (bloom_bytes >> 3) - 1);
    for &(k, _) in &entries {
        let (h1, m) = bloom_prep(k);
        let off = ((h1 as usize) & nmask) << 3;
        let w = u64::from_le_bytes(bloom[off..off + 8].try_into().unwrap()) | m;
        bloom[off..off + 8].copy_from_slice(&w.to_le_bytes());
    }
    let fid = file_id.to_le_bytes();
    let enc_chunk = |chunk: &[(fg_model::ids::Key, u32)]| -> Result<(fg_model::ids::Key, Vec<u8>)> {
        let mut plain = Vec::with_capacity(4 + chunk.len() * 33);
        plain.extend_from_slice(&(chunk.len() as u32).to_le_bytes());
        for &(k, row) in chunk {
            plain.extend_from_slice(&k.0);
            plain.push(0);
            plain.extend_from_slice(&12u32.to_le_bytes());
            plain.extend_from_slice(&fid);
            plain.extend_from_slice(&row.to_le_bytes());
        }
        Ok((chunk[0].0, plain))
    };
    let blocks: Vec<_> = if n >= 4096 {
        entries.par_chunks(256).map(enc_chunk).collect::<Result<_>>()?
    } else {
        entries.chunks(256).map(enc_chunk).collect::<Result<_>>()?
    };
    let mut out = Vec::with_capacity(64 + blocks.iter().map(|(_, b)| b.len()).sum::<usize>());
    out.extend_from_slice(LSM_MAGIC);
    let mut fences = Vec::with_capacity(blocks.len());
    for (k0, blk) in blocks {
        let (off, len) = (out.len() as u32, blk.len() as u32);
        out.extend_from_slice(&blk);
        fences.push((k0, off, len));
    }
    let mut f = Vec::with_capacity(48 + bloom.len() + fences.len() * 24);
    f.push(0);
    f.extend_from_slice(&min_key.0);
    f.extend_from_slice(&max_key.0);
    f.extend_from_slice(&(n as u64).to_le_bytes());
    f.extend_from_slice(&(bloom.len() as u32).to_le_bytes());
    f.extend_from_slice(&bloom);
    f.extend_from_slice(&(fences.len() as u32).to_le_bytes());
    for (fk, off, len) in fences {
        f.extend_from_slice(&fk.0);
        f.extend_from_slice(&off.to_le_bytes());
        f.extend_from_slice(&len.to_le_bytes());
    }
    out.extend_from_slice(&f);
    out.extend_from_slice(&(f.len() as u32).to_le_bytes());
    out.extend_from_slice(LSM_MAGIC);
    Ok(out)
}

pub async fn read_group_or_ext(
    st: &crate::objstore::Store,
    seq: u64,
    g: fg_model::ids::Key,
    ext_meta: Option<&str>,
    proj: Option<&[&str]>,
) -> fg_model::Result<Vec<arrow_array::RecordBatch>> {
    use futures::{StreamExt, TryStreamExt};
    if let Some(em) = ext_meta.filter(|s| !s.is_empty()) {
        if let Some(meta) = crate::ext_parquet::parse_ext_str(em) {
            let sc = crate::ext_parquet::table_schema(&meta)?;
            let mut cols: Vec<String> = sc
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .filter(|n| proj.is_none_or(|p| p.contains(&n.as_str())))
                .collect();
            if cols.is_empty() {
                cols.extend(sc.fields().first().map(|f| f.name().clone()));
            }
            return crate::ext_parquet::stream_shard(meta, fg_model::ids::FileId(seq), cols, None)
                .await?
                .map(|r| r.map_err(|e| fg_model::Error::Failed(e.to_string())))
                .try_collect()
                .await;
        }
        if let Ok(runs) = serde_json::from_str::<Vec<fg_model::part::TailRun>>(em)
            && let Some(sr) = runs.into_iter().find_map(|r| match r.map {
                fg_model::part::MapKind::SourceRef(s) if s.virtual_copy => Some(s),
                _ => None,
            })
        {
            return Ok(crate::lancefile::read_virtual_batch(st, fg_model::ids::FileId(seq), &sr, None)
                .await?
                .into_iter()
                .collect());
        }
    }
    if let Some(p) = proj
        && let Ok(bs) = crate::store::read_group_projected(st, g, p).await
    {
        return Ok(bs);
    }
    crate::store::read_group(st, g).await
}

pub async fn sg_schema(
    store: &crate::objstore::Store,
    sg: &crate::commit::SourceGroup,
) -> fg_model::Result<Option<arrow_schema::SchemaRef>> {
    if let Some(em) = sg.ext_meta.as_deref().filter(|s| !s.is_empty()) {
        if let Some(m) = crate::ext_parquet::parse_ext_str(em) {
            return crate::ext_parquet::table_schema(&m).map(Some);
        }
        return Ok(read_group_or_ext(store, sg.seq, sg.group, Some(em), None)
            .await?
            .first()
            .map(|b| b.schema()));
    }
    match crate::store::read_group_schema(store, sg.group).await {
        Ok(sc) => Ok(Some(sc)),
        Err(fg_model::Error::NotFound(_)) => Ok(None),
        Err(e) => Err(e),
    }
}
