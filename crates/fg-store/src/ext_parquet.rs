//! Zero-copy external Parquet roots: local files/dirs/globs, `s3://`, `https://`, and `hf://`.

use crate::{Ctx, objstore::store_error};

const ADDR: &str = "_rowaddr";
use arrow_array::{ArrayRef, RecordBatch, StringArray, UInt32Array, UInt64Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use fg_model::ids::{Domain, FileId, Key, Pos, RowAddr, pos_type};
use fg_model::{Error, Result, record::File};
use futures::stream::{self, BoxStream, StreamExt};
use futures::{TryStreamExt, future::try_join_all};
use lance::deps::datafusion::arrow::compute::{cast, take_record_batch};
use lance::deps::datafusion::error::{DataFusionError, Result as DfResult};
use object_store::{Error as ObjErr, GetOptions, ObjectStore, ObjectStoreExt, path::Path as ObjPath};
use parquet::arrow::{ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder};
use parquet::errors::{ParquetError as PqErr, Result as PqRes};
use parquet::file::reader::{ChunkReader, Length};
use reqwest::header;
use serde_json::{Value, from_str};
use std::path::{Path, PathBuf};
use std::{io::Cursor, sync::Arc, time::UNIX_EPOCH};

type ShardMeta = (ExtMeta, u64, u64);
type PqBuilder<T> = ParquetRecordBatchReaderBuilder<T>;
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExtMeta {
    pub uri: String,
    pub etag: String,
    pub schema_json: String,
    #[serde(default)]
    pub size: u64,
    #[serde(default)]
    pub mtime: i64,
    #[serde(default)]
    pub footer_hash: String,
    #[serde(default)]
    pub group_hash: String,
}
pub fn encode_ext(meta: &ExtMeta) -> String {
    serde_json::json!({ "ext_parquet": meta }).to_string()
}
pub fn parse_ext_str(extra: &str) -> Option<ExtMeta> {
    let v: Value = extra.contains("ext_parquet").then(|| from_str(extra).ok())??;
    serde_json::from_value(v.get("ext_parquet")?.clone()).ok()
}
pub fn parse_ext(file: &File) -> Option<ExtMeta> {
    parse_ext_str(&file.extra)
}
pub fn is_external(file: &File) -> bool {
    parse_ext(file).is_some()
}
pub fn table_schema(meta: &ExtMeta) -> Result<SchemaRef> {
    let raw: Schema =
        from_str(&meta.schema_json).map_err(|e| Error::Corrupt(format!("external parquet schema: {e}")))?;
    let synth = [("_id", DataType::Utf8), ("_pos", pos_type())].into_iter();
    let synth = synth.filter(|(n, _)| raw.index_of(n).is_err()).map(|(n, t)| Field::new(n, t, false));
    Ok(Arc::new(Schema::new(synth.chain(raw.fields().iter().map(|x| (**x).clone())).collect::<Vec<_>>())))
}
fn inv(e: impl std::fmt::Display) -> Error {
    Error::Invalid(e.to_string())
}
fn pq_ext(e: impl std::error::Error + Send + Sync + 'static) -> PqErr {
    PqErr::External(Box::new(e))
}
async fn open_reader<T: ChunkReader + 'static>(r: T, uri: &str) -> Result<PqBuilder<T>> {
    let b = tokio::task::spawn_blocking(move || PqBuilder::try_new(r)).await.ctx("parquet task")?;
    b.map_err(|e| inv(format!("parquet footer {uri}: {e}")))
}
fn finish_meta<T: ChunkReader>(b: &PqBuilder<T>, uri: String, m: (String, u64, i64)) -> Result<ShardMeta> {
    let rows = b.metadata().file_metadata().num_rows().max(0) as u64;
    let schema_json = serde_json::to_string(b.schema().as_ref()).ctx("encode schema")?;
    let fk = Key::derive(Domain::Group, &[schema_json.as_bytes(), &rows.to_le_bytes()]);
    let group_hash = fg_logic::value_edge::parquet_group_hash(&uri, &m.0, m.1, m.2, 0, fk).to_string();
    let (etag, size, mtime, footer_hash) = (m.0, m.1, m.2, fk.to_string());
    Ok((ExtMeta { uri, etag, schema_json, size, mtime, footer_hash, group_hash }, rows, size))
}
async fn probe_remote(s: RemoteSrc, uri: String, t: (String, Option<String>, u64, i64)) -> Result<ShardMeta> {
    finish_meta(&open_reader(RemoteReader { src: s, len: t.2, etag: t.1 }, &uri).await?, uri, (t.0, t.2, t.3))
}
#[derive(Clone)]
enum RemoteSrc {
    Http { url: String, token: Option<String>, client: reqwest::Client },
    S3 { store: Arc<dyn ObjectStore>, path: ObjPath },
}
#[derive(Clone)]
struct RemoteReader {
    src: RemoteSrc,
    len: u64,
    etag: Option<String>,
}
impl Length for RemoteReader {
    fn len(&self) -> u64 {
        self.len
    }
}
impl ChunkReader for RemoteReader {
    type T = Cursor<Bytes>;
    fn get_read(&self, start: u64) -> PqRes<Self::T> {
        Ok(Cursor::new(self.get_bytes(start, self.len.saturating_sub(start) as usize)?))
    }
    fn get_bytes(&self, start: u64, length: usize) -> PqRes<Bytes> {
        if length == 0 {
            return Ok(Bytes::new());
        }
        let (src, etag, end_ex) = (self.src.clone(), self.etag.clone(), start.saturating_add(length as u64));
        let em = |s| PqErr::General(format!("external parquet mutated {s}"));
        let fut = async move {
            match src {
                RemoteSrc::Http { url, token: tok, client: c } => {
                    let q = c.get(&url).header("Range", format!("bytes={start}-{}", end_ex - 1));
                    let q = etag.into_iter().fold(q, |r, t| r.header(header::IF_MATCH, format!("\"{t}\"")));
                    let r = tok.into_iter().fold(q, |r, t| r.bearer_auth(t)).send().await.map_err(pq_ext)?;
                    match r.status() {
                        s if s.as_u16() == 412 => Err(em(format!("(HTTP 412 If-Match failed) for {url}"))),
                        s if !s.is_success() => Err(PqErr::General(format!("HTTP {s} reading {url}"))),
                        _ => r.bytes().await.map_err(pq_ext),
                    }
                }
                RemoteSrc::S3 { store, path } => {
                    let mut o = GetOptions::new().with_range(Some(start..end_ex));
                    o.if_match = etag;
                    let r = store.get_opts(&path, o).await.map_err(|e| match e {
                        ObjErr::Precondition { .. } => em(format!("(If-Match failed) for {path}")),
                        e => pq_ext(e),
                    })?;
                    r.bytes().await.map_err(pq_ext)
                }
            }
        };
        tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(fut))
    }
}
fn connect_s3(spec: &str) -> Result<(Arc<dyn ObjectStore>, String, String)> {
    let u = url::Url::parse(spec).map_err(inv)?;
    let bkt =
        u.host_str().filter(|h| !h.is_empty()).ok_or_else(|| inv(format!("missing bucket in {spec}")))?;
    let root = url::Url::parse(&format!("s3://{bkt}")).map_err(inv)?;
    let env = std::env::vars().filter(|(k, _)| k.starts_with("AWS_")).map(|(k, v)| (k.to_lowercase(), v));
    Ok((crate::objstore::s3(&root, env)?.into(), bkt.to_owned(), u.path().trim_start_matches('/').to_owned()))
}
async fn probe_s3_obj(s: Arc<dyn ObjectStore>, bkt: &str, m: object_store::ObjectMeta) -> Result<ShardMeta> {
    let tag = m.e_tag.as_deref().filter(|x| !x.is_empty()).map(str::to_owned);
    let etag = tag.as_deref().map_or_else(|| format!("size:{}", m.size), |x| x.trim_matches('"').into());
    let uri = format!("s3://{bkt}/{}", m.location.as_ref());
    let mt = m.last_modified.timestamp_nanos_opt().unwrap_or(0);
    probe_remote(RemoteSrc::S3 { store: s, path: m.location }, uri, (etag, tag, m.size, mt)).await
}
async fn probe_s3(spec: &str) -> Result<Vec<ShardMeta>> {
    let (store, bucket, key) = connect_s3(spec)?;
    let metas = if key.ends_with(".parquet") && !key.contains(['*', '?']) {
        vec![store.head(&ObjPath::from(key.as_str())).await.map_err(store_error)?]
    } else {
        let (dir, glob, _) = parse_hf_glob(&key);
        let pfx = (!dir.is_empty()).then(|| ObjPath::from(dir.as_str()));
        let mut ms: Vec<_> = store.list(pfx.as_ref()).try_collect().await.map_err(store_error)?;
        ms.retain(|m| {
            let p = m.location.as_ref();
            p.ends_with(".parquet") && glob.as_deref().is_none_or(|g| glob_match(g, p))
        });
        ms.sort_by(|a, b| a.location.cmp(&b.location));
        ms
    };
    if metas.is_empty() {
        return Err(Error::NotFound(format!("no .parquet objects matched '{spec}'")));
    }
    try_join_all(metas.into_iter().map(|m| probe_s3_obj(store.clone(), &bucket, m))).await
}
pub(crate) fn is_hf_url(raw: &str) -> bool {
    let Ok(u) = url::Url::parse(raw) else { return false };
    let h = u.host_str().unwrap_or("").to_ascii_lowercase();
    u.scheme() == "https" && (h == "huggingface.co" || h.ends_with(".huggingface.co"))
}
fn hf_token_for(url: &str) -> Option<String> {
    is_hf_url(url).then(|| std::env::var("HF_TOKEN").ok().filter(|s| !s.is_empty())).flatten()
}
async fn http_head(c: &reqwest::Client, url: &str, tok: Option<&str>) -> Result<(String, u64)> {
    let r = tok.map_or_else(|| c.head(url), |t| c.head(url).bearer_auth(t)).send().await.ctx("HEAD")?;
    if !r.status().is_success() {
        return Err(Error::NotFound(format!("HEAD {url}: HTTP {}", r.status())));
    }
    let h = |k| r.headers().get(k).and_then(|v| v.to_str().ok());
    let sz = h(header::CONTENT_LENGTH).and_then(|s| s.parse().ok());
    let sz = sz.ok_or_else(|| inv(format!("HEAD {url}: missing Content-Length")))?;
    Ok((h(header::ETAG).map_or_else(|| format!("size:{sz}"), |s| s.trim_matches('"').into()), sz))
}
fn parse_hf_parts(rest: &str) -> Option<(&'static str, &'static str, &str, &str, &str, &str)> {
    let (k, pre, after) = match rest.split_once('/') {
        Some(("datasets", a)) => ("datasets", "datasets/", a),
        Some(("spaces", a)) => ("spaces", "spaces/", a),
        _ => ("models", "", rest),
    };
    let mut p = after.splitn(3, '/');
    let (org, rr, sub) = (p.next()?, p.next()?, p.next().unwrap_or(""));
    let (repo, rev) = rr.split_once('@').unwrap_or((rr, "main"));
    (!org.is_empty() && !repo.is_empty() && !rev.is_empty()).then_some((k, pre, org, repo, rev, sub))
}
/// Normalizes `hf://` Parquet URIs into HTTPS HuggingFace `resolve` URLs; other URIs pass through unchanged.
pub fn normalize_parquet_uri(uri: &str) -> String {
    match uri.strip_prefix("hf://").and_then(parse_hf_parts).filter(|p| !p.5.is_empty()) {
        Some((_, a, o, r, v, p)) => format!("https://huggingface.co/{a}{o}/{r}/resolve/{v}/{p}"),
        None => uri.to_owned(),
    }
}
/// Probes a local path/dir/glob, `s3://`, `https://`, or `hf://` source reading ONLY Parquet footers.
pub async fn probe_source(spec: &str) -> Result<Vec<ShardMeta>> {
    let norm = normalize_parquet_uri(spec);
    if let Some(r) = spec.strip_prefix("hf://")
        && (!r.ends_with(".parquet") || r.contains('*') || norm.starts_with("hf://"))
    {
        return probe_hf(r).await;
    }
    if norm.starts_with("https://") || norm.starts_with("http://") {
        return Ok(vec![probe_http_file(norm, None).await?]);
    }
    if norm.starts_with("s3://") {
        return probe_s3(&norm).await;
    }
    let local = norm.strip_prefix("file://").unwrap_or(&norm);
    let (dir, pat) = match local.rsplit_once('/').filter(|(_, p)| p.contains('*')) {
        Some((d, p)) => (if d.is_empty() { "." } else { d }, p),
        None if Path::new(local).is_dir() => (local, "*.parquet"),
        _ => ("", ""),
    };
    let mut paths: Vec<PathBuf> = if !pat.is_empty() {
        let ok = |p: &PathBuf| {
            p.is_file() && p.file_name().and_then(|s| s.to_str()).is_some_and(|n| glob_match(pat, n))
        };
        std::fs::read_dir(dir).map_err(inv)?.filter_map(|e| e.ok().map(|e| e.path())).filter(ok).collect()
    } else {
        Path::new(local).is_file().then(|| PathBuf::from(local)).into_iter().collect()
    };
    if paths.is_empty() {
        return Err(Error::NotFound(format!("no parquet files matched '{spec}'")));
    }
    paths.sort();
    let mut out = Vec::with_capacity(paths.len());
    for p in paths {
        let m = std::fs::metadata(&p).map_err(inv)?;
        let mt = m.modified().ok().map_or(0, |t| t.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos()));
        let b = PqBuilder::try_new(std::fs::File::open(&p).map_err(inv)?).map_err(inv)?;
        let uri = std::fs::canonicalize(&p).unwrap_or(p).display().to_string();
        out.push(finish_meta(&b, uri, (format!("{}:{mt}", m.len()), m.len(), mt as i64))?);
    }
    Ok(out)
}
async fn probe_http_file(url: String, known: Option<(String, u64)>) -> Result<ShardMeta> {
    let (c, tok) = (reqwest::Client::new(), hf_token_for(&url));
    let (etag, size) = if let Some(p) = known { p } else { http_head(&c, &url, tok.as_deref()).await? };
    let tag = (!etag.is_empty() && !etag.starts_with("size:")).then(|| etag.clone());
    probe_remote(RemoteSrc::Http { url: url.clone(), token: tok, client: c }, url, (etag, tag, size, 0)).await
}
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct HfTreeQuery {
    pub api_url: String,
    pub resolve_base: String,
    pub glob: Option<String>,
}
pub(crate) fn parse_hf_tree_query(rest: &str) -> Result<HfTreeQuery> {
    let (k, pre, org, repo, rev, sub) =
        parse_hf_parts(rest).ok_or_else(|| inv(format!("invalid hf:// URI: hf://{rest}")))?;
    let (dir, glob, rec) = parse_hf_glob(sub);
    let suf = if dir.is_empty() { String::new() } else { format!("/{dir}") };
    let q = if rec { "?recursive=true" } else { "" };
    let api_url = format!("https://huggingface.co/api/{k}/{org}/{repo}/tree/{rev}{suf}{q}");
    let resolve_base = format!("https://huggingface.co/{pre}{org}/{repo}/resolve/{rev}");
    Ok(HfTreeQuery { api_url, resolve_base, glob })
}
fn parse_hf_glob(subpath: &str) -> (String, Option<String>, bool) {
    let c = subpath.trim_matches('/');
    let s: Vec<_> = c.split('/').collect();
    match s.iter().position(|x| x.contains(['*', '?'])) {
        Some(w) => (s[..w].join("/"), Some(c.to_owned()), s.iter().any(|x| x.contains("**"))),
        None => (c.to_owned(), None, false),
    }
}
pub(crate) fn glob_match(pattern: &str, path: &str) -> bool {
    fn m<T>(p: &[T], t: &[T], star: fn(&T) -> bool, eq: fn(&T, &T) -> bool) -> bool {
        match (p.split_first(), t.split_first()) {
            (None, None) => true,
            (Some((a, r)), _) if star(a) => m(r, t, star, eq) || (!t.is_empty() && m(p, &t[1..], star, eq)),
            (Some((a, r)), Some((b, u))) if eq(a, b) => m(r, u, star, eq),
            _ => false,
        }
    }
    fn s(x: &str) -> Vec<&str> {
        x.trim_matches('/').split('/').filter(|v| !v.is_empty()).collect()
    }
    let wc = |a: &&str, b: &&str| m(a.as_bytes(), b.as_bytes(), |&c| c == b'*', |&c, &x| c == b'?' || c == x);
    m(&s(pattern), &s(path), |&s| s == "**", wc)
}
async fn probe_hf(rest: &str) -> Result<Vec<ShardMeta>> {
    let q = parse_hf_tree_query(rest)?;
    let (u, c) = (&q.api_url, reqwest::Client::new());
    let r = hf_token_for(u).into_iter().fold(c.get(u), |r, t| r.bearer_auth(t)).send().await.ctx("HF API")?;
    if !r.status().is_success() {
        return Err(Error::NotFound(format!("HF API {}: HTTP {}", q.api_url, r.status())));
    }
    let items: Vec<Value> = serde_json::from_slice(&r.bytes().await.ctx("HF body")?).ctx("HF JSON")?;
    let mut futs = Vec::new();
    for it in items {
        let Some(p) = it["path"].as_str() else { continue };
        let skip = it["type"].as_str().is_some_and(|t| t != "file") || !p.ends_with(".parquet");
        if skip || q.glob.as_deref().is_some_and(|g| !glob_match(g, p)) {
            continue;
        }
        let tag = it["lfs"]["oid"].as_str().or(it["oid"].as_str()).unwrap_or("");
        let sz = it["size"].as_u64().unwrap_or(0);
        let known = (!tag.is_empty() && sz > 0).then(|| (tag.to_owned(), sz));
        futs.push(probe_http_file(format!("{}/{p}", q.resolve_base), known));
    }
    if futs.is_empty() {
        return Err(Error::NotFound(format!("no .parquet shards found at hf://{rest}")));
    }
    try_join_all(futs).await
}
/// Streams projected columns from an external Parquet shard, synthesizing `_id`, `_pos`, and `_rowaddr`.
pub async fn stream_shard(
    meta: ExtMeta,
    fid: FileId,
    proj: Vec<String>,
    filter: Option<Vec<u32>>,
) -> Result<BoxStream<'static, DfResult<RecordBatch>>> {
    let uri = normalize_parquet_uri(&meta.uri);
    let sz = meta.etag.strip_prefix("size:").and_then(|s| s.parse::<u64>().ok()).filter(|&n| n > 0);
    let (src, len) = if uri.starts_with("s3://") {
        let (store, _, key) = connect_s3(&uri)?;
        let path = ObjPath::from(key.as_str());
        let len = if let Some(n) = sz { n } else { store.head(&path).await.map_err(store_error)?.size };
        (RemoteSrc::S3 { store, path }, len)
    } else if uri.starts_with("https://") || uri.starts_with("http://") {
        let (client, token) = (reqwest::Client::new(), hf_token_for(&uri));
        let len = if let Some(n) = sz { n } else { http_head(&client, &uri, token.as_deref()).await?.1 };
        (RemoteSrc::Http { url: uri.clone(), token, client }, len)
    } else {
        let f = std::fs::File::open(&uri)
            .map_err(|e| Error::NotFound(format!("open external parquet {uri}: {e}")))?;
        return spawn_shard(PqBuilder::try_new(f).ctx("read external parquet")?, (fid, proj, filter));
    };
    let etag = (!meta.etag.is_empty() && !meta.etag.starts_with("size:")).then_some(meta.etag);
    spawn_shard(open_reader(RemoteReader { src, len, etag }, &uri).await?, (fid, proj, filter))
}
fn spawn_shard<T: ChunkReader + 'static>(
    builder: PqBuilder<T>,
    (fid, proj, filter): (FileId, Vec<String>, Option<Vec<u32>>),
) -> Result<BoxStream<'static, DfResult<RecordBatch>>> {
    let sc = builder.schema().clone();
    let uid = (sc.index_of("_id").is_err() && sc.index_of("id").is_ok()).then_some("id");
    let idxs = proj.iter().filter_map(|n| sc.index_of(if n == "_id" { uid.unwrap_or(n) } else { n }).ok());
    let mask = ProjectionMask::roots(builder.parquet_schema(), idxs);
    let reader = builder.with_projection(mask).build().ctx("build parquet reader")?;
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    tokio::task::spawn_blocking(move || {
        let run = || -> Result<()> {
            let mut off = 0u32;
            for batch in reader {
                let b = batch.ctx("parquet batch")?;
                let (n, cur) = (b.num_rows(), off);
                off += n as u32;
                let mut cols = Vec::with_capacity(proj.len() + 1);
                let id = |i| format!("ext_{}_{}", fid.0, cur + i as u32);
                let pos = |i| Pos(vec![fid.0 as i64, (cur as usize + i) as i64]);
                for name in &proj {
                    let col: ArrayRef = match (b.column_by_name(name), name.as_str()) {
                        (Some(c), _) => c.clone(),
                        (None, "_id") => match uid.and_then(|u| b.column_by_name(u)) {
                            Some(c) => cast(c, &DataType::Utf8)?,
                            None => Arc::new(StringArray::from_iter_values((0..n).map(id))),
                        },
                        (None, "_pos") => Arc::new(Pos::to_arrow(&(0..n).map(pos).collect::<Vec<_>>())),
                        _ => continue,
                    };
                    cols.push((name.clone(), col));
                }
                let addrs: Vec<_> = (0..n).map(|i| u64::from(RowAddr::new(fid, cur + i as u32))).collect();
                cols.push((ADDR.into(), Arc::new(UInt64Array::from(addrs))));
                let full = RecordBatch::try_from_iter(cols)?;
                let out = if let Some(w) = filter.as_deref() {
                    let idx: Vec<_> = (0..n as u32).filter(|i| w.binary_search(&(cur + i)).is_ok()).collect();
                    (!idx.is_empty())
                        .then(|| take_record_batch(&full, &UInt32Array::from(idx)))
                        .transpose()?
                } else {
                    (n > 0).then_some(full)
                };
                if out.is_some_and(|o| tx.blocking_send(Ok(o)).is_err()) {
                    break;
                }
            }
            Ok(())
        };
        if let Err(e) = run() {
            let _ = tx.blocking_send(Err(DataFusionError::External(Box::new(e))));
        }
    });
    Ok(stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|x| (x, rx)) }).boxed())
}
#[cfg(test)]
#[path = "tests/ext_parquet.rs"]
mod tests;
