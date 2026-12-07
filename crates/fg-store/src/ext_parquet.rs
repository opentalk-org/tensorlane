//! Zero-copy external Parquet roots: local files/dirs/globs, `s3://`, `https://`, and `hf://`.

use crate::Ctx;
use crate::objstore::store_error;
use crate::overlay::ADDR;
use arrow_array::{ArrayRef, RecordBatch, StringArray, UInt32Array, UInt64Array, cast::AsArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use fg_model::ids::{FileId, Pos, RowAddr, pos_type};
use fg_model::record::File;
use fg_model::{Error, Result};
use futures::TryStreamExt;
use futures::stream::{self, BoxStream, StreamExt};
use lance::deps::datafusion::arrow::compute::{cast, take_record_batch};
use lance::deps::datafusion::error::{DataFusionError, Result as DfResult};
use object_store::{GetOptions, ObjectStore, ObjectStoreExt, path::Path as ObjPath};
use parquet::arrow::{ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder};
use parquet::errors::{ParquetError as PqErr, Result as PqRes};
use parquet::file::reader::{ChunkReader, Length};
use serde::{Deserialize, Serialize};
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

type ShardMeta = (ExtMeta, u64, u64);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtMeta {
    pub uri: String,
    pub etag: String,
    pub schema_json: String,
}
#[derive(Serialize, Deserialize)]
struct ExtraWrap {
    ext_parquet: ExtMeta,
}
pub fn encode_ext(meta: &ExtMeta) -> String {
    serde_json::to_string(&ExtraWrap { ext_parquet: meta.clone() }).unwrap_or_default()
}
pub fn parse_ext(file: &File) -> Option<ExtMeta> {
    if file.extra.is_empty() || !file.extra.contains("ext_parquet") {
        return None;
    }
    serde_json::from_str::<ExtraWrap>(&file.extra).ok().map(|w| w.ext_parquet)
}
pub fn is_external(file: &File) -> bool {
    parse_ext(file).is_some()
}
pub fn table_schema(meta: &ExtMeta) -> Result<SchemaRef> {
    let raw: Schema = serde_json::from_str(&meta.schema_json)
        .map_err(|e| Error::Corrupt(format!("external parquet schema: {e}")))?;
    let mut fields = Vec::with_capacity(raw.fields().len() + 2);
    if raw.index_of("_id").is_err() {
        fields.push(Field::new("_id", DataType::Utf8, false));
    }
    if raw.index_of("_pos").is_err() {
        fields.push(Field::new("_pos", pos_type(), false));
    }
    fields.extend(raw.fields().iter().map(|f| f.as_ref().clone()));
    Ok(Arc::new(Schema::new(fields)))
}

fn inv(e: impl std::fmt::Display) -> Error {
    Error::Invalid(e.to_string())
}
fn if_match_tag(etag: &str) -> Option<String> {
    (!etag.is_empty() && !etag.starts_with("size:")).then(|| etag.to_owned())
}
async fn open_reader<T: ChunkReader + 'static>(
    r: T,
    uri: &str,
) -> Result<ParquetRecordBatchReaderBuilder<T>> {
    tokio::task::spawn_blocking(move || ParquetRecordBatchReaderBuilder::try_new(r))
        .await
        .ctx("parquet task")?
        .map_err(|e| Error::Invalid(format!("parquet footer {uri}: {e}")))
}
fn finish_meta<T: ChunkReader>(
    b: &ParquetRecordBatchReaderBuilder<T>,
    uri: String,
    etag: String,
    size: u64,
) -> Result<ShardMeta> {
    let rows = b.metadata().file_metadata().num_rows().max(0) as u64;
    let schema_json = serde_json::to_string(b.schema().as_ref()).ctx("encode schema")?;
    Ok((ExtMeta { uri, etag, schema_json }, rows, size))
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
        let fut = async move {
            match src {
                RemoteSrc::Http { url, token, client } => {
                    let mut req = client.get(&url).header("Range", format!("bytes={start}-{}", end_ex - 1));
                    if let Some(tag) = etag {
                        req = req.header(reqwest::header::IF_MATCH, format!("\"{tag}\""));
                    }
                    if let Some(t) = token {
                        req = req.bearer_auth(t);
                    }
                    let resp = req.send().await.map_err(|e| PqErr::External(Box::new(e)))?;
                    if resp.status() == reqwest::StatusCode::PRECONDITION_FAILED {
                        let m = format!("external parquet mutated (HTTP 412 If-Match failed) for {url}");
                        return Err(PqErr::General(m));
                    }
                    if !resp.status().is_success() {
                        return Err(PqErr::General(format!("HTTP {} reading {url}", resp.status())));
                    }
                    resp.bytes().await.map_err(|e| PqErr::External(Box::new(e)))
                }
                RemoteSrc::S3 { store, path } => {
                    let mut opts = GetOptions::new().with_range(Some(start..end_ex));
                    opts.if_match = etag;
                    let res = store.get_opts(&path, opts).await.map_err(|e| match e {
                        object_store::Error::Precondition { .. } => {
                            PqErr::General(format!("external parquet mutated (If-Match failed) for {path}"))
                        }
                        other => PqErr::External(Box::new(other)),
                    })?;
                    res.bytes().await.map_err(|e| PqErr::External(Box::new(e)))
                }
            }
        };
        tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(fut))
    }
}

fn connect_s3(spec: &str) -> Result<(Arc<dyn ObjectStore>, String, String)> {
    let u = url::Url::parse(spec).map_err(inv)?;
    let bucket = u
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| inv(format!("missing bucket in {spec}")))?
        .to_owned();
    let key = u.path().trim_start_matches('/').to_owned();
    let root = url::Url::parse(&format!("s3://{bucket}")).map_err(inv)?;
    let env = std::env::vars().filter(|(k, _)| k.starts_with("AWS_")).map(|(k, v)| (k.to_lowercase(), v));
    Ok((crate::stage::s3(&root, env)?.into(), bucket, key))
}
async fn probe_s3_obj(s: Arc<dyn ObjectStore>, bkt: &str, m: object_store::ObjectMeta) -> Result<ShardMeta> {
    let if_match = m.e_tag.clone().filter(|x| !x.is_empty());
    let clean = m.e_tag.map(|x| x.trim_matches('"').to_owned()).filter(|x| !x.is_empty());
    let (etag, uri) =
        (clean.unwrap_or_else(|| format!("size:{}", m.size)), format!("s3://{bkt}/{}", m.location.as_ref()));
    let r = RemoteReader { src: RemoteSrc::S3 { store: s, path: m.location }, len: m.size, etag: if_match };
    finish_meta(&open_reader(r, &uri).await?, uri, etag, m.size)
}
async fn probe_s3(spec: &str) -> Result<Vec<ShardMeta>> {
    let (store, bucket, key) = connect_s3(spec)?;
    if key.ends_with(".parquet") && !key.contains('*') && !key.contains('?') {
        let m = store.head(&ObjPath::from(key.as_str())).await.map_err(store_error)?;
        return Ok(vec![probe_s3_obj(store, &bucket, m).await?]);
    }
    let (dir, glob, _) = parse_hf_glob(&key);
    let prefix = (!dir.is_empty()).then(|| ObjPath::from(dir.as_str()));
    let mut metas: Vec<_> = store.list(prefix.as_ref()).try_collect().await.map_err(store_error)?;
    metas.retain(|m| {
        let p = m.location.as_ref();
        p.ends_with(".parquet") && glob.as_deref().is_none_or(|g| glob_match(g, p))
    });
    metas.sort_by(|a, b| a.location.cmp(&b.location));
    if metas.is_empty() {
        return Err(Error::NotFound(format!("no .parquet objects matched '{spec}'")));
    }
    let mut out = Vec::with_capacity(metas.len());
    for m in metas {
        out.push(probe_s3_obj(store.clone(), &bucket, m).await?);
    }
    Ok(out)
}

fn http_client() -> Result<reqwest::Client> {
    reqwest::Client::builder().build().ctx("http client")
}
pub(crate) fn is_hf_url(raw: &str) -> bool {
    let Ok(u) = url::Url::parse(raw) else { return false };
    u.scheme() == "https"
        && matches!(u.host_str(), Some(h) if h.eq_ignore_ascii_case("huggingface.co")
            || h.to_ascii_lowercase().ends_with(".huggingface.co"))
}
fn hf_token_for(url: &str) -> Option<String> {
    is_hf_url(url).then(|| std::env::var("HF_TOKEN").ok().filter(|s| !s.is_empty())).flatten()
}
async fn http_head(client: &reqwest::Client, url: &str, token: Option<&str>) -> Result<(String, u64)> {
    let mut req = client.head(url);
    if let Some(t) = token {
        req = req.bearer_auth(t);
    }
    let resp = req.send().await.ctx("HEAD")?;
    if !resp.status().is_success() {
        return Err(Error::NotFound(format!("HEAD {url}: HTTP {}", resp.status())));
    }
    let hdr = |k| resp.headers().get(k).and_then(|v| v.to_str().ok());
    let size = hdr(reqwest::header::CONTENT_LENGTH)
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or_else(|| inv(format!("HEAD {url}: missing Content-Length")))?;
    let etag =
        hdr(reqwest::header::ETAG).map_or_else(|| format!("size:{size}"), |s| s.trim_matches('"').to_owned());
    Ok((etag, size))
}

/// Normalizes `hf://` Parquet URIs into HTTPS HuggingFace `resolve` URLs; other URIs pass through unchanged.
pub fn normalize_parquet_uri(uri: &str) -> String {
    let Some(rest) = uri.strip_prefix("hf://") else { return uri.to_owned() };
    let (prefix, after) = rest.strip_prefix("datasets/").map_or(("", rest), |a| ("datasets/", a));
    let mut parts = after.splitn(3, '/');
    let (Some(org), Some(rr), Some(path)) = (parts.next(), parts.next(), parts.next()) else {
        return uri.to_owned();
    };
    let (repo, rev) = rr.split_once('@').unwrap_or((rr, "main"));
    if org.is_empty() || repo.is_empty() || rev.is_empty() || path.is_empty() {
        return uri.to_owned();
    }
    format!("https://huggingface.co/{prefix}{org}/{repo}/resolve/{rev}/{path}")
}

/// Probes a local path/dir/glob, `s3://`, `https://`, or `hf://` source reading ONLY Parquet footers.
pub async fn probe_source(spec: &str) -> Result<Vec<ShardMeta>> {
    if let Some(rest) = spec.strip_prefix("hf://") {
        if rest.ends_with(".parquet") && !rest.contains('*') {
            let url = normalize_parquet_uri(spec);
            if url.starts_with("https://") {
                return probe_http_file(&url, None).await.map(|x| vec![x]);
            }
        }
        return probe_hf(rest).await;
    }
    if spec.starts_with("https://") || spec.starts_with("http://") {
        return probe_http_file(spec, None).await.map(|x| vec![x]);
    }
    if spec.starts_with("s3://") {
        return probe_s3(spec).await;
    }
    let paths = list_local_parquet(spec.strip_prefix("file://").unwrap_or(spec))?;
    if paths.is_empty() {
        return Err(Error::NotFound(format!("no parquet files matched '{spec}'")));
    }
    let mut out = Vec::with_capacity(paths.len());
    for p in paths {
        let meta = std::fs::metadata(&p).map_err(inv)?;
        let mtime =
            meta.modified().ok().and_then(|t| t.duration_since(UNIX_EPOCH).ok()).map_or(0, |d| d.as_nanos());
        let b =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&p).map_err(inv)?).map_err(inv)?;
        let uri = std::fs::canonicalize(&p).unwrap_or(p).display().to_string();
        out.push(finish_meta(&b, uri, format!("{}:{mtime}", meta.len()), meta.len())?);
    }
    Ok(out)
}
fn list_local_parquet(spec: &str) -> Result<Vec<PathBuf>> {
    let (dir, pre, suf) = match spec.rsplit_once('/').filter(|(_, p)| p.contains('*')) {
        Some((d, pat)) => {
            let (pre, suf) = pat.split_once('*').unwrap_or(("", ""));
            (Path::new(if d.is_empty() { "." } else { d }), pre, suf)
        }
        None => {
            let p = Path::new(spec);
            if p.is_file() {
                return Ok(vec![p.to_path_buf()]);
            }
            if !p.is_dir() {
                return Ok(vec![]);
            }
            (p, "", ".parquet")
        }
    };
    let mut out: Vec<PathBuf> = std::fs::read_dir(dir)
        .map_err(inv)?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|fp| {
            let n = fp.file_name().and_then(|s| s.to_str()).unwrap_or("");
            fp.is_file() && n.starts_with(pre) && n.ends_with(suf)
        })
        .collect();
    out.sort();
    Ok(out)
}
async fn probe_http_file(url: &str, known: Option<(String, u64)>) -> Result<ShardMeta> {
    let (client, token) = (http_client()?, hf_token_for(url));
    let (etag, size) = match known {
        Some(pair) => pair,
        None => http_head(&client, url, token.as_deref()).await?,
    };
    let src = RemoteSrc::Http { url: url.to_owned(), token, client };
    let r = RemoteReader { src, len: size, etag: if_match_tag(&etag) };
    finish_meta(&open_reader(r, url).await?, url.to_owned(), etag, size)
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct HfTreeQuery {
    pub api_url: String,
    pub resolve_base: String,
    pub glob: Option<String>,
}
pub(crate) fn parse_hf_tree_query(rest: &str) -> Result<HfTreeQuery> {
    let (kind, pre, after) = rest
        .strip_prefix("datasets/")
        .map(|a| ("datasets", "datasets/", a))
        .or_else(|| rest.strip_prefix("spaces/").map(|a| ("spaces", "spaces/", a)))
        .unwrap_or(("models", "", rest));
    let parts: Vec<&str> = after.splitn(3, '/').collect();
    if parts.len() < 2 || parts[0].is_empty() || parts[1].is_empty() {
        return Err(inv(format!("invalid hf:// URI: hf://{rest}")));
    }
    let (org, (repo, rev)) = (parts[0], parts[1].split_once('@').unwrap_or((parts[1], "main")));
    if repo.is_empty() || rev.is_empty() {
        return Err(inv(format!("invalid hf:// URI: hf://{rest}")));
    }
    let (dir, glob, rec) = parse_hf_glob(parts.get(2).copied().unwrap_or(""));
    let suf = if dir.is_empty() { String::new() } else { format!("/{dir}") };
    let q = if rec { "?recursive=true" } else { "" };
    let api_url = format!("https://huggingface.co/api/{kind}/{org}/{repo}/tree/{rev}{suf}{q}");
    let resolve_base = format!("https://huggingface.co/{pre}{org}/{repo}/resolve/{rev}");
    Ok(HfTreeQuery { api_url, resolve_base, glob })
}
fn parse_hf_glob(subpath: &str) -> (String, Option<String>, bool) {
    let clean = subpath.trim_matches('/');
    if clean.is_empty() || (!clean.contains('*') && !clean.contains('?')) {
        return (clean.to_owned(), None, false);
    }
    let segs: Vec<&str> = clean.split('/').collect();
    let first_wild = segs.iter().position(|s| s.contains('*') || s.contains('?')).unwrap_or(0);
    (segs[..first_wild].join("/"), Some(clean.to_owned()), segs.iter().any(|s| s.contains("**")))
}
pub(crate) fn glob_match(pattern: &str, path: &str) -> bool {
    fn split(s: &str) -> Vec<&str> {
        s.trim_matches('/').split('/').filter(|x| !x.is_empty()).collect()
    }
    seg_match(&split(pattern), &split(path))
}
fn seg_match(pat: &[&str], path: &[&str]) -> bool {
    let Some((&first, rest)) = pat.split_first() else { return path.is_empty() };
    if first == "**" {
        return seg_match(rest, path) || (!path.is_empty() && seg_match(pat, &path[1..]));
    }
    let Some((&head, tail)) = path.split_first() else { return false };
    wildcard_match(first, head) && seg_match(rest, tail)
}
fn wildcard_match(pat: &str, text: &str) -> bool {
    let ((p, t), (mut pi, mut ti), (mut star, mut mti)) =
        ((pat.as_bytes(), text.as_bytes()), (0, 0), (None, 0));
    while ti < t.len() {
        if pi < p.len() && (p[pi] == b'?' || p[pi] == t[ti]) {
            (pi, ti) = (pi + 1, ti + 1);
        } else if pi < p.len() && p[pi] == b'*' {
            (star, pi, mti) = (Some(pi), pi + 1, ti);
        } else if let Some(s) = star {
            (pi, mti, ti) = (s + 1, mti + 1, mti + 1);
        } else {
            return false;
        }
    }
    p[pi..].iter().all(|&b| b == b'*')
}
async fn probe_hf(rest: &str) -> Result<Vec<ShardMeta>> {
    let q = parse_hf_tree_query(rest)?;
    let mut req = http_client()?.get(&q.api_url);
    if let Some(t) = hf_token_for(&q.api_url) {
        req = req.bearer_auth(t);
    }
    let resp = req.send().await.ctx("HF API")?;
    if !resp.status().is_success() {
        return Err(Error::NotFound(format!("HF API {}: HTTP {}", q.api_url, resp.status())));
    }
    let items: Vec<serde_json::Value> =
        serde_json::from_slice(&resp.bytes().await.ctx("HF body")?).ctx("HF JSON")?;
    let mut out = Vec::new();
    for item in items {
        if item.get("type").and_then(|v| v.as_str()).is_some_and(|t| t != "file") {
            continue;
        }
        let Some(p) = item.get("path").and_then(|v| v.as_str()) else { continue };
        if !p.ends_with(".parquet") || q.glob.as_deref().is_some_and(|pat| !glob_match(pat, p)) {
            continue;
        }
        let size = item.get("size").and_then(|v| v.as_u64()).unwrap_or(0);
        let oid = item.get("lfs").and_then(|l| l.get("oid")).or_else(|| item.get("oid"));
        let etag = oid.and_then(|v| v.as_str()).unwrap_or("");
        let known = (!etag.is_empty() && size > 0).then_some((etag.to_owned(), size));
        out.push(probe_http_file(&format!("{}/{p}", q.resolve_base), known).await?);
    }
    if out.is_empty() {
        return Err(Error::NotFound(format!("no .parquet shards found at hf://{rest}")));
    }
    Ok(out)
}

/// Streams projected columns from an external Parquet shard, synthesizing `_id`, `_pos`, and `_rowaddr`.
pub async fn stream_shard(
    meta: ExtMeta,
    frag_id: FileId,
    projected: Vec<String>,
    row_filter: Option<Vec<u32>>,
) -> Result<BoxStream<'static, DfResult<RecordBatch>>> {
    let uri = normalize_parquet_uri(&meta.uri);
    let (tx, rx) = tokio::sync::mpsc::channel::<DfResult<RecordBatch>>(4);
    let cached_len = meta.etag.strip_prefix("size:").and_then(|s| s.parse::<u64>().ok()).filter(|&n| n > 0);
    if uri.starts_with("https://") || uri.starts_with("http://") || uri.starts_with("s3://") {
        let (src, len) = if uri.starts_with("s3://") {
            let (store, _, key) = connect_s3(&uri)?;
            let path = ObjPath::from(key.as_str());
            let len = match cached_len {
                Some(sz) => sz,
                None => store.head(&path).await.map_err(store_error)?.size,
            };
            (RemoteSrc::S3 { store, path }, len)
        } else {
            let (client, token) = (http_client()?, hf_token_for(&uri));
            let len = match cached_len {
                Some(sz) => sz,
                None => http_head(&client, &uri, token.as_deref()).await?.1,
            };
            (RemoteSrc::Http { url: uri.clone(), token, client }, len)
        };
        let r = RemoteReader { src, len, etag: if_match_tag(&meta.etag) };
        spawn_shard_reader(open_reader(r, &uri).await?, frag_id, projected, row_filter, tx)?;
    } else {
        let file = std::fs::File::open(&uri)
            .map_err(|e| Error::NotFound(format!("open external parquet {uri}: {e}")))?;
        let b = ParquetRecordBatchReaderBuilder::try_new(file).ctx("read external parquet")?;
        spawn_shard_reader(b, frag_id, projected, row_filter, tx)?;
    }
    Ok(stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|item| (item, rx)) }).boxed())
}

fn build_shard_batch(
    b: &RecordBatch,
    frag_id: FileId,
    row_off: u32,
    projected: &[String],
    user_id_col: Option<&str>,
    row_filter: Option<&[u32]>,
) -> Result<Option<RecordBatch>> {
    let n = b.num_rows();
    let mut cols: Vec<(String, ArrayRef)> = Vec::with_capacity(projected.len() + 1);
    for name in projected {
        if let Some(c) = b.column_by_name(name) {
            cols.push((name.clone(), c.clone()));
        } else if name == "_id" {
            let ids: ArrayRef = match user_id_col.and_then(|u| b.column_by_name(u)) {
                Some(c) => Arc::new(cast(c, &DataType::Utf8)?.as_string::<i32>().clone()),
                None => Arc::new(StringArray::from_iter_values(
                    (0..n).map(|i| format!("ext_{}_{}", frag_id.0, row_off as usize + i)),
                )),
            };
            cols.push(("_id".into(), ids));
        } else if name == "_pos" {
            let pos: Vec<Pos> =
                (0..n).map(|i| Pos(vec![frag_id.0 as i64, (row_off as usize + i) as i64])).collect();
            cols.push(("_pos".into(), Arc::new(Pos::to_arrow(&pos))));
        }
    }
    let addrs: Vec<u64> = (0..n).map(|i| u64::from(RowAddr::new(frag_id, row_off + i as u32))).collect();
    cols.push((ADDR.into(), Arc::new(UInt64Array::from(addrs))));
    let full = RecordBatch::try_from_iter(cols)?;
    match row_filter {
        Some(wanted) => {
            let idx: Vec<u32> =
                (0..n as u32).filter(|&i| wanted.binary_search(&(row_off + i)).is_ok()).collect();
            Ok((!idx.is_empty()).then(|| take_record_batch(&full, &UInt32Array::from(idx))).transpose()?)
        }
        None => Ok((n > 0).then_some(full)),
    }
}
fn spawn_shard_reader<T: ChunkReader + 'static>(
    builder: ParquetRecordBatchReaderBuilder<T>,
    frag_id: FileId,
    projected: Vec<String>,
    row_filter: Option<Vec<u32>>,
    tx: tokio::sync::mpsc::Sender<DfResult<RecordBatch>>,
) -> Result<()> {
    let pq_schema = builder.schema().clone();
    let uid = (pq_schema.index_of("_id").is_err() && pq_schema.index_of("id").is_ok()).then_some("id");
    let mut idxs: Vec<usize> = projected.iter().filter_map(|n| pq_schema.index_of(n).ok()).collect();
    if projected.iter().any(|n| n == "_id")
        && let Some(idx) = uid.and_then(|n| pq_schema.index_of(n).ok())
    {
        idxs.push(idx);
    }
    idxs.sort_unstable();
    idxs.dedup();
    let mask = ProjectionMask::roots(builder.parquet_schema(), idxs);
    let reader = builder.with_projection(mask).build().ctx("build parquet reader")?;
    tokio::task::spawn_blocking(move || {
        let mut off: u32 = 0;
        for batch in reader {
            let res = batch.ctx("parquet batch").and_then(|b| {
                let out = build_shard_batch(&b, frag_id, off, &projected, uid, row_filter.as_deref());
                off += b.num_rows() as u32;
                out
            });
            match res {
                Ok(Some(b)) => {
                    if tx.blocking_send(Ok(b)).is_err() {
                        break;
                    }
                }
                Ok(None) => {}
                Err(e) => {
                    let _ = tx.blocking_send(Err(DataFusionError::External(Box::new(e))));
                    break;
                }
            }
        }
    });
    Ok(())
}

#[cfg(test)]
#[path = "tests/ext_parquet.rs"]
mod tests;
