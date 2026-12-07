//! Zero-copy external Parquet roots: local files/dirs/globs, `s3://`, `https://`, and `hf://`.
//!
//! Each external Parquet shard is stored as a `File` row whose `extra` JSON carries `ExtMeta`
//! (`uri`, `etag`, `schema_json`). DataFusion SQL and workers stream projected columns directly
//! from the external Parquet without copying bytes into Lance; computed columns attach normally
//! via `CellRun`s keyed on `(FileId, row_offset)`.

use crate::overlay::ADDR;
use arrow_array::{ArrayRef, RecordBatch, StringArray, UInt64Array, cast::AsArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use fg_model::ids::{FileId, Pos, RowAddr, pos_type};
use fg_model::record::File;
use fg_model::{Error, Result};
use futures::stream::{self, BoxStream, StreamExt};
use lance::deps::datafusion::error::{DataFusionError, Result as DfResult};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::reader::{ChunkReader, Length};
use serde::{Deserialize, Serialize};
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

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

/// Decodes the Arrow schema stored in `ExtMeta::schema_json` and adds `_id` / `_pos` if missing.
pub fn table_schema(meta: &ExtMeta) -> Result<SchemaRef> {
    let raw: Schema = serde_json::from_str(&meta.schema_json)
        .map_err(|e| Error::Corrupt(format!("external parquet schema: {e}")))?;
    let mut fields: Vec<Field> = Vec::with_capacity(raw.fields().len() + 2);
    if raw.index_of("_id").is_err() {
        fields.push(Field::new("_id", DataType::Utf8, false));
    }
    if raw.index_of("_pos").is_err() {
        fields.push(Field::new("_pos", pos_type(), false));
    }
    for f in raw.fields() {
        fields.push(f.as_ref().clone());
    }
    Ok(Arc::new(Schema::new(fields)))
}

/// HTTP Range-backed `ChunkReader` for streaming Parquet footers & projected columns from `https://` / `hf://`.
#[derive(Clone)]
struct HttpChunkReader {
    url: String,
    len: u64,
    etag: Option<String>,
    token: Option<String>,
    client: reqwest::Client,
}

impl Length for HttpChunkReader {
    fn len(&self) -> u64 {
        self.len
    }
}

impl ChunkReader for HttpChunkReader {
    type T = Cursor<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        let len = self.len.saturating_sub(start) as usize;
        Ok(Cursor::new(self.get_bytes(start, len)?))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        if length == 0 {
            return Ok(Bytes::new());
        }
        let end = start.saturating_add(length as u64).saturating_sub(1);
        let range = format!("bytes={start}-{end}");
        let (client, url, token, etag) =
            (self.client.clone(), self.url.clone(), self.token.clone(), self.etag.clone());
        let fut = async move {
            let mut req = client.get(&url).header("Range", range);
            if let Some(tag) = etag {
                req = req.header(reqwest::header::IF_MATCH, format!("\"{tag}\""));
            }
            if let Some(t) = token {
                req = req.bearer_auth(t);
            }
            let resp = req.send().await.map_err(|e| parquet::errors::ParquetError::External(Box::new(e)))?;
            if resp.status() == reqwest::StatusCode::PRECONDITION_FAILED {
                return Err(parquet::errors::ParquetError::General(format!(
                    "external parquet mutated (HTTP 412 If-Match failed) for {url}"
                )));
            }
            if !resp.status().is_success() {
                return Err(parquet::errors::ParquetError::General(format!(
                    "HTTP {} reading {url}",
                    resp.status()
                )));
            }
            resp.bytes().await.map_err(|e| parquet::errors::ParquetError::External(Box::new(e)))
        };
        tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(fut))
    }
}

fn http_client() -> Result<reqwest::Client> {
    reqwest::Client::builder().build().map_err(|e| Error::Failed(format!("http client: {e}")))
}

fn hf_token() -> Option<String> {
    std::env::var("HF_TOKEN").ok().filter(|s| !s.is_empty())
}

pub(crate) fn is_hf_url(raw: &str) -> bool {
    let Ok(u) = url::Url::parse(raw) else { return false };
    if u.scheme() != "https" {
        return false;
    }
    matches!(u.host_str(), Some(h) if h.eq_ignore_ascii_case("huggingface.co")
        || h.to_ascii_lowercase().ends_with(".huggingface.co"))
}

fn hf_token_for(url: &str) -> Option<String> {
    is_hf_url(url).then(hf_token).flatten()
}

/// Normalizes `hf://` Parquet URIs into HTTPS HuggingFace `resolve` URLs; other URIs pass through unchanged.
pub fn normalize_parquet_uri(uri: &str) -> String {
    let Some(rest) = uri.strip_prefix("hf://") else {
        return uri.to_owned();
    };
    let (prefix, after) = match rest.strip_prefix("datasets/") {
        Some(a) => ("datasets/", a),
        None => ("", rest),
    };
    let mut parts = after.splitn(3, '/');
    let (Some(org), Some(repo_rev), Some(path)) = (parts.next(), parts.next(), parts.next()) else {
        return uri.to_owned();
    };
    if org.is_empty() || repo_rev.is_empty() || path.is_empty() {
        return uri.to_owned();
    }
    let (repo, rev) = repo_rev.split_once('@').unwrap_or((repo_rev, "main"));
    if repo.is_empty() || rev.is_empty() {
        return uri.to_owned();
    }
    format!("https://huggingface.co/{prefix}{org}/{repo}/resolve/{rev}/{path}")
}

/// Probes a local path/dir/glob, `https://`, or `hf://datasets/<org>/<repo>[@rev]/<path>` source
/// reading ONLY Parquet footers (0 row groups transferred).
pub async fn probe_source(spec: &str) -> Result<Vec<(ExtMeta, u64, u64)>> {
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
        return Err(Error::Invalid(
            "s3:// external parquet requires an HTTPS presigned/gateway URL or local mount in this build"
                .into(),
        ));
    }
    let clean = spec.strip_prefix("file://").unwrap_or(spec);
    let paths = list_local_parquet(clean)?;
    if paths.is_empty() {
        return Err(Error::NotFound(format!("no parquet files matched '{spec}'")));
    }
    let mut out = Vec::with_capacity(paths.len());
    for p in paths {
        let meta = std::fs::metadata(&p)
            .map_err(|e| Error::Invalid(format!("stat parquet {}: {e}", p.display())))?;
        let mtime =
            meta.modified().ok().and_then(|t| t.duration_since(UNIX_EPOCH).ok()).map_or(0, |d| d.as_nanos());
        let size = meta.len();
        let etag = format!("{size}:{mtime}");
        let file = std::fs::File::open(&p)
            .map_err(|e| Error::Invalid(format!("open parquet {}: {e}", p.display())))?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| Error::Invalid(format!("parquet footer {}: {e}", p.display())))?;
        let rows = builder.metadata().file_metadata().num_rows().max(0) as u64;
        let schema_json = serde_json::to_string(builder.schema().as_ref())
            .map_err(|e| Error::Failed(format!("encode schema: {e}")))?;
        let uri = std::fs::canonicalize(&p).unwrap_or(p).display().to_string();
        out.push((ExtMeta { uri, etag, schema_json }, rows, size));
    }
    Ok(out)
}

fn list_local_parquet(spec: &str) -> Result<Vec<PathBuf>> {
    if let Some((dir_part, pat)) = spec.rsplit_once('/')
        && pat.contains('*')
    {
        let dir = Path::new(if dir_part.is_empty() { "." } else { dir_part });
        let (prefix, suffix) = pat.split_once('*').unwrap_or(("", ""));
        let mut out = Vec::new();
        for ent in
            std::fs::read_dir(dir).map_err(|e| Error::Invalid(format!("read dir {}: {e}", dir.display())))?
        {
            let p = ent.map_err(|e| Error::Invalid(e.to_string()))?.path();
            let name = p.file_name().and_then(|s| s.to_str()).unwrap_or("");
            if p.is_file() && name.starts_with(prefix) && name.ends_with(suffix) {
                out.push(p);
            }
        }
        out.sort();
        return Ok(out);
    }
    let p = Path::new(spec);
    if p.is_dir() {
        let mut out = Vec::new();
        for ent in
            std::fs::read_dir(p).map_err(|e| Error::Invalid(format!("read dir {}: {e}", p.display())))?
        {
            let fp = ent.map_err(|e| Error::Invalid(e.to_string()))?.path();
            if fp.is_file() && fp.extension().and_then(|s| s.to_str()) == Some("parquet") {
                out.push(fp);
            }
        }
        out.sort();
        return Ok(out);
    }
    if p.is_file() { Ok(vec![p.to_path_buf()]) } else { Ok(vec![]) }
}

async fn probe_http_file(url: &str, known_etag: Option<(String, u64)>) -> Result<(ExtMeta, u64, u64)> {
    let client = http_client()?;
    let token = hf_token_for(url);
    let (etag, size) = match known_etag {
        Some(pair) => pair,
        None => {
            let mut req = client.head(url);
            if let Some(t) = &token {
                req = req.bearer_auth(t);
            }
            let resp = req.send().await.map_err(|e| Error::Failed(format!("HEAD {url}: {e}")))?;
            if !resp.status().is_success() {
                return Err(Error::NotFound(format!("HEAD {url}: HTTP {}", resp.status())));
            }
            let size = resp
                .headers()
                .get(reqwest::header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| Error::Invalid(format!("HEAD {url}: missing Content-Length")))?;
            let etag = resp
                .headers()
                .get(reqwest::header::ETAG)
                .and_then(|v| v.to_str().ok())
                .map(|s| s.trim_matches('"').to_string())
                .unwrap_or_else(|| format!("size:{size}"));
            (etag, size)
        }
    };
    let http_etag = (!etag.is_empty() && !etag.starts_with("size:")).then(|| etag.clone());
    let reader = HttpChunkReader { url: url.to_string(), len: size, etag: http_etag, token, client };
    let builder = tokio::task::spawn_blocking(move || ParquetRecordBatchReaderBuilder::try_new(reader))
        .await
        .map_err(|e| Error::Failed(e.to_string()))?
        .map_err(|e| Error::Invalid(format!("parquet footer {url}: {e}")))?;
    let rows = builder.metadata().file_metadata().num_rows().max(0) as u64;
    let schema_json = serde_json::to_string(builder.schema().as_ref())
        .map_err(|e| Error::Failed(format!("encode schema: {e}")))?;
    Ok((ExtMeta { uri: url.to_string(), etag, schema_json }, rows, size))
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct HfTreeQuery {
    pub api_url: String,
    pub resolve_base: String,
    pub glob: Option<String>,
}

pub(crate) fn parse_hf_tree_query(rest: &str) -> Result<HfTreeQuery> {
    let (api_kind, resolve_prefix, after) = if let Some(a) = rest.strip_prefix("datasets/") {
        ("datasets", "datasets/", a)
    } else if let Some(a) = rest.strip_prefix("spaces/") {
        ("spaces", "spaces/", a)
    } else {
        ("models", "", rest)
    };
    let parts: Vec<&str> = after.splitn(3, '/').collect();
    if parts.len() < 2 || parts[0].is_empty() || parts[1].is_empty() {
        return Err(Error::Invalid(format!("invalid hf:// URI: hf://{rest}")));
    }
    let (org, repo_rev) = (parts[0], parts[1]);
    let (repo, rev) = repo_rev.split_once('@').unwrap_or((repo_rev, "main"));
    if repo.is_empty() || rev.is_empty() {
        return Err(Error::Invalid(format!("invalid hf:// URI: hf://{rest}")));
    }
    let (dir_prefix, glob, recursive) = parse_hf_glob(parts.get(2).copied().unwrap_or(""));
    let mut api_url = if dir_prefix.is_empty() {
        format!("https://huggingface.co/api/{api_kind}/{org}/{repo}/tree/{rev}")
    } else {
        format!("https://huggingface.co/api/{api_kind}/{org}/{repo}/tree/{rev}/{dir_prefix}")
    };
    if recursive {
        api_url.push_str("?recursive=true");
    }
    let resolve_base = format!("https://huggingface.co/{resolve_prefix}{org}/{repo}/resolve/{rev}");
    Ok(HfTreeQuery { api_url, resolve_base, glob })
}

fn parse_hf_glob(subpath: &str) -> (String, Option<String>, bool) {
    let clean = subpath.trim_matches('/');
    if clean.is_empty() {
        return (String::new(), None, false);
    }
    if !clean.contains('*') && !clean.contains('?') {
        return (clean.to_owned(), None, false);
    }
    let segs: Vec<&str> = clean.split('/').collect();
    let first_wild = segs.iter().position(|s| s.contains('*') || s.contains('?')).unwrap_or(0);
    let dir_prefix = segs[..first_wild].join("/");
    let recursive = segs.iter().any(|s| s.contains("**"));
    (dir_prefix, Some(clean.to_owned()), recursive)
}

pub(crate) fn glob_match(pattern: &str, path: &str) -> bool {
    let pat_segs: Vec<&str> = pattern.trim_matches('/').split('/').filter(|s| !s.is_empty()).collect();
    let path_segs: Vec<&str> = path.trim_matches('/').split('/').filter(|s| !s.is_empty()).collect();
    seg_match(&pat_segs, &path_segs)
}

fn seg_match(pat: &[&str], path: &[&str]) -> bool {
    let Some((&first, rest)) = pat.split_first() else {
        return path.is_empty();
    };
    if first == "**" {
        return seg_match(rest, path) || (!path.is_empty() && seg_match(pat, &path[1..]));
    }
    let Some((&head, tail)) = path.split_first() else {
        return false;
    };
    wildcard_match(first, head) && seg_match(rest, tail)
}

fn wildcard_match(pat: &str, text: &str) -> bool {
    let (p, t) = (pat.as_bytes(), text.as_bytes());
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star, mut match_ti) = (None, 0usize);
    while ti < t.len() {
        if pi < p.len() && (p[pi] == b'?' || p[pi] == t[ti]) {
            (pi, ti) = (pi + 1, ti + 1);
        } else if pi < p.len() && p[pi] == b'*' {
            (star, pi, match_ti) = (Some(pi), pi + 1, ti);
        } else if let Some(s) = star {
            (pi, match_ti, ti) = (s + 1, match_ti + 1, match_ti + 1);
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    pi == p.len()
}

async fn probe_hf(rest: &str) -> Result<Vec<(ExtMeta, u64, u64)>> {
    let q = parse_hf_tree_query(rest)?;
    let client = http_client()?;
    let mut req = client.get(&q.api_url);
    if let Some(t) = hf_token_for(&q.api_url) {
        req = req.bearer_auth(t);
    }
    let resp = req.send().await.map_err(|e| Error::Failed(format!("HF API {}: {e}", q.api_url)))?;
    if !resp.status().is_success() {
        return Err(Error::NotFound(format!("HF API {}: HTTP {}", q.api_url, resp.status())));
    }
    let body = resp.bytes().await.map_err(|e| Error::Failed(format!("HF API body: {e}")))?;
    let items: Vec<serde_json::Value> =
        serde_json::from_slice(&body).map_err(|e| Error::Failed(format!("HF API JSON: {e}")))?;
    let mut out = Vec::new();
    for item in items {
        if item.get("type").and_then(|v| v.as_str()).is_some_and(|t| t != "file") {
            continue;
        }
        let Some(p) = item.get("path").and_then(|v| v.as_str()) else { continue };
        if !p.ends_with(".parquet") {
            continue;
        }
        if let Some(pat) = &q.glob
            && !glob_match(pat, p)
        {
            continue;
        }
        let size = item.get("size").and_then(|v| v.as_u64()).unwrap_or(0);
        let etag = item
            .get("lfs")
            .and_then(|l| l.get("oid"))
            .and_then(|v| v.as_str())
            .or_else(|| item.get("oid").and_then(|v| v.as_str()))
            .unwrap_or("")
            .to_string();
        let url = format!("{}/{p}", q.resolve_base);
        let known = (!etag.is_empty() && size > 0).then_some((etag, size));
        out.push(probe_http_file(&url, known).await?);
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
    if uri.starts_with("https://") || uri.starts_with("http://") {
        let (client, token) = (http_client()?, hf_token_for(&uri));
        let mut len = meta.etag.strip_prefix("size:").and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
        if len == 0 {
            let mut r = client.head(&uri);
            if let Some(t) = &token {
                r = r.bearer_auth(t);
            }
            let resp = r.send().await.map_err(|e| Error::Failed(format!("HEAD {uri}: {e}")))?;
            if !resp.status().is_success() {
                return Err(Error::Failed(format!("HEAD {uri}: HTTP {}", resp.status())));
            }
            len = resp
                .headers()
                .get(reqwest::header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| Error::Invalid(format!("HEAD {uri}: missing Content-Length")))?;
        }
        let http_etag = (!meta.etag.is_empty() && !meta.etag.starts_with("size:")).then(|| meta.etag.clone());
        let reader = HttpChunkReader { url: uri.clone(), len, etag: http_etag, token, client };
        let b = tokio::task::spawn_blocking(move || ParquetRecordBatchReaderBuilder::try_new(reader))
            .await
            .map_err(|e| Error::Failed(format!("parquet shard task: {e}")))?
            .map_err(|e| Error::Failed(format!("read external parquet {uri}: {e}")))?;
        spawn_shard_reader(b, frag_id, projected, row_filter, tx)?;
    } else {
        let file = std::fs::File::open(&uri)
            .map_err(|e| Error::NotFound(format!("open external parquet {uri}: {e}")))?;
        let b = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| Error::Failed(format!("read external parquet {uri}: {e}")))?;
        spawn_shard_reader(b, frag_id, projected, row_filter, tx)?;
    }
    Ok(stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|item| (item, rx)) }).boxed())
}

fn spawn_shard_reader<T: ChunkReader + 'static>(
    builder: ParquetRecordBatchReaderBuilder<T>,
    frag_id: FileId,
    projected: Vec<String>,
    row_filter: Option<Vec<u32>>,
    tx: tokio::sync::mpsc::Sender<DfResult<RecordBatch>>,
) -> Result<()> {
    let pq_schema = builder.schema().clone();
    let has_native_id = pq_schema.index_of("_id").is_ok();
    let user_id_col = (!has_native_id && pq_schema.index_of("id").is_ok()).then_some("id");
    let mut pq_indices: Vec<usize> = Vec::new();
    for name in &projected {
        if let Ok(idx) = pq_schema.index_of(name)
            && !pq_indices.contains(&idx)
        {
            pq_indices.push(idx);
        }
    }
    if projected.iter().any(|n| n == "_id")
        && let Some(id_name) = user_id_col
        && let Ok(idx) = pq_schema.index_of(id_name)
        && !pq_indices.contains(&idx)
    {
        pq_indices.push(idx);
    }
    let mask = ProjectionMask::roots(builder.parquet_schema(), pq_indices);
    let reader = builder
        .with_projection(mask)
        .build()
        .map_err(|e| Error::Failed(format!("build parquet reader: {e}")))?;
    tokio::task::spawn_blocking(move || {
        let mut row_off: u32 = 0;
        for batch in reader {
            let step = (|| -> Result<Option<RecordBatch>> {
                let b = batch.map_err(|e| Error::Failed(format!("parquet batch: {e}")))?;
                let n = b.num_rows();
                let mut cols: Vec<(String, ArrayRef)> = Vec::with_capacity(projected.len() + 1);
                for name in &projected {
                    if let Some(c) = b.column_by_name(name) {
                        cols.push((name.clone(), c.clone()));
                    } else if name == "_id" {
                        let ids: ArrayRef = if let Some(id_col) =
                            user_id_col.and_then(|u| b.column_by_name(u))
                        {
                            let s = lance::deps::datafusion::arrow::compute::cast(id_col, &DataType::Utf8)?;
                            Arc::new(s.as_string::<i32>().clone())
                        } else {
                            Arc::new(StringArray::from_iter_values(
                                (0..n).map(|i| format!("ext_{}_{}", frag_id.0, row_off as usize + i)),
                            ))
                        };
                        cols.push(("_id".into(), ids));
                    } else if name == "_pos" {
                        let positions: Vec<Pos> = (0..n)
                            .map(|i| Pos(vec![frag_id.0 as i64, (row_off as usize + i) as i64]))
                            .collect();
                        cols.push(("_pos".into(), Arc::new(Pos::to_arrow(&positions))));
                    }
                }
                let addrs: Vec<u64> =
                    (0..n).map(|i| u64::from(RowAddr::new(frag_id, row_off + i as u32))).collect();
                cols.push((ADDR.into(), Arc::new(UInt64Array::from(addrs))));
                let full = RecordBatch::try_from_iter(cols)?;
                let out = if let Some(wanted) = row_filter.as_deref() {
                    let take_idx: Vec<u32> =
                        (0..n as u32).filter(|&i| wanted.binary_search(&(row_off + i)).is_ok()).collect();
                    if !take_idx.is_empty() {
                        let idx_arr = arrow_array::UInt32Array::from(take_idx);
                        Some(lance::deps::datafusion::arrow::compute::take_record_batch(&full, &idx_arr)?)
                    } else {
                        None
                    }
                } else if n > 0 {
                    Some(full)
                } else {
                    None
                };
                row_off += n as u32;
                Ok(out)
            })();
            match step {
                Ok(Some(batch)) => {
                    if tx.blocking_send(Ok(batch)).is_err() {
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
