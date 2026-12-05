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
use lance::deps::datafusion::error::Result as DfResult;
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
        let (client, url, token) = (self.client.clone(), self.url.clone(), self.token.clone());
        let fut = async move {
            let mut req = client.get(&url).header("Range", range);
            if let Some(t) = token {
                req = req.bearer_auth(t);
            }
            let resp = req.send().await.map_err(|e| parquet::errors::ParquetError::External(Box::new(e)))?;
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

/// Probes a local path/dir/glob, `https://`, or `hf://datasets/<org>/<repo>[@rev]/<path>` source
/// reading ONLY Parquet footers (0 row groups transferred).
pub async fn probe_source(spec: &str) -> Result<Vec<(ExtMeta, u64, u64)>> {
    if let Some(rest) = spec.strip_prefix("hf://") {
        return probe_hf(rest).await;
    }
    if spec.starts_with("https://") || spec.starts_with("http://") {
        return probe_http_file(spec, None).await.map(|x| vec![x]);
    }
    if spec.starts_with("s3://") {
        return Err(Error::Invalid(
            "s3:// external parquet requires an HTTPS presigned/gateway URL or local mount in this build".into(),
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
        let mtime = meta.modified().ok().and_then(|t| t.duration_since(UNIX_EPOCH).ok()).map_or(0, |d| d.as_nanos());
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
        for ent in std::fs::read_dir(dir).map_err(|e| Error::Invalid(format!("read dir {}: {e}", dir.display())))? {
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
        for ent in std::fs::read_dir(p).map_err(|e| Error::Invalid(format!("read dir {}: {e}", p.display())))? {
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
    let token = hf_token();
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
    let reader = HttpChunkReader { url: url.to_string(), len: size, token, client };
    let builder = tokio::task::spawn_blocking(move || ParquetRecordBatchReaderBuilder::try_new(reader))
        .await
        .map_err(|e| Error::Failed(e.to_string()))?
        .map_err(|e| Error::Invalid(format!("parquet footer {url}: {e}")))?;
    let rows = builder.metadata().file_metadata().num_rows().max(0) as u64;
    let schema_json = serde_json::to_string(builder.schema().as_ref())
        .map_err(|e| Error::Failed(format!("encode schema: {e}")))?;
    Ok((ExtMeta { uri: url.to_string(), etag, schema_json }, rows, size))
}

async fn probe_hf(rest: &str) -> Result<Vec<(ExtMeta, u64, u64)>> {
    // Format: datasets/<org>/<repo>[@rev]/<subpath>
    let after = rest.strip_prefix("datasets/").ok_or_else(|| {
        Error::Invalid(format!("hf:// URI must start with hf://datasets/<org>/<repo>/..., got hf://{rest}"))
    })?;
    let parts: Vec<&str> = after.splitn(3, '/').collect();
    if parts.len() < 2 {
        return Err(Error::Invalid(format!("invalid hf:// dataset URI: hf://{rest}")));
    }
    let (org, repo_rev) = (parts[0], parts[1]);
    let (repo, rev) = repo_rev.split_once('@').unwrap_or((repo_rev, "main"));
    let subpath = parts.get(2).copied().unwrap_or("").trim_end_matches("*.parquet").trim_end_matches('/');
    let api_url = if subpath.is_empty() {
        format!("https://huggingface.co/api/datasets/{org}/{repo}/tree/{rev}")
    } else {
        format!("https://huggingface.co/api/datasets/{org}/{repo}/tree/{rev}/{subpath}")
    };
    let client = http_client()?;
    let mut req = client.get(&api_url);
    if let Some(t) = hf_token() {
        req = req.bearer_auth(t);
    }
    let resp = req.send().await.map_err(|e| Error::Failed(format!("HF API {api_url}: {e}")))?;
    if !resp.status().is_success() {
        return Err(Error::NotFound(format!("HF API {api_url}: HTTP {}", resp.status())));
    }
    let body = resp.bytes().await.map_err(|e| Error::Failed(format!("HF API body: {e}")))?;
    let items: Vec<serde_json::Value> =
        serde_json::from_slice(&body).map_err(|e| Error::Failed(format!("HF API JSON: {e}")))?;
    let mut out = Vec::new();
    for item in items {
        let Some(p) = item.get("path").and_then(|v| v.as_str()) else { continue };
        if !p.ends_with(".parquet") {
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
        let url = format!("https://huggingface.co/datasets/{org}/{repo}/resolve/{rev}/{p}");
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
    let batches = tokio::task::spawn_blocking(move || {
        read_shard_batches(&meta, frag_id, &projected, row_filter.as_deref())
    })
    .await
    .map_err(|e| Error::Failed(format!("parquet shard task: {e}")))??;
    Ok(stream::iter(batches.into_iter().map(Ok)).boxed())
}

fn read_shard_batches(
    meta: &ExtMeta,
    frag_id: FileId,
    projected: &[String],
    row_filter: Option<&[u32]>,
) -> Result<Vec<RecordBatch>> {
    if meta.uri.starts_with("https://") || meta.uri.starts_with("http://") {
        let (client, token) = (http_client()?, hf_token());
        let mut len = meta.etag.strip_prefix("size:").and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
        if len == 0 {
            len = tokio::runtime::Handle::current().block_on(async {
                let mut r = client.head(&meta.uri);
                if let Some(t) = &token { r = r.bearer_auth(t); }
                let resp = r.send().await.map_err(|e| Error::Failed(e.to_string()))?;
                resp.headers()
                    .get(reqwest::header::CONTENT_LENGTH)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse::<u64>().ok())
                    .ok_or_else(|| Error::Invalid("missing Content-Length".into()))
            })?;
        }
        let reader = HttpChunkReader { url: meta.uri.clone(), len, token, client };
        let b = ParquetRecordBatchReaderBuilder::try_new(reader)
            .map_err(|e| Error::Failed(format!("read external parquet {}: {e}", meta.uri)))?;
        return run_reader(b, frag_id, projected, row_filter);
    }
    let file = std::fs::File::open(&meta.uri)
        .map_err(|e| Error::NotFound(format!("open external parquet {}: {e}", meta.uri)))?;
    let b = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| Error::Failed(format!("read external parquet {}: {e}", meta.uri)))?;
    run_reader(b, frag_id, projected, row_filter)
}

fn run_reader<T: ChunkReader + 'static>(
    builder: ParquetRecordBatchReaderBuilder<T>,
    frag_id: FileId,
    projected: &[String],
    row_filter: Option<&[u32]>,
) -> Result<Vec<RecordBatch>> {
    let pq_schema = builder.schema().clone();
    let has_native_id = pq_schema.index_of("_id").is_ok();
    let user_id_col = (!has_native_id && pq_schema.index_of("id").is_ok()).then_some("id");
    let mut pq_indices: Vec<usize> = Vec::new();
    for name in projected {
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

    let mut out = Vec::new();
    let mut row_off: u32 = 0;
    for batch in reader {
        let b = batch.map_err(|e| Error::Failed(format!("parquet batch: {e}")))?;
        let n = b.num_rows();
        let mut cols: Vec<(String, ArrayRef)> = Vec::with_capacity(projected.len() + 1);
        for name in projected {
            if let Some(c) = b.column_by_name(name) {
                cols.push((name.clone(), c.clone()));
            } else if name == "_id" {
                let ids: ArrayRef = if let Some(id_col) = user_id_col.and_then(|u| b.column_by_name(u)) {
                    let s = lance::deps::datafusion::arrow::compute::cast(id_col, &DataType::Utf8)?;
                    Arc::new(s.as_string::<i32>().clone())
                } else {
                    Arc::new(StringArray::from_iter_values(
                        (0..n).map(|i| format!("ext_{}_{}", frag_id.0, row_off as usize + i)),
                    ))
                };
                cols.push(("_id".into(), ids));
            } else if name == "_pos" {
                let positions: Vec<Pos> =
                    (0..n).map(|i| Pos(vec![frag_id.0 as i64, (row_off as usize + i) as i64])).collect();
                cols.push(("_pos".into(), Arc::new(Pos::to_arrow(&positions))));
            }
        }
        let addrs: Vec<u64> =
            (0..n).map(|i| u64::from(RowAddr::new(frag_id, row_off + i as u32))).collect();
        cols.push((ADDR.into(), Arc::new(UInt64Array::from(addrs))));
        let full = RecordBatch::try_from_iter(cols)?;
        if let Some(wanted) = row_filter {
            let take_idx: Vec<u32> = (0..n as u32)
                .filter(|&i| wanted.binary_search(&(row_off + i)).is_ok())
                .collect();
            if !take_idx.is_empty() {
                let idx_arr = arrow_array::UInt32Array::from(take_idx);
                let taken = lance::deps::datafusion::arrow::compute::take_record_batch(&full, &idx_arr)?;
                out.push(taken);
            }
        } else if n > 0 {
            out.push(full);
        }
        row_off += n as u32;
    }
    Ok(out)
}
