//! S3, R2 and GCS over one pooled HTTP/2 client.
mod client;
mod multipart;
mod xml;

use std::collections::BTreeSet;
use std::future::ready;
use std::ops::Range;
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use async_trait::async_trait;
use aws_credential_types::provider::SharedCredentialsProvider;
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use reqwest::{Method, StatusCode};
use tl_core::{Error, Result, invalid, runtime};
use tl_types::CasToken;

use self::client::{ATTEMPTS, Body, Client, Condition, Reply, Request, backoff, code_error};
use crate::keys::{check_key, check_prefix};
use crate::{ByteStream, ObjectEntry, ObjectMeta, Objects, Payload, coalesce_ranges};

/// Keys per `DeleteObjects` request and entries per `ListObjectsV2` page.
const MAX_KEYS: usize = 1000;
const PARALLEL_DELETES: usize = 8;
/// Streams read ahead `STREAM_AHEAD` ranged GETs of this size.
const STREAM_CHUNK: u64 = 8 << 20;
const STREAM_AHEAD: usize = 4;

/// How a provider expresses conditional writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Provider {
    /// S3 and R2: `If-Match` and `If-None-Match` on ETags.
    S3,
    /// GCS XML API: `x-goog-if-generation-match` on object generations.
    Gcs,
}

/// Cloud S3/R2/GCS HTTP/2 client configuration (`S3Objects`).
#[derive(Clone, Debug)]
pub struct S3ObjectsConfig {
    pub endpoint: String,
    pub bucket: String,
    /// Store location inside the bucket. Empty for the whole bucket.
    pub prefix: String,
    pub region: String,
    pub provider: Provider,
    /// Static `Credentials` or a refreshing provider, asked again shortly before the last answer expires.
    pub credentials: SharedCredentialsProvider,
    /// Requests in flight per node.
    pub max_streams: usize,
    /// Largest object sent as one PUT, at most 5 GiB.
    pub multipart_threshold: u64,
    /// Size of every multipart part but the last, from 5 MiB to 5 GiB.
    pub part_size: u64,
}

impl S3ObjectsConfig {
    /// A whole-bucket S3/R2 store with 64 streams, a 32 MiB single-PUT limit and 16 MiB parts.
    pub fn new(
        endpoint: impl Into<String>,
        bucket: impl Into<String>,
        region: impl Into<String>,
        credentials: SharedCredentialsProvider,
    ) -> Self {
        Self {
            endpoint: endpoint.into(),
            bucket: bucket.into(),
            prefix: String::new(),
            region: region.into(),
            provider: Provider::S3,
            credentials,
            max_streams: 64,
            multipart_threshold: 32 << 20,
            part_size: 16 << 20,
        }
    }
}

/// Object store in an S3-compatible bucket.
#[derive(Clone)]
pub struct S3Objects(Arc<Client>);

impl S3Objects {
    pub fn new(config: S3ObjectsConfig) -> Result<Self> {
        Ok(Self(Arc::new(Client::new(config)?)))
    }

    /// Request for `key` that fails with `PlanStale` unless the version `if_match` is current.
    fn read<'a>(&self, method: Method, key: &'a str, if_match: Option<&CasToken>) -> Result<Request<'a>> {
        let mut request = Request::new(method, Some(key));
        if let Some(token) = if_match {
            request.headers.push(self.0.if_version(token).ok_or(Error::PlanStale)?);
        }
        Ok(request)
    }

    /// GET up to `range.end`. The reply is shorter only if the object ends first.
    async fn get_range(&self, key: &str, range: Range<u64>, if_match: Option<&CasToken>) -> Result<Reply> {
        let mut request = self.read(Method::GET, key, if_match)?;
        request.headers.push(("range", format!("bytes={}-{}", range.start, range.end - 1)));
        request.max_reply = (range.end - range.start).max(64 << 10);
        let reply = self.0.send(request).await?;
        match reply.status {
            StatusCode::PARTIAL_CONTENT | StatusCode::RANGE_NOT_SATISFIABLE => Ok(reply),
            // A server may answer a range that covers the whole object with all of it.
            StatusCode::OK if range.start == 0 && reply.body.len() as u64 <= range.end => Ok(reply),
            StatusCode::OK => Err(runtime(format!("{key}: object store ignored the byte range"))),
            _ => Err(reply.error(key)),
        }
    }

    async fn get_exact(&self, key: &str, range: Range<u64>, if_match: Option<&CasToken>) -> Result<Bytes> {
        let len = range.end - range.start;
        let reply = self.get_range(key, range, if_match).await?;
        if reply.status == StatusCode::RANGE_NOT_SATISFIABLE || reply.body.len() as u64 != len {
            return Err(runtime(format!("{key}: byte range past the end")));
        }
        Ok(reply.body)
    }

    /// Check a version without reading any of its bytes.
    async fn check_version(&self, key: &str, if_match: Option<&CasToken>) -> Result<()> {
        self.0.send(self.read(Method::HEAD, key, if_match)?).await?.ok(key).map(drop)
    }

    async fn put_object(&self, key: &str, body: Body, condition: Option<Condition>) -> Result<Reply> {
        let mut request = Request::new(Method::PUT, Some(key));
        request.headers.extend(condition);
        request.body = body;
        self.0.send(request).await
    }

    async fn put_if(&self, key: &str, body: Body, condition: Condition) -> Result<Option<CasToken>> {
        check_key(key)?;
        let reply = self.put_object(key, body, Some(condition)).await?;
        match reply.status {
            // Even if an earlier attempt of ours may have won: equal content does not tell who wrote it.
            StatusCode::PRECONDITION_FAILED | StatusCode::CONFLICT => Ok(None),
            // `If-Match` on a key that no longer exists.
            StatusCode::NOT_FOUND if xml::error_code(&reply.body).as_deref() == Some("NoSuchKey") => Ok(None),
            _ => {
                let reply = reply.ok(key)?;
                self.0.token(&reply, reply.header("etag")).map(Some)
            }
        }
    }

    /// Delete up to `MAX_KEYS` keys, repeating those that failed for a passing reason.
    async fn delete_chunk(&self, keys: &[String]) -> Result<u64> {
        let prefix = &self.0.prefix;
        let mut pending: Vec<String> = keys.iter().map(|key| format!("{prefix}{key}")).collect();
        let mut attempt = 1;
        loop {
            let errors = self.delete_once(&pending).await?;
            let transient = |error: &&xml::DeleteError| {
                matches!(error.code.as_str(), "InternalError" | "SlowDown" | "ServiceUnavailable")
            };
            let last = attempt == ATTEMPTS;
            if let Some(failed) = errors.iter().find(|error| last || !transient(error)) {
                let key = failed.key.strip_prefix(prefix.as_str()).unwrap_or(&failed.key);
                return Err(code_error(&failed.code, format!("delete {key}: {}", failed.code)));
            }
            if errors.is_empty() {
                return Ok(keys.len() as u64);
            }
            // Never repeat a delete that succeeded: someone may have created the key again.
            let failed: BTreeSet<&str> = errors.iter().map(|error| error.key.as_str()).collect();
            pending.retain(|key| failed.contains(key.as_str()));
            if pending.is_empty() {
                return Err(runtime("batch delete reply names keys that were not requested"));
            }
            tokio::time::sleep(backoff(attempt)).await;
            attempt += 1;
        }
    }

    async fn delete_once(&self, keys: &[String]) -> Result<Vec<xml::DeleteError>> {
        let body = Bytes::from(xml::delete_request(keys.iter().map(String::as_str)));
        let mut request = Request::new(Method::POST, None);
        request.query = vec![("delete", String::new())];
        request.headers = vec![("content-md5", xml::content_md5(&body))];
        request.body = Body::Signed(body);
        let reply = self.0.send(request).await?.ok("batch delete")?;
        Ok(xml::parse::<xml::Deleted>(&reply.body)?.errors)
    }
}

#[async_trait]
impl Objects for S3Objects {
    async fn head(&self, key: &str) -> Result<Option<ObjectMeta>> {
        check_key(key)?;
        let reply = self.0.send(Request::new(Method::HEAD, Some(key))).await?;
        if reply.status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let reply = reply.ok(key)?;
        let len = reply.header("content-length").and_then(|len| len.parse().ok());
        let len = len.ok_or_else(|| runtime(format!("{key}: object store reply has no length")))?;
        Ok(Some(ObjectMeta { len, token: self.0.token(&reply, reply.header("etag"))? }))
    }

    async fn get(&self, key: &str) -> Result<Option<(Bytes, CasToken)>> {
        check_key(key)?;
        let mut request = Request::new(Method::GET, Some(key));
        request.max_reply = u64::MAX;
        let reply = self.0.send(request).await?;
        // A missing bucket is a configuration error, never an absent ref.
        let missing_bucket = || xml::error_code(&reply.body).as_deref() == Some("NoSuchBucket");
        if reply.status == StatusCode::NOT_FOUND && !missing_bucket() {
            return Ok(None);
        }
        let reply = reply.ok(key)?;
        let token = self.0.token(&reply, reply.header("etag"))?;
        Ok(Some((reply.body, token)))
    }

    async fn get_ranges(
        &self,
        key: &str,
        ranges: &[Range<u64>],
        if_match: Option<&CasToken>,
    ) -> Result<Vec<Bytes>> {
        check_key(key)?;
        let plan = coalesce_ranges(ranges)?;
        if plan.fetches().is_empty() {
            self.check_version(key, if_match).await?;
        }
        let reads = plan.fetches().iter().cloned().map(|range| self.get_exact(key, range, if_match));
        let bodies: Vec<Bytes> = stream::iter(reads).buffered(self.0.max_streams).try_collect().await?;
        plan.slice(&bodies)
    }

    /// Consecutive ranged GETs pinned to the first reply's version. A broken connection repeats one
    /// range, and a consumer that pauses holds neither a request slot nor connection window.
    async fn get_stream(
        &self,
        key: &str,
        range: Option<Range<u64>>,
        if_match: Option<&CasToken>,
    ) -> Result<ByteStream> {
        check_key(key)?;
        let past_end = || runtime(format!("{key}: byte range past the end"));
        let Range { start, end } = range.clone().unwrap_or(0..u64::MAX);
        if start > end {
            return Err(invalid(format!("reversed byte range {start}..{end}")));
        }
        if start == end {
            self.check_version(key, if_match).await?;
            return Ok(Box::pin(stream::empty()));
        }
        let first = self.get_range(key, start..end.min(start.saturating_add(STREAM_CHUNK)), if_match).await?;
        let size = match first.header("content-range").and_then(|value| value.rsplit_once('/')) {
            Some((_, size)) => size.parse().map_err(runtime)?,
            None if first.status == StatusCode::OK => first.body.len() as u64,
            // Only an empty object has no first byte. S3 leaves its size out of the refusal.
            None if first.status == StatusCode::RANGE_NOT_SATISFIABLE && range.is_none() => {
                self.head(key).await?.ok_or_else(|| Error::NotFound(key.into()))?.len
            }
            None if first.status == StatusCode::RANGE_NOT_SATISFIABLE => return Err(past_end()),
            None => return Err(runtime(format!("{key}: object store reply has no size"))),
        };
        let end = if range.is_some() { end } else { size };
        if end > size {
            return Err(past_end());
        }
        if size == 0 {
            return Ok(Box::pin(stream::empty()));
        }
        if first.status == StatusCode::RANGE_NOT_SATISFIABLE {
            // The body is an error document, never data.
            return Err(runtime(format!("{key}: object store refused a valid byte range")));
        }
        let token = self.0.token(&first, first.header("etag"))?;
        let next = start + first.body.len() as u64;
        let (store, key) = (self.clone(), key.to_owned());
        let rest =
            stream::iter((next..end).step_by(STREAM_CHUNK as usize)).map(move |at| {
                let (store, key, token) = (store.clone(), key.clone(), token.clone());
                async move {
                    store.get_exact(&key, at..end.min(at.saturating_add(STREAM_CHUNK)), Some(&token)).await
                }
            });
        let first = stream::once(ready(Ok(first.body)));
        Ok(Box::pin(first.chain(rest.buffered(STREAM_AHEAD))))
    }

    async fn put(&self, key: &str, data: Payload) -> Result<CasToken> {
        check_key(key)?;
        let len = data.len();
        if len > self.0.multipart_threshold {
            let token = self.put_multipart(key, len, data.into_stream(), None).await?;
            return token.ok_or_else(|| {
                runtime(format!("{key}: object store refused an upload without a condition"))
            });
        }
        let data = data.into_bytes().await?;
        let reply = self.put_object(key, Body::Data(data), None).await?.ok(key)?;
        self.0.token(&reply, reply.header("etag"))
    }

    async fn put_if_absent(&self, key: &str, data: Bytes) -> Result<Option<CasToken>> {
        self.put_if(key, Body::Data(data), self.0.if_absent()).await
    }

    async fn put_payload_if_absent(&self, key: &str, data: Payload) -> Result<Option<CasToken>> {
        check_key(key)?;
        match data.len() {
            len if len > self.0.multipart_threshold => self.create_large(key, len, data.into_stream()).await,
            _ => self.put_if_absent(key, data.into_bytes().await?).await,
        }
    }

    async fn put_if_match(&self, key: &str, expected: &CasToken, data: Bytes) -> Result<Option<CasToken>> {
        match self.0.if_version(expected) {
            Some(condition) => self.put_if(key, Body::Data(data), condition).await,
            None => check_key(key).map(|()| None),
        }
    }

    async fn delete_batch(&self, keys: &[String]) -> Result<u64> {
        keys.iter().try_for_each(|key| check_key(key))?;
        let chunk = |at: usize| self.delete_chunk(&keys[at..keys.len().min(at + MAX_KEYS)]);
        stream::iter((0..keys.len()).step_by(MAX_KEYS).map(chunk))
            .buffer_unordered(PARALLEL_DELETES)
            .try_fold(0, |total, deleted| ready(Ok(total + deleted)))
            .await
    }

    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<ObjectEntry>> {
        check_prefix(prefix)?;
        let root = &self.0.prefix;
        let mut after = after.map(|after| ("start-after", format!("{root}{after}")));
        let mut entries = Vec::new();
        while entries.len() < limit {
            let page = (limit - entries.len()).min(MAX_KEYS);
            let mut request = Request::new(Method::GET, None);
            request.query = vec![("list-type", "2".into()), ("max-keys", page.to_string())];
            request.query.push(("prefix", format!("{root}{prefix}")));
            request.query.extend(after.clone());
            let reply = self.0.send(request).await?.ok("list")?;
            let listing: xml::Listing = xml::parse(&reply.body)?;
            for object in listing.contents {
                // Directory markers and other foreign names are not objects of this store.
                let key = object.key.strip_prefix(root.as_str());
                if let Some(key) = key.filter(|key| key.starts_with(prefix) && check_key(key).is_ok()) {
                    let (key, modified_ms) = (key.to_owned(), object.modified_ms()?);
                    entries.push(ObjectEntry { key, len: object.size, modified_ms });
                }
            }
            if !listing.is_truncated {
                break;
            }
            let next = listing.next_continuation_token.map(|token| ("continuation-token", token));
            if next.is_none() || next == after {
                return Err(runtime("object store listing is truncated but does not continue"));
            }
            after = next;
        }
        entries.truncate(limit);
        Ok(entries)
    }

    async fn server_time_ms(&self) -> Result<u64> {
        // Any reply carries the clock, so the object need not exist.
        let reply = self.0.send(Request::new(Method::HEAD, Some("store.toml"))).await?;
        let date = reply.header("date").ok_or_else(|| runtime("object store reply has no Date"))?;
        let time = httpdate::parse_http_date(date).map_err(runtime)?;
        Ok(time.duration_since(UNIX_EPOCH).map_err(runtime)?.as_millis() as u64)
    }
}
