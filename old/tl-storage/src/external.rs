//! Only an operator may authorize origins. Input URLs come from untrusted
//! projects. Never forward provider credentials or leave approved origins.
use reqwest::{Response, Url, header};
use std::{ops::Range, sync::LazyLock};
use tl_core::{Error, Result, digest, invalid, runtime};
use tokio::sync::Semaphore;

static CLIENT: LazyLock<Result<reqwest::Client>> = LazyLock::new(|| super::http_client(4));
static SLOTS: Semaphore = Semaphore::const_new(4);

fn endpoint(uri: &str) -> Result<Url> {
    let bad = || invalid("invalid external input URL");
    let mut url = Url::parse(uri).map_err(|_| bad())?;
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(bad());
    }
    let host = url.host_str().ok_or_else(bad)?;
    let path = url.path();
    match url.scheme() {
        "https" => {}
        "http" if host == "127.0.0.1" && url.port().is_some() => {}
        "s3" if url.port().is_none() && host.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-') => {
            url = Url::parse(&format!("https://{host}.s3.amazonaws.com{path}")).map_err(|_| bad())?;
        }
        "hf" if host == "datasets" && url.port().is_none() => {
            let mut segments = path.trim_start_matches('/').splitn(3, '/');
            let [owner, repo, file] =
                [segments.next(), segments.next(), segments.next()].map(|s| s.unwrap_or(""));
            if [owner, repo, file].contains(&"") {
                return Err(bad());
            }
            url = Url::parse(&format!("https://huggingface.co/datasets/{owner}/{repo}/resolve/main/{file}"))
                .map_err(|_| bad())?;
        }
        _ => return Err(bad()),
    }
    authorize(&url)?;
    Ok(url)
}

fn authorize(url: &Url) -> Result<()> {
    let origin = url.origin().ascii_serialization();
    if !std::env::var("TL_INPUT_ORIGINS")
        .is_ok_and(|s| s.split_ascii_whitespace().any(|allowed| allowed == origin))
    {
        return Err(Error::PermissionDenied("input origin requires TL_INPUT_ORIGINS authorization".into()));
    }
    Ok(())
}

pub struct RemoteInput {
    url: Url,
    origin: String,
    tag: String,
    len: u64,
    modified: String,
    pub ranges: bool,
}

fn gone() -> Error {
    Error::VersionGone("external input changed or missing".into())
}

fn metadata(response: &Response, status: u16) -> Result<(String, u64, String)> {
    match response.status().as_u16() {
        code if code == status => {}
        404 | 412 => return Err(gone()),
        code => return Err(runtime(format!("external input returned HTTP {code}"))),
    }
    let text = |name| response.headers().get(name).and_then(|v| v.to_str().ok());
    let tag = text(header::ETAG).ok_or_else(|| invalid("external input requires a strong ETag"))?;
    super::tag_value(tag)?;
    let len = text(header::CONTENT_LENGTH)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| invalid("expected external input length"))?;
    Ok((tag.into(), len, text(header::LAST_MODIFIED).unwrap_or_default().into()))
}

impl RemoteInput {
    pub fn file_path(uri: &str) -> Result<std::path::PathBuf> {
        if uri.starts_with('/') {
            return Ok(uri.into());
        }
        let url = Url::parse(uri).map_err(|_| invalid("invalid local file URL"))?;
        if url.scheme() != "file" || url.host().is_some() || url.query().is_some() || url.fragment().is_some()
        {
            return Err(invalid("expected a local file URL without an authority"));
        }
        url.to_file_path().map_err(|_| invalid("expected an absolute local file URL"))
    }

    pub async fn probe(uri: &str) -> Result<Self> {
        let url = endpoint(uri)?;
        let _slot = SLOTS.acquire().await.map_err(runtime)?;
        let origin = url.as_str().to_owned();
        let mut target = url;
        let mut linked = None;
        for _ in 0..5 {
            let reply = CLIENT
                .as_ref()
                .map_err(Clone::clone)?
                .head(target.clone())
                .send()
                .await
                .map_err(|_| runtime("external input probe failed"))?;
            if !matches!(reply.status().as_u16(), 301 | 302 | 303 | 307 | 308) {
                let (tag, len, modified) = metadata(&reply, 200)?;
                let origin = match linked {
                    Some(version) => digest("linked-version", [origin, version]),
                    None => origin,
                };
                let ranges = reply
                    .headers()
                    .get(header::ACCEPT_RANGES)
                    .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"bytes"));
                return Ok(Self { url: target, origin, tag, len, modified, ranges });
            }
            // Only a public dataset resolver may mint a transient query.
            // Retain its immutable version in place of URL credentials.
            if target.host_str() == Some("huggingface.co")
                && let Some(value) = reply.headers().get("x-linked-etag").and_then(|v| v.to_str().ok())
            {
                super::tag_value(value)?;
                linked = Some(value.to_owned());
            }
            let bad = || invalid("unsupported external input redirect");
            let location =
                reply.headers().get(header::LOCATION).and_then(|v| v.to_str().ok()).ok_or_else(bad)?;
            let next = target.join(location).map_err(|_| bad())?;
            if next.scheme() != target.scheme()
                || !next.username().is_empty()
                || next.password().is_some()
                || next.fragment().is_some()
                || next.query().is_some() && linked.is_none()
                || next.scheme() == "http" && next.origin() != target.origin()
            {
                return Err(bad());
            }
            authorize(&next)?;
            target = next;
        }
        Err(invalid("external input redirect limit exceeded"))
    }

    pub fn version(&self, id: &str, format: &str, schema: &str, sample: &str) -> String {
        Self::compose(id, format, schema, &self.source(sample))
    }

    /// The object's identity: its URL, strong version headers and the
    /// bounded sample that proves them. A planning node returns this after
    /// its single version check; the coordinator composes the input version.
    pub fn source(&self, sample: &str) -> String {
        let mut target = self.url.clone();
        target.set_query(None);
        digest(
            "http-source-v1",
            [self.origin.as_str(), target.as_str(), &self.tag, &self.len.to_string(), &self.modified, sample],
        )
    }

    pub fn compose(id: &str, format: &str, schema: &str, source: &str) -> String {
        digest("http-input-v4", [id, format, schema, source])
    }

    pub fn len(&self) -> u64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The planning node reads bounded ranges. The executing node proves
    /// the identical ranges while it decodes.
    pub async fn sample(&self, format: &str) -> Result<String> {
        if !self.ranges {
            return Ok(String::new());
        }
        let size = self.len.min(64 << 10);
        if format == "jsonl" {
            return Ok(self.head_proof(&self.fragment(0..size).await?));
        }
        if format != "parquet" {
            return Err(invalid("invalid Parquet input footer"));
        }
        let start = self.len - size;
        let mut tail = self.fragment(start..self.len).await?;
        let bytes = self.footer_len(&tail)?;
        if bytes > size {
            let mut prefix = self.fragment(self.len - bytes..start).await?;
            prefix.append(&mut tail);
            tail = prefix;
        }
        Ok(self.footer_proof(&tail))
    }

    /// Proof over the first 64 KiB, or the whole object if shorter.
    pub fn head_proof(&self, head: &[u8]) -> String {
        self.version("", "jsonl", "", &digest("jsonl-head", [head]))
    }

    /// Footer length including the trailing length and magic, from a tail of
    /// at most 64 KiB. The caller must supply this many trailing bytes.
    pub fn footer_len(&self, tail: &[u8]) -> Result<u64> {
        let invalid_footer = || invalid("invalid Parquet input footer");
        if tail.len() < 12 || !tail.ends_with(b"PAR1") {
            return Err(invalid_footer());
        }
        let end = tail.len() - 4;
        let bytes = u64::from(u32::from_le_bytes(tail[end - 4..end].try_into().unwrap())) + 8;
        if bytes > self.len - 4 || bytes > 16 << 20 {
            return Err(invalid("invalid or oversized Parquet footer"));
        }
        Ok(bytes)
    }

    pub fn footer_proof(&self, tail: &[u8]) -> String {
        let footer = self.footer_len(tail).map_or(tail, |n| &tail[tail.len().saturating_sub(n as usize)..]);
        self.version("", "parquet", "", &digest("parquet-footer", [footer]))
    }

    /// One pinned range. Every request repeats the version precondition.
    pub async fn read_range(&self, range: Range<u64>) -> Result<Vec<u8>> {
        if range.end > self.len {
            return Err(gone());
        }
        self.fragment(range).await
    }

    async fn fragment(&self, range: Range<u64>) -> Result<Vec<u8>> {
        let size = (range.end - range.start) as usize;
        if size == 0 {
            return Ok(Vec::new());
        }
        let mut data = Vec::with_capacity(size);
        self.get(Some(range), |chunk| {
            data.extend_from_slice(chunk);
            Ok(())
        })
        .await?;
        Ok(data)
    }

    pub async fn download(&self, limit: u64, write: impl FnMut(&[u8]) -> Result<()>) -> Result<()> {
        if self.len > limit {
            return Err(invalid("input exceeds staging capacity"));
        }
        self.get(None, write).await
    }

    async fn get(&self, range: Option<Range<u64>>, mut write: impl FnMut(&[u8]) -> Result<()>) -> Result<()> {
        let mut body = self.open(range).await?;
        while let Some(bytes) = body.next().await? {
            write(bytes.as_ref())?;
        }
        Ok(())
    }

    /// Stream the complete pinned object without staging it.
    pub async fn open(&self, range: Option<Range<u64>>) -> Result<Body> {
        let slot = SLOTS.acquire().await.map_err(runtime)?;
        let mut request =
            CLIENT.as_ref().map_err(Clone::clone)?.get(self.url.clone()).header(header::IF_MATCH, &self.tag);
        match &range {
            Some(r) => request = request.header(header::RANGE, format!("bytes={}-{}", r.start, r.end - 1)),
            // A streamed object is consumed at the decoder's pace. Replace the
            // client's 120 s total bound; connection and drift checks remain.
            None => request = request.timeout(std::time::Duration::from_secs(6 * 3600)),
        }
        let reply = request.send().await.map_err(|_| runtime("external input read failed"))?;
        let (tag, left, modified) = metadata(&reply, if range.is_some() { 206 } else { 200 })?;
        if tag != self.tag || modified != self.modified {
            return Err(gone());
        }
        if let Some(r) = range {
            let expected = format!("bytes {}-{}/{}", r.start, r.end - 1, self.len);
            if left != r.end - r.start
                || reply
                    .headers()
                    .get(header::CONTENT_RANGE)
                    .is_none_or(|v| v.as_bytes() != expected.as_bytes())
            {
                return Err(gone());
            }
        } else if left != self.len {
            return Err(gone());
        }
        // The slot bounds concurrent requests, not body consumption. A slow
        // consumer must not starve probes and ranged reads of other inputs.
        drop(slot);
        Ok(Body { reply, left })
    }
}

/// A verified response body. A short body fails as a changed version.
pub struct Body {
    reply: Response,
    left: u64,
}

impl Body {
    pub async fn next(&mut self) -> Result<Option<impl AsRef<[u8]> + Send + 'static>> {
        match self.reply.chunk().await.map_err(|_| runtime("incomplete external input"))? {
            Some(bytes) => {
                self.left = self.left.checked_sub(bytes.len() as u64).ok_or_else(gone)?;
                Ok(Some(bytes))
            }
            None if self.left == 0 => Ok(None),
            None => Err(gone()),
        }
    }
}
