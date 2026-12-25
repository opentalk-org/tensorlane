//! Only a signed URL and its exact request headers cross the authenticated
//! assignment channel. Never reflect a URL or transport error in diagnostics.
use super::{objects, *};
use std::{ops::Range, sync::LazyLock};

const LIMIT: u64 = 64 << 20;
pub(super) static CLIENT: LazyLock<Result<Client>> = LazyLock::new(|| crate::http_client(4));
pub(super) static SLOTS: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(4)));

impl R2 {
    pub fn read_url(&self, key: &str, tag: &str, range: &Range<u64>) -> Result<String> {
        let mut headers = objects::read_headers(Some(tag), Some(range), self.limit.min(LIMIT))?;
        let mut url = self.object_url(key)?;
        self.authorize(&Method::GET, &mut url, &mut headers, None)?;
        Ok(url.into())
    }

    pub fn write_url(&self, key: &str, len: u64) -> Result<String> {
        self.check(len)?;
        let mut headers = put_headers(&self.bucket, len)?;
        let mut url = self.object_url(key)?;
        self.authorize(&Method::PUT, &mut url, &mut headers, None)?;
        Ok(url.into())
    }

    pub async fn download(url: &str, tag: &str, range: &Range<u64>) -> Result<Vec<u8>> {
        let headers = objects::read_headers(Some(tag), Some(range), LIMIT)?;
        let reply = transfer(url, headers, None).await?;
        objects::downloaded(reply, Some(tag), Some(range), LIMIT).await
    }

    pub async fn upload(url: &str, bytes: impl Into<reqwest::Body>) -> Result<String> {
        let body = bytes.into();
        let len = body.as_bytes().ok_or_else(|| invalid("expected buffered part"))?.len();
        let target = Url::parse(url).map_err(|_| invalid("invalid upload grant"))?;
        let mut headers = put_headers(&target, len as u64)?;
        let args = target.query_pairs().collect::<tl_core::Map<_, _>>();
        if args.get("uploadId").is_some_and(|id| !id.is_empty())
            && args
                .get("partNumber")
                .and_then(|n| n.parse::<u32>().ok())
                .is_some_and(|n| (1..=10000).contains(&n))
        {
            // Part writes are scoped by an upload ID. The owner applies
            // the destination condition to the final completion request.
            headers.remove(header::IF_NONE_MATCH);
            headers.remove("x-goog-if-generation-match");
        }
        let reply = transfer(url, headers, Some(body)).await?;
        let tag = reply.etag()?;
        reply.body(0).await?;
        Ok(tag)
    }
}

fn put_headers(url: &Url, len: u64) -> Result<HeaderMap> {
    if len > LIMIT {
        return Err(invalid("oversized R2 grant"));
    }
    let mut headers = objects::write_headers(url, &Condition::Absent)?;
    headers.insert(header::CONTENT_LENGTH, len.into());
    Ok(headers)
}

async fn transfer(url: &str, headers: HeaderMap, body: Option<reqwest::Body>) -> Result<Reply> {
    let url = Url::parse(url).map_err(|_| invalid("invalid R2 grant"))?;
    let host = url.host_str().unwrap_or_default();
    let hosted = host.ends_with(".r2.cloudflarestorage.com")
        || host == GCS
        || host.strip_prefix("s3.").and_then(|s| s.strip_suffix(".amazonaws.com")).is_some_and(region);
    let params = url.query_pairs().collect::<tl_core::Map<_, _>>();
    let mut signed = headers.keys().map(|h| h.as_str()).chain(["host"]).collect::<Vec<_>>();
    signed.sort_unstable();
    if !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || !params
            .get("X-Amz-Signature")
            .is_some_and(|v| v.len() == 64 && v.bytes().all(|b| b.is_ascii_hexdigit()))
        || !params
            .get("X-Amz-Expires")
            .and_then(|v| v.parse::<u32>().ok())
            .is_some_and(|n| (1..=900).contains(&n))
        || params.get("X-Amz-SignedHeaders").is_none_or(|v| v.as_ref() != signed.join(";"))
    {
        return Err(invalid("invalid signed grant"));
    }
    if !(url.scheme() == "https" && hosted && url.port().is_none()
        || url.scheme() == "http"
            && host.trim_matches(['[', ']']).parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback()))
    {
        return Err(invalid("invalid R2 grant endpoint"));
    }
    let permit = SLOTS.clone().acquire_owned().await.map_err(runtime)?;
    let client = CLIENT.as_ref().map_err(Clone::clone)?;
    let request = match body {
        Some(body) => client.put(url).body(body),
        None => client.get(url),
    };
    let response = request.headers(headers).send().await.map_err(|_| runtime("R2 transfer failed"))?;
    match response.status().as_u16() {
        200 | 206 => Ok(Reply { response, _permit: permit }),
        404 | 412 => Err(Error::VersionGone("missing physical generation".into())),
        code => Err(runtime(format!("R2 grant returned HTTP {code}"))),
    }
}
