//! GCS XML multipart completion cannot carry a destination precondition.
//! Start a resumable session on the final key, conditional on its generation.
//! The returned session URI is a credential, never a durable upload ID.
use super::{
    grants::{CLIENT, SLOTS},
    *,
};
use crate::{ObjectMeta, ObjectReader};

const UNIT: u64 = 256 << 10;
const MAX_CHUNK: u64 = 64 << 20;
const MAX_OBJECT: u64 = 5 << 40;

fn rejected() -> Error {
    runtime("GCS resumable upload rejected")
}

fn session(address: &str) -> Result<Url> {
    let url = Url::parse(address).map_err(|_| rejected())?;
    let mut args = url.query_pairs();
    if url.scheme() != "https"
        || url.host_str() != Some(GCS)
        || url.port().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || address.len() > 8192
        || !args.next().is_some_and(|(k, v)| k == "upload_id" && !v.is_empty())
        || args.next().is_some()
    {
        return Err(rejected());
    }
    Ok(url)
}

impl R2 {
    pub(super) async fn write_guard(&self, key: &str, check: &Condition) -> Result<HeaderMap> {
        if self.bucket.host_str() == Some(GCS)
            && let Condition::Match(tag) = check
        {
            let response = self.request(Method::HEAD, key, &[], condition(check)?, &[]).await?;
            if response.etag()? != *tag {
                return Err(Error::PlanStale);
            }
            let generation = response.generation()?.ok_or_else(rejected)?;
            let mut headers = HeaderMap::new();
            headers.insert(
                "x-goog-if-generation-match",
                HeaderValue::from_str(&generation).map_err(|_| rejected())?,
            );
            return Ok(headers);
        }
        objects::write_headers(&self.bucket, check)
    }

    pub(super) async fn start_session(&self, key: &str, check: &Condition) -> Result<String> {
        let mut headers = self.write_guard(key, check).await?;
        headers.insert("x-goog-resumable", HeaderValue::from_static("start"));
        headers.insert(header::CONTENT_LENGTH, 0u64.into());
        let reply = self.request(Method::POST, key, &[], headers, &[]).await?;
        let location = reply
            .response
            .headers()
            .get(header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(rejected)?;
        if session(location)?.path() != self.object_url(key)?.path() {
            return Err(rejected());
        }
        Ok(location.into())
    }

    /// The authenticated owner has authorized one immutable object. The
    /// worker sends consecutive ranges and reports only the acknowledged
    /// prefix and final generation, never the session URL.
    pub async fn upload_chunk(
        address: &str,
        offset: u64,
        total: u64,
        data: impl Into<reqwest::Body>,
    ) -> Result<String> {
        chunk(address, offset, Some(total), data.into()).await
    }

    pub(super) async fn verify_session(&self, key: &str, receipt: &str, total: u64) -> Result<ObjectMeta> {
        let (generation, etag) = receipt.split_once(':').ok_or_else(rejected)?;
        tag_value(etag)?;
        let meta = self.head(key).await?;
        if meta.etag != etag || meta.size != total || meta.generation.as_deref() != Some(generation) {
            return Err(Error::PlanStale);
        }
        Ok(meta)
    }
}

pub(super) async fn abort(address: &str, object: Url) -> Result<()> {
    let url = session(address)?;
    if url.path() != object.path() {
        return Err(rejected());
    }
    let _slot = SLOTS.clone().acquire_owned().await.map_err(runtime)?;
    let result = CLIENT
        .as_ref()
        .map_err(Clone::clone)?
        .delete(url)
        .header(header::CONTENT_LENGTH, 0u64)
        .send()
        .await
        .map_err(|_| rejected())?;
    match result.status().as_u16() {
        204 | 404 | 410 => Ok(()),
        _ => Err(rejected()),
    }
}

fn range(offset: u64, len: u64, total: Option<u64>) -> Result<(u64, String)> {
    let end = offset.checked_add(len).ok_or_else(rejected)?;
    if !(1..=MAX_CHUNK).contains(&len)
        || !offset.is_multiple_of(UNIT)
        || total.is_some_and(|n| n < end || n > MAX_OBJECT)
        || end > MAX_OBJECT
        || (total != Some(end) && !len.is_multiple_of(UNIT))
    {
        return Err(invalid("invalid GCS upload chunk"));
    }
    let size = total.map_or_else(|| "*".into(), |n| n.to_string());
    Ok((end, format!("bytes {offset}-{}/{size}", end - 1)))
}

fn prefix(headers: &HeaderMap, first: u64, end: u64) -> Result<u64> {
    let next = match headers.get(header::RANGE) {
        None => 0,
        Some(value) => value
            .to_str()
            .ok()
            .and_then(|v| v.strip_prefix("bytes=0-"))
            .and_then(|v| v.parse::<u64>().ok())
            .and_then(|n| n.checked_add(1))
            .ok_or_else(rejected)?,
    };
    (first..=end).contains(&next).then_some(next).ok_or(Error::PlanStale)
}

async fn chunk(address: &str, offset: u64, total: Option<u64>, body: reqwest::Body) -> Result<String> {
    let data = body.as_bytes().ok_or_else(rejected)?;
    let len = data.len() as u64;
    let (end, initial) = range(offset, len, total)?;
    let client = CLIENT.as_ref().map_err(Clone::clone)?;
    let url = session(address)?;
    let mut next = Some(offset);
    let mut first = offset;
    // A transport failure can leave any prefix committed. Probe before
    // sending more. A status response may itself confirm the final write.
    for attempt in 0..5 {
        let request = client.put(url.clone());
        let request = match next {
            Some(n) if n == offset => request
                .header(header::CONTENT_LENGTH, len)
                .header(header::CONTENT_RANGE, initial.as_str())
                .body(data.to_vec()),
            pending => {
                let size = total.map_or_else(|| "*".into(), |n| n.to_string());
                match pending {
                    Some(n) => request
                        .header(header::CONTENT_LENGTH, end - n)
                        .header(header::CONTENT_RANGE, format!("bytes {n}-{}/{size}", end - 1))
                        .body(data[(n - offset) as usize..].to_vec()),
                    None => request
                        .header(header::CONTENT_LENGTH, 0)
                        .header(header::CONTENT_RANGE, format!("bytes */{size}")),
                }
            }
        };
        let permit = SLOTS.clone().acquire_owned().await.map_err(runtime)?;
        let result = request.send().await;
        drop(permit);
        if let Ok(response) = result {
            let code = response.status().as_u16();
            let headers = response.headers();
            if code == 308 {
                first = prefix(headers, first, end)?;
                if first < end {
                    next = Some(first);
                    continue;
                }
                if total == Some(end) {
                    next = None;
                    continue;
                }
            }
            if !matches!(code, 408 | 429 | 500..=599) {
                return acknowledged(code, headers, end, total == Some(end));
            }
        }
        next = None;
        tokio::time::sleep(Duration::from_millis(100 << attempt)).await;
    }
    Err(rejected())
}

fn generation(headers: &HeaderMap) -> Result<u64> {
    headers
        .get("x-goog-generation")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|n| *n > 0)
        .ok_or_else(rejected)
}

fn acknowledged(accepted: u16, headers: &HeaderMap, end: u64, final_part: bool) -> Result<String> {
    if accepted == 412 {
        return Err(Error::PlanStale);
    }
    if final_part {
        if !matches!(accepted, 200 | 201) {
            return Err(rejected());
        }
        let etag = headers.get(header::ETAG).and_then(|v| v.to_str().ok()).ok_or_else(rejected)?;
        tag_value(etag)?;
        return Ok(format!("{}:{etag}", generation(headers)?));
    }
    let expected = format!("bytes=0-{}", end - 1);
    if accepted != 308 || headers.get(header::RANGE).and_then(|v| v.to_str().ok()) != Some(expected.as_str())
    {
        return Err(rejected());
    }
    Ok(expected)
}

// Local streaming callers do not know which chunk is the final one until
// completion. Hold only that pending buffer, keeping the key invisible until
// a verified manifest has authorized the last PUT.
#[derive(Default)]
pub(super) struct Pending {
    offset: u64,
    tail: Vec<u8>,
}
impl Pending {
    pub(super) async fn push(&mut self, address: &str, bytes: &[u8]) -> Result<String> {
        if bytes.is_empty() || bytes.len() as u64 > MAX_CHUNK {
            return Err(rejected());
        }
        if !self.tail.is_empty() {
            let prior = std::mem::take(&mut self.tail);
            let len = prior.len() as u64;
            chunk(address, self.offset, None, prior.into()).await?;
            self.offset += len;
        }
        self.tail = bytes.to_owned();
        Ok(uuid::Uuid::new_v4().to_string())
    }
    pub(super) async fn finish(&mut self, address: &str, total: u64) -> Result<String> {
        if self.offset + self.tail.len() as u64 != total {
            return Err(Error::PlanStale);
        }
        chunk(address, self.offset, Some(total), std::mem::take(&mut self.tail).into()).await
    }
}

#[cfg(test)]
#[path = "tests/resumable.rs"]
mod tests;
